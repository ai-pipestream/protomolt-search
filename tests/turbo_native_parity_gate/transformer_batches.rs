//! A transformer gives a text one vector, whatever is embedded beside it.
//!
//! Requests that wait for the local session share a run, so a query travels in
//! one batch with those of others, short ones beside long ones. That must not
//! change a bit of its vector.

use std::collections::HashSet;

use pipestream_search::turbo_bridge::{BatchEmbedder, EmbedOptions, EmbedRole, LocalBatchEmbedder};

use crate::bundles::{encode_safetensors, file_entries, manifest_produced_by, TempFixtureDir};

const VOCAB: [&str; 16] = [
    "[PAD]", "[UNK]", "[CLS]", "[SEP]", "court", "appeal", "breach", "contract", "tenant",
    "patent", "tax", "jury", "the", "of", "not", "claim",
];
const SPECIAL: usize = 4;
const HIDDEN: usize = 24;
const INTERMEDIATE: usize = 52;
const LAYERS: usize = 2;
const MAX_SEQ: usize = 96;

/// The same numbers on every run (splitmix64).
struct Numbers(u64);

impl Numbers {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, end: usize) -> usize {
        (self.next() % end as u64) as usize
    }

    /// From -0.5 to 0.5.
    fn weight(&mut self) -> f32 {
        (self.next() >> 40) as f32 / (1_u64 << 24) as f32 - 0.5
    }

    fn text(&mut self, words: usize) -> String {
        let words = (0..words).map(|_| VOCAB[SPECIAL + self.below(VOCAB.len() - SPECIAL)]);
        words.collect::<Vec<_>>().join(" ")
    }
}

/// The name of each weight, which is its role in the manifest too, with its
/// shape. `{layer}` stands for every layer.
fn weights() -> Vec<(&'static str, Vec<usize>)> {
    vec![
        ("word_embeddings", vec![VOCAB.len(), HIDDEN]),
        ("position_embeddings", vec![MAX_SEQ, HIDDEN]),
        ("token_type_embeddings", vec![2, HIDDEN]),
        ("embeddings_ln_weight", vec![HIDDEN]),
        ("embeddings_ln_bias", vec![HIDDEN]),
        ("q_weight.{layer}", vec![HIDDEN, HIDDEN]),
        ("q_bias.{layer}", vec![HIDDEN]),
        ("k_weight.{layer}", vec![HIDDEN, HIDDEN]),
        ("k_bias.{layer}", vec![HIDDEN]),
        ("v_weight.{layer}", vec![HIDDEN, HIDDEN]),
        ("v_bias.{layer}", vec![HIDDEN]),
        ("attn_out_weight.{layer}", vec![HIDDEN, HIDDEN]),
        ("attn_out_bias.{layer}", vec![HIDDEN]),
        ("attn_ln_weight.{layer}", vec![HIDDEN]),
        ("attn_ln_bias.{layer}", vec![HIDDEN]),
        ("ffn_in_weight.{layer}", vec![INTERMEDIATE, HIDDEN]),
        ("ffn_in_bias.{layer}", vec![INTERMEDIATE]),
        ("ffn_out_weight.{layer}", vec![HIDDEN, INTERMEDIATE]),
        ("ffn_out_bias.{layer}", vec![HIDDEN]),
        ("ffn_ln_weight.{layer}", vec![HIDDEN]),
        ("ffn_ln_bias.{layer}", vec![HIDDEN]),
    ]
}

fn weights_file() -> Vec<u8> {
    let mut numbers = Numbers(1);
    let mut payload = Vec::new();
    let mut header = serde_json::Map::new();
    for (name, shape) in weights() {
        let layers = if name.contains("{layer}") { LAYERS } else { 1 };
        for layer in 0..layers {
            let begin = payload.len();
            for _ in 0..shape.iter().product() {
                payload.extend(numbers.weight().to_le_bytes());
            }
            header.insert(
                name.replace("{layer}", &layer.to_string()),
                serde_json::json!({
                    "dtype": "F32", "shape": shape, "data_offsets": [begin, payload.len()],
                }),
            );
        }
    }
    encode_safetensors(&serde_json::Value::from(header).to_string(), &payload)
}

/// The text of the reference case, which has to be longer than the model reads.
fn reference_text() -> String {
    vec![VOCAB[SPECIAL]; MAX_SEQ].join(" ")
}

/// The reference that a bundle has to carry: the tokens of its text, and a
/// vector that opening the bundle does not compare.
fn reference_file() -> Vec<u8> {
    let mut tokens = vec![SPECIAL as i32; MAX_SEQ];
    tokens[0] = 2;
    tokens[MAX_SEQ - 1] = 3;
    let ids = tokens.len() * 4;
    let (lengths, end) = (ids + 4, ids + 4 + HIDDEN * 4);
    let header = serde_json::json!({
        "ids": { "dtype": "I32", "shape": [1, MAX_SEQ], "data_offsets": [0, ids] },
        "lengths": { "dtype": "I32", "shape": [1], "data_offsets": [ids, lengths] },
        "embeddings": { "dtype": "F32", "shape": [1, HIDDEN], "data_offsets": [lengths, end] },
    });
    let stated = tokens.into_iter().chain([MAX_SEQ as i32]);
    let mut payload: Vec<u8> = stated.flat_map(i32::to_le_bytes).collect();
    payload.resize(end, 0);
    encode_safetensors(&header.to_string(), &payload)
}

fn tokenizer_file() -> Vec<u8> {
    let vocab: serde_json::Map<_, _> = VOCAB
        .iter()
        .zip(0..)
        .map(|(w, id)| (w.to_string(), serde_json::json!(id)))
        .collect();
    let special = |(word, id): (&&str, usize)| {
        serde_json::json!({
            "id": id, "content": word, "special": true, "normalized": false,
            "lstrip": false, "rstrip": false, "single_word": false,
        })
    };
    let added: Vec<_> = VOCAB[..SPECIAL].iter().zip(0..).map(special).collect();
    let tokenizer = serde_json::json!({
        "normalizer": {
            "type": "BertNormalizer", "clean_text": true, "handle_chinese_chars": true,
            "strip_accents": null, "lowercase": true,
        },
        "pre_tokenizer": { "type": "BertPreTokenizer" },
        "added_tokens": added,
        "model": {
            "type": "WordPiece", "unk_token": "[UNK]", "continuing_subword_prefix": "##",
            "max_input_chars_per_word": 100, "vocab": vocab,
        },
    });
    serde_json::to_vec(&tokenizer).unwrap()
}

fn manifest(files: &[(&str, &[u8])]) -> serde_json::Value {
    let role = |name: &'static str| name.trim_end_matches(".{layer}").to_owned();
    let names: serde_json::Map<_, _> = weights()
        .iter()
        .map(|(name, _)| (role(name), serde_json::json!(name)))
        .collect();
    serde_json::json!({
        "bundle_version": 1,
        "model": {
            "id": "parity-testdata/tiny-transformer",
            "revision": "1",
            "source": {
                "repository": "https://example.invalid/tiny-transformer",
                "commit": "0123456789abcdef0123456789abcdef01234567",
            },
            "license": "Apache-2.0",
        },
        "task": "TASK_EMBED",
        "embed": {
            "dim": HIDDEN, "pooling": "POOLING_MEAN", "normalize": "NORMALIZE_L2",
            "max_seq": MAX_SEQ, "max_batch": 32,
        },
        "tokenizer": {
            "file": "tokenizer.json",
            "normalizer": {
                "clean_text": true, "lowercase": true, "strip_accents": true, "split_cjk": true,
                "unicode_form": "UNICODE_NONE",
            },
            "wordpiece": { "continuing_prefix": "##", "max_chars_per_word": 100 },
            "special_tokens": [
                { "role": "SPECIAL_PAD", "content": "[PAD]", "id": 0 },
                { "role": "SPECIAL_UNK", "content": "[UNK]", "id": 1 },
                { "role": "SPECIAL_BOS", "content": "[CLS]", "id": 2 },
                { "role": "SPECIAL_EOS", "content": "[SEP]", "id": 3 },
            ],
            "template": ["[CLS]", "$TEXT", "[SEP]"],
            "truncation": "TRUNCATE_RIGHT",
        },
        "architecture": {
            "family": "FAMILY_BERT", "layers": LAYERS, "hidden": HIDDEN, "heads": 4,
            "intermediate": INTERMEDIATE, "activation": "ACTIVATION_GELU_ERF",
            "layer_norm_eps": 1e-12, "position_embedding": "POSITION_ABSOLUTE",
            "max_positions": MAX_SEQ, "token_types": 2, "vocab_size": VOCAB.len(),
        },
        "artifacts": [{
            "name": "weights-f32",
            "format": "FORMAT_SAFETENSORS",
            "files": ["weights/model.safetensors"],
            "backends": ["cpu"],
            "graph_input": "INPUT_TOKEN_IDS",
            "graph_output": "OUTPUT_HIDDEN_STATES",
            "tensor_names": names,
            "produced_by": manifest_produced_by(),
        }],
        "reference": {
            "file": "reference/reference.safetensors",
            "cases": [{ "text": reference_text(), "prompt_role": "PROMPT_NONE" }],
            "produced_by": manifest_produced_by(),
        },
        "files": file_entries(files),
    })
}

fn transformer() -> (LocalBatchEmbedder, TempFixtureDir) {
    let fixture = TempFixtureDir::new("transformer");
    let (reference, tokenizer, weights) = (reference_file(), tokenizer_file(), weights_file());
    let files: [(&str, &[u8]); 3] = [
        ("reference/reference.safetensors", &reference),
        ("tokenizer.json", &tokenizer),
        ("weights/model.safetensors", &weights),
    ];
    for (path, bytes) in files {
        std::fs::write(fixture.bundle_dir.join(path), bytes).unwrap();
    }
    let manifest = serde_json::to_vec(&manifest(&files)).unwrap();
    std::fs::write(fixture.bundle_dir.join("manifest.json"), manifest).unwrap();
    let embedder = LocalBatchEmbedder::open(&fixture.bundle_dir, None).unwrap();
    assert_eq!(embedder.dim(), HIDDEN);
    (embedder, fixture)
}

fn bits(row: &[f32]) -> Vec<u32> {
    row.iter().map(|value| value.to_bits()).collect()
}

/// Texts from one word to more than the model reads.
fn texts() -> Vec<String> {
    let mut numbers = Numbers(2);
    let lengths = (1..=24).chain([31, 32, 33, 47, 64, 93, 94, 95, 96, 200]);
    lengths.map(|words| numbers.text(words)).collect()
}

fn alone(embedder: &LocalBatchEmbedder, texts: &[String]) -> Vec<Vec<u32>> {
    let vector = |text: &String| {
        let row = embedder.embed_blocking(&[text], EmbedRole::Query).unwrap();
        bits(row.data())
    };
    texts.iter().map(vector).collect()
}

#[test]
fn a_text_has_the_same_bits_alone_and_in_every_batch() {
    let (embedder, _fixture) = transformer();
    let texts = texts();
    let alone = alone(&embedder, &texts);
    let distinct: HashSet<_> = alone.iter().collect();
    assert_eq!(distinct.len(), texts.len(), "each text has its own vector");
    let mut numbers = Numbers(3);
    for _ in 0..200 {
        let rows = 2 + numbers.below(31);
        let picked: Vec<_> = (0..rows).map(|_| numbers.below(texts.len())).collect();
        let batch: Vec<_> = picked.iter().map(|&at| texts[at].as_str()).collect();
        let vectors = embedder.embed_blocking(&batch, EmbedRole::Query).unwrap();
        for (row, &at) in picked.iter().enumerate() {
            let vector = bits(vectors.view().row(row).unwrap());
            assert_eq!(vector, alone[at], "{:?} in {batch:?}", texts[at]);
        }
    }
}

/// The same through the requests that share runs: all of them arrive at once,
/// the first one runs, and the others are taken along together.
#[tokio::test]
async fn a_query_has_the_same_bits_whoever_asks_at_the_same_time() {
    let (embedder, _fixture) = transformer();
    let texts = texts();
    let alone = alone(&embedder, &texts);
    let options = EmbedOptions {
        role: EmbedRole::Query,
        ..Default::default()
    };
    let requests = texts.iter().map(|text| {
        let (embedder, text, options) = (embedder.clone(), text.clone(), options.clone());
        tokio::spawn(async move { embedder.embed_batch(&[&text], &options).await })
    });
    let requests: Vec<_> = requests.collect();
    for (at, request) in requests.into_iter().enumerate() {
        let row = request.await.unwrap().unwrap();
        assert_eq!(bits(row.data()), alone[at], "{:?}", texts[at]);
    }
}
