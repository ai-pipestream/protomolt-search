// Driver for tests/console_ui_requests.rs: builds the requests the search
// page's request builder (src/bin/console-ui/search-request.js) and its A/B
// presets (search-live.js) send, under a minimal document whose form holds
// the values in the CONSOLE_FORM environment variable (a JSON object of
// element id -> value), and prints them as one JSON object. The Rust test
// sends each to a real coordinator and node. Run from the repository root.
//
// CONSOLE_FORM may also set "embedded": {"vector": [...], "model": "..."}:
// the pasted vector is then empty and PreviewEmbedding answers with it, as
// the console's embedder would. With "paste_after" (a vector's JSON text)
// as well, one query is first built from the embedder, then that text is
// typed into the vector input, as a person pasting a vector next would, and
// the requests printed are the ones built after it.

const form = JSON.parse(process.env.CONSOLE_FORM || '{}');

class FakeNode {
  constructor(tag) {
    Object.assign(this, { tag, attributes: {}, children: [], listeners: {}, dataset: {}, value: '', checked: false });
    this.classList = { toggle() {}, add() {}, remove() {}, contains: () => false };
  }
  setAttribute(k, v) { this.attributes[k] = String(v); }
  addEventListener(type, fn) { this.listeners[type] = fn; }
  append(...nodes) { this.children.push(...nodes); }
  querySelectorAll(selector) { return this.rows?.[selector] ?? []; }
  querySelector() { return null; }
  set innerHTML(v) { throw new Error(`markup parsed: ${v}`); }
}

const elements = new Map();
function element(id) {
  if (!elements.has(id)) {
    const node = new FakeNode('input');
    if (id in form) node.value = String(form[id]);
    elements.set(id, node);
  }
  return elements.get(id);
}

// One boolean clause row: MUST a dense leaf on the query text.
const clause = new FakeNode('div');
const part = (value) => Object.assign(new FakeNode('select'), { value });
const parts = { '.kind': part('must'), '.leaf': part('dense'), '.value': part('') };
clause.querySelector = (selector) => parts[selector];
element('clauses').rows = { '.clause': [clause], '.leaf': [parts['.leaf']] };

globalThis.Node = FakeNode;
globalThis.document = {
  documentElement: new FakeNode('html'),
  createElement: (tag) => new FakeNode(tag),
  createTextNode: (text) => Object.assign(new FakeNode('#text'), { text }),
  getElementById: element,
};

const { bff } = await import('../src/bin/console-ui/bff.js');
const { state } = await import('../src/bin/console-ui/search-state.js');
const request = await import('../src/bin/console-ui/search-request.js');
const live = await import('../src/bin/console-ui/search-live.js');

state.config = { analysis: Boolean(form.embedded) };
request.wireVectorModel();
if (form.embedded) {
  bff.call = async (method, input) => {
    if (method !== 'PreviewEmbedding') throw new Error(`unexpected BFF call ${method}`);
    return { dim: form.embedded.vector.length, vector: form.embedded.vector, model: form.embedded.model, text: input.text };
  };
}

async function build(shape) {
  element('shape').value = shape;
  try {
    return { request: await request.buildRequest() };
  } catch (error) {
    return { error: error.error ?? String(error) };
  }
}

if (form.paste_after !== undefined) {
  await build('dense');
  const vector = element('vector');
  vector.value = form.paste_after;
  vector.listeners.input();
}

const out = {};
for (const shape of ['dense', 'hybrid', 'boolean']) out[shape] = await build(shape);
const hybridPreset = live.variantPresets().find((p) => p.id === 'hybrid:global_rank');
try {
  const vector = await request.queryVector(element('q').value);
  out.variant = { request: { k: 3, variants: [{ label: 'A', bm25: { text: element('q').value } }, { label: 'B', ...hybridPreset.build(element('q').value, vector) }] } };
} catch (error) {
  out.variant = { error: error.error ?? String(error) };
}
out.model_field = element('vector-model').value;
process.stdout.write(JSON.stringify(out));
