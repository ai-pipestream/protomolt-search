use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;

use crate::scratch::{scratch_path, ScratchPath};

#[derive(Debug)]
pub struct TurboOutcome {
    pub baseline: (u32, u32, u32),
    pub case_count: usize,
    pub tie_entry: u32,
    pub fingerprint: u64,
    pub reversed_fingerprint: u64,
}

struct ProbeDir(ScratchPath);

impl ProbeDir {
    fn new() -> Self {
        let dir = scratch_path(&format!(
            "turbo-glossary-probe-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

struct CrateArtifacts {
    rlib: PathBuf,
    search_dirs: Vec<PathBuf>,
}

fn find_glossary_rlib(deps: &Path) -> Option<PathBuf> {
    let mut candidates: Vec<_> = std::fs::read_dir(deps)
        .ok()?
        .filter_map(|entry| entry.ok().map(|e| e.path()))
        .filter(|path| {
            let name = path.file_name().unwrap_or_default().to_string_lossy();
            name.starts_with("libturbo_glossary-") && name.ends_with(".rlib")
        })
        .collect();
    candidates.sort_by_key(|path| path.metadata().unwrap().modified().unwrap());
    candidates.pop()
}

fn has_compiled_artifact(dir: &Path) -> bool {
    std::fs::read_dir(dir).ok().is_some_and(|entries| {
        entries.filter_map(Result::ok).any(|entry| {
            entry
                .path()
                .extension()
                .and_then(|ext| ext.to_str())
                .is_some_and(|ext| matches!(ext, "rlib" | "so" | "dylib"))
        })
    })
}

fn out_dirs_under(pkg_dir: &Path) -> Vec<PathBuf> {
    std::fs::read_dir(pkg_dir)
        .ok()
        .into_iter()
        .flatten()
        .filter_map(Result::ok)
        .map(|entry| entry.path().join("out"))
        .filter(|out| out.is_dir())
        .collect()
}

fn build_dir_artifacts(build_dir: &Path) -> Option<CrateArtifacts> {
    let mut rlibs: Vec<_> = out_dirs_under(&build_dir.join("turbo-glossary"))
        .into_iter()
        .filter_map(|out| find_glossary_rlib(&out))
        .collect();
    rlibs.sort_by_key(|path| path.metadata().unwrap().modified().unwrap());
    let rlib = rlibs.pop()?;
    let search_dirs = std::fs::read_dir(build_dir)
        .ok()?
        .filter_map(Result::ok)
        .flat_map(|pkg| out_dirs_under(&pkg.path()))
        .filter(|out| has_compiled_artifact(out))
        .collect();
    Some(CrateArtifacts { rlib, search_dirs })
}

fn crate_artifacts() -> CrateArtifacts {
    let exe = std::env::current_exe().unwrap();
    let parent = exe.parent().unwrap();
    for dir in [parent.to_path_buf(), parent.join("deps")] {
        if let Some(rlib) = find_glossary_rlib(&dir) {
            return CrateArtifacts {
                rlib,
                search_dirs: vec![dir],
            };
        }
    }
    let build_dir = parent
        .ancestors()
        .find(|dir| {
            dir.file_name().is_some_and(|name| name == "build")
                && dir.join("turbo-glossary").is_dir()
        })
        .map(Path::to_path_buf)
        .unwrap_or_else(|| parent.join("build"));
    build_dir_artifacts(&build_dir).expect("turbo_glossary rlib is built")
}

fn compile_probe(source: &Path, binary: &Path) {
    let rustc = std::env::var_os("RUSTC").unwrap_or_else(|| "rustc".into());
    let artifacts = crate_artifacts();
    let mut cmd = Command::new(rustc);
    cmd.arg("--edition=2021").arg(source);
    for dir in &artifacts.search_dirs {
        cmd.arg("-L").arg(format!("dependency={}", dir.display()));
    }
    let output = cmd
        .arg("--extern")
        .arg(format!("turbo_glossary={}", artifacts.rlib.display()))
        .arg("-o")
        .arg(binary)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "glossary probe build failed:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn run_probe(source: &Path) -> BTreeMap<String, String> {
    let probe_dir = ProbeDir::new();
    let binary = probe_dir.0.join("turbo_glossary_probe");
    compile_probe(source, &binary);
    let output = Command::new(&binary).output().unwrap();
    assert!(
        output.status.success(),
        "glossary probe failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    stdout
        .lines()
        .map(|line| {
            let (key, value) = line.split_once(' ').unwrap();
            (key.to_string(), value.to_string())
        })
        .collect()
}

fn observe() -> TurboOutcome {
    let source = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/turbo_native_parity_gate/glossary_probe.rs");
    let output = run_probe(&source);
    let baseline: Vec<u32> = output["BASELINE"]
        .split(' ')
        .map(|field| field.parse().unwrap())
        .collect();
    TurboOutcome {
        baseline: (baseline[0], baseline[1], baseline[2]),
        case_count: output["CASE"].parse().unwrap(),
        tie_entry: output["TIE"].parse().unwrap(),
        fingerprint: output["FINGERPRINT"].parse().unwrap(),
        reversed_fingerprint: output["REVERSED"].parse().unwrap(),
    }
}

pub fn outcome() -> &'static TurboOutcome {
    static OUTCOME: OnceLock<TurboOutcome> = OnceLock::new();
    OUTCOME.get_or_init(observe)
}
