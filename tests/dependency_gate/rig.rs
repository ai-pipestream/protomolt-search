//! A throwaway repository with the files the gate reads, and stubs for the
//! commands that ask the outside world: `cargo` and `git ls-remote` answer
//! from files that a test edits.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use super::scratch::{scratch_path, ScratchPath};
use super::stubs::{isolate, on_path, spawn_output, write_script};

const SCRIPT: &str = include_str!("../../scripts/check-dependencies.sh");
const SHEBANG: &str = "#!/usr/bin/env bash\n";

pub const TURBOEMBED: &str = "https://github.com/ai-pipestream/turboembed.git";
pub const TURBOVEC: &str = "https://github.com/ai-pipestream/turbovec.git";
const FACADE: &str = "https://github.com/ai-pipestream/turbovec-grpc.git";
const UPSTREAM: &str = "https://github.com/RyanCodrai/turbovec.git";
pub const FORGEJO_CHECKOUT: &str = "https://data.forgejo.org/actions/checkout.git";
const GITHUB_CHECKOUT: &str = "https://github.com/actions/checkout.git";
const GITHUB_UPLOAD: &str = "https://github.com/actions/upload-artifact.git";

/// `cargo update` names each locked crate for which `$WORLD/crates` has
/// another version, `cargo audit` fails for a crate in `$WORLD/advisories`,
/// and `cargo tree` prints `$WORLD/tree`.
const CARGO_STUB: &str = r##"command=$1
shift
while [ $# -gt 0 ]; do
  case $1 in --manifest-path|--file) file=$2; shift 2 ;; *) shift ;; esac
done
lock=$(dirname "$file")/Cargo.lock
case $command in
  update)
    if grep -q UNREADABLE "$lock"; then
      echo "error: failed to parse lock file at: $lock" >&2
      exit 101
    fi
    replaced=$(awk -F '"' '
      FNR == NR { split($0, crate, " "); newest[crate[1]] = crate[2]; next }
      /^name = / { name = $2 }
      /^version = / && (name in newest) && newest[name] != $2 {
        printf "    Updating %s v%s -> v%s\n", name, $2, newest[name]
      }' "$WORLD/crates" "$lock")
    echo "    Updating crates.io index" >&2
    echo "    Updating git repository \`https://github.com/owner/repo.git\`" >&2
    count=$(printf '%s' "$replaced" | grep -c .)
    echo "     Locking $count packages to latest compatible versions" >&2
    printf '%s\n' "$replaced" >&2 ;;
  audit)
    while IFS= read -r name; do
      if grep -q "^name = \"$name\"" "$lock"; then
        echo "error: 1 vulnerability found in $name" >&2
        exit 1
      fi
    done < "$WORLD/advisories" ;;
  tree) cat "$WORLD/tree" ;;
  *) exit 64 ;;
esac"##;

/// `git ls-remote` answers from the `URL REF REVISION` lines of
/// `$WORLD/refs`. Everything else is git itself.
const GIT_STUB: &str = r#"if [ "$1" != ls-remote ]; then exec "$REAL_GIT" "$@"; fi
shift
if [ "$1" = --tags ]; then
  awk -v url="$2" '$1 == url && $2 ~ "^refs/tags/" { print $3 "\t" $2 }' "$WORLD/refs"
else
  awk -v url="$1" -v ref="$2" '$1 == url && $2 == ref { print $3 "\t" $2 }' "$WORLD/refs"
fi"#;

/// A revision of forty times `digit`.
pub fn revision(digit: char) -> String {
    digit.to_string().repeat(40)
}

/// A lockfile of crates, and of repositories at a revision.
pub fn lockfile(crates: &[(&str, &str)], repositories: &[(&str, &str, char)]) -> String {
    let mut text = String::from("version = 4\n");
    for (name, version) in crates {
        text += &format!("\n[[package]]\nname = \"{name}\"\nversion = \"{version}\"\n");
    }
    for (url, query, digit) in repositories {
        text += &format!(
            "\n[[package]]\nname = \"from-git\"\nversion = \"0.1.0\"\n\
             source = \"git+{url}?{query}#{}\"\n",
            revision(*digit)
        );
    }
    text
}

/// The product's lockfile: these crates, turboembed, and TurboVec's fork at
/// `fork`.
pub fn product_lock(crates: &[(&str, &str)], fork: char) -> String {
    let pin = format!("rev={}", revision('e'));
    lockfile(
        crates,
        &[
            (TURBOEMBED, &pin, 'e'),
            (TURBOVEC, "branch=main", fork),
            (FACADE, "branch=main", 'f'),
        ],
    )
}

pub fn workflow(actions: &[(&str, char)]) -> String {
    actions
        .iter()
        .map(|(action, digit)| format!("      - uses: {action}@{} # v7.0.1\n", revision(*digit)))
        .collect()
}

/// What one run of the gate printed and how it exited.
pub struct Run {
    pub ok: bool,
    pub stdout: String,
    pub stderr: String,
}

impl Run {
    pub fn transcript(&self) -> String {
        format!(
            "ok={}\n--- stdout\n{}--- stderr\n{}",
            self.ok, self.stdout, self.stderr
        )
    }

    /// The gate failed, and said `reason`.
    pub fn assert_refused(&self, reason: &str) {
        assert!(!self.ok, "{}", self.transcript());
        assert!(self.stderr.contains(reason), "{}", self.transcript());
        assert!(!self.stdout.contains("passed"), "{}", self.transcript());
    }

    /// The gate passed, and said that nothing is stale.
    pub fn assert_fresh(&self) {
        assert!(self.ok, "{}", self.transcript());
        assert!(!self.stdout.contains("NOT UP TO DATE"));
        assert!(self.stdout.ends_with("\ndependency gate passed\n"));
    }

    /// The gate passed, and listed exactly these items as stale before.
    pub fn assert_left_to_main(&self, items: &[&str]) {
        assert!(self.ok, "{}", self.transcript());
        let (_, listed) = self
            .stdout
            .split_once("THIS TREE IS NOT UP TO DATE")
            .unwrap_or_else(|| panic!("{}", self.transcript()));
        let listed: Vec<_> = listed
            .lines()
            .filter_map(|line| line.strip_prefix("  "))
            .collect();
        assert_eq!(listed, items, "{}", self.transcript());
        let verdict = format!(
            "\ndependency gate passed for what changed; {} stale items are left to the daily run\n",
            items.len()
        );
        assert!(self.stdout.ends_with(&verdict), "{}", self.transcript());
    }
}

pub struct Rig {
    root: ScratchPath,
    real_git: PathBuf,
}

impl Rig {
    /// A repository whose main holds the newest of everything, checked out on
    /// a branch that starts there.
    pub fn new(name: &str) -> Self {
        let root = scratch_path(&format!("dependency-gate-{name}"));
        let _ = fs::remove_dir_all(&*root);
        for dir in ["stubs", "world", "home", "tmp", "repo"] {
            fs::create_dir_all(root.join(dir)).unwrap();
        }
        let rig = Self {
            root,
            real_git: on_path("git"),
        };
        write_script(&rig.root.join("stubs/cargo"), CARGO_STUB);
        write_script(
            &rig.root.join("stubs/cargo-audit"),
            "echo 'cargo-audit 0.22.2'",
        );
        write_script(&rig.root.join("stubs/git"), GIT_STUB);
        rig.world("crates", "js-sys 1.0.0\nserde 1.0.0\n");
        rig.world("advisories", "");
        rig.world("tree", "ivf-eval v0.1.0\n");
        rig.world_refs('a', &[("refs/tags/v7", 'c')]);
        rig.write_tree();
        rig.git(&["init", "--quiet", "--initial-branch=main"]);
        rig.commit("main");
        rig.git(&["remote", "add", "origin", "."]);
        rig.git(&["checkout", "--quiet", "-b", "branch"]);
        rig
    }

    fn write_tree(&self) {
        let embedder = format!(
            "turbo-client = {{ git = \"{TURBOEMBED}\", rev = \"{}\" }}\n",
            revision('e')
        );
        let pin = format!("rev={}", revision('e'));
        let both = [("js-sys", "1.0.0"), ("serde", "1.0.0")];
        let embedded = [(TURBOEMBED, pin.as_str(), 'e')];
        let evaluated = [embedded[0], (UPSTREAM, "branch=feat%2Fivf-residual", 'd')];
        let forgejo = workflow(&[("https://data.forgejo.org/actions/checkout", 'c')]);
        let mobile = [("actions/checkout", 'c'), ("actions/upload-artifact", 'c')];
        for (path, text) in [
            ("Cargo.toml", embedder.clone()),
            ("Cargo.lock", product_lock(&both, 'a')),
            ("benchmarks/ann/Cargo.toml", embedder),
            ("benchmarks/ann/Cargo.lock", lockfile(&both, &embedded)),
            ("benchmarks/ivf-eval/Cargo.toml", String::new()),
            (
                "benchmarks/ivf-eval/Cargo.lock",
                lockfile(&both, &evaluated),
            ),
            ("sidecars/route-cost/Cargo.toml", String::new()),
            ("sidecars/route-cost/Cargo.lock", lockfile(&both, &[])),
            (".forgejo/workflows/ci.yml", forgejo.clone()),
            (".forgejo/workflows/sync-main.yml", forgejo),
            (".github/workflows/mobile-sdk.yml", workflow(&mobile)),
        ] {
            self.write(path, &text);
        }
        let gate = self.root.join("repo/scripts/check-dependencies.sh");
        fs::create_dir_all(gate.parent().unwrap()).unwrap();
        write_script(&gate, SCRIPT.strip_prefix(SHEBANG).unwrap());
    }

    /// Writes a file of the repository.
    pub fn write(&self, path: &str, text: &str) {
        let path = self.root.join("repo").join(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, text).unwrap();
    }

    pub fn commit(&self, message: &str) {
        self.git(&["add", "--all"]);
        self.git(&["commit", "--quiet", "-m", message]);
    }

    /// Replaces what the stubs answer from.
    pub fn world(&self, name: &str, text: &str) {
        fs::write(self.root.join("world").join(name), text).unwrap();
    }

    /// TurboVec's fork is at `fork`, and every action has these tags.
    pub fn world_refs(&self, fork: char, tags: &[(&str, char)]) {
        let mut refs = format!(
            "{TURBOVEC} refs/heads/main {}\n{FACADE} refs/heads/main {}\n\
             {UPSTREAM} refs/heads/feat/ivf-residual {}\n",
            revision(fork),
            revision('f'),
            revision('d')
        );
        for url in [FORGEJO_CHECKOUT, GITHUB_CHECKOUT, GITHUB_UPLOAD] {
            for (tag, digit) in tags {
                refs += &format!("{url} {tag} {}\n", revision(*digit));
            }
        }
        self.world("refs", &refs);
    }

    /// The gate as it runs on main every day.
    pub fn run(&self) -> Run {
        self.gate(&[])
    }

    /// The gate as it runs for a pull request into main.
    pub fn run_for_branch(&self) -> Run {
        self.gate(&["--against", "main"])
    }

    pub fn gate(&self, args: &[&str]) -> Run {
        self.bash(|command| {
            command.arg("scripts/check-dependencies.sh").args(args);
        })
    }

    /// The gate as the workflow's step runs it for `event`. A push goes onto
    /// `before`, and a pull request into main.
    pub fn step(&self, script: &str, event: &str, before: &str) -> Run {
        self.bash(|command| {
            command
                .args(["-euo", "pipefail", "-c", script])
                .env("GITHUB_EVENT_NAME", event)
                .env(
                    "BASE_REF",
                    if event == "pull_request" { "main" } else { "" },
                )
                .env("PUSHED_ONTO", before);
        })
    }

    fn bash(&self, arguments: impl FnOnce(&mut Command)) -> Run {
        let stubs = self.root.join("stubs");
        let path = format!("{}:{}", stubs.display(), std::env::var("PATH").unwrap());
        let mut command = Command::new("bash");
        isolate(&mut command, &self.root);
        command
            .current_dir(self.root.join("repo"))
            .env("PATH", path)
            .env("WORLD", self.root.join("world"))
            .env("REAL_GIT", &self.real_git);
        arguments(&mut command);
        let output = spawn_output(&mut command);
        self.assert_no_leftovers(&self.root.join("tmp"));
        Run {
            ok: output.status.success(),
            stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
        }
    }

    fn assert_no_leftovers(&self, dir: &Path) {
        let left: Vec<_> = fs::read_dir(dir).unwrap().collect();
        assert!(left.is_empty(), "left behind: {left:?}");
    }

    /// The commit that is checked out.
    pub fn head(&self) -> String {
        self.git(&["rev-parse", "HEAD"]).trim_end().to_string()
    }

    /// Runs git in the repository, and returns what it prints.
    pub fn git(&self, args: &[&str]) -> String {
        let mut command = Command::new(&self.real_git);
        isolate(&mut command, &self.root);
        command.current_dir(self.root.join("repo")).args(args);
        let output = spawn_output(&mut command);
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8_lossy(&output.stdout).into_owned()
    }
}
