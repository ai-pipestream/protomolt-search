//! Two throwaway bare repositories standing in for Forgejo and GitHub, a
//! stub `curl` standing in for both APIs, and a run of the real script
//! against them.

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::{Mutex, MutexGuard};

use super::scratch::{scratch_path, ScratchPath};

pub const FORGEJO_TOKEN: &str = "forgejo-test-token";
pub const GITHUB_TOKEN: &str = "github-test-token";
pub const FORGEJO_API: &str = "https://forgejo.invalid/api/v1/repos/owner/repo";
pub const GITHUB_API: &str = "https://github-api.invalid/repos/owner/repo";

const SCRIPT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/scripts/sync-main.sh");

/// Logs `METHOD URL AUTHORIZATION` for each call, keeps each posted body as
/// `body-<call number>`, and answers from the `STUB_*` variables a test sets.
const CURL_STUB: &str = r#"out= method=GET url= data= auth=
while [ $# -gt 0 ]; do
  case $1 in
    -o) out=$2; shift 2 ;;
    -X) method=$2; shift 2 ;;
    --data) data=${2#@}; shift 2 ;;
    -H) case $2 in Authorization:*) auth=${2#Authorization: } ;; esac; shift 2 ;;
    -w) shift 2 ;;
    -*) shift ;;
    *) url=$1; shift ;;
  esac
done
echo "$method $url $auth" >> "$CALLS/curl.log"
if [ -n "$data" ]; then cp "$data" "$CALLS/body-$(wc -l < "$CALLS/curl.log" | tr -d ' ')"; fi
case "$method $url" in
  "GET "*"/issues?"*) status=${STUB_LIST_STATUS:-200} body=${STUB_OPEN_ISSUES:-[]} ;;
  "POST "*/labels) status=${STUB_LABEL_STATUS:-201} body='{}' ;;
  "POST "*/issues) status=201 body='{"html_url": "https://github.invalid/owner/repo/issues/42"}' ;;
  "POST "*/dispatches) status=${STUB_DISPATCH_STATUS:-204} body= ;;
  *) status=404 body='{}' ;;
esac
printf '%s' "$body" > "$out"
printf '%s' "$status""#;

/// Logs each git command line the script runs, then runs it. When a test
/// set `$RACE_REPO`, it first moves that repository's main to
/// `$RACE_COMMIT`, once, just before the script's first push: someone else's
/// push landing between the script's read and its own.
const RECORDING_GIT: &str = r#"printf '%s\n' "$*" >> "$CALLS/git.log"
if [ -n "${RACE_REPO:-}" ]; then
  for arg in "$@"; do
    if [ "$arg" = push ] && [ ! -e "$CALLS/raced" ]; then
      : > "$CALLS/raced"
      "$REAL_GIT" --git-dir "$RACE_REPO" update-ref refs/heads/main "$RACE_COMMIT" || exit 97
    fi
  done
fi
exec "$REAL_GIT" "$@""#;

/// The header each token travels in: basic auth of `x-access-token:<token>`.
const FORGEJO_HEADER: &str = "Authorization: basic eC1hY2Nlc3MtdG9rZW46Zm9yZ2Vqby10ZXN0LXRva2Vu";
const GITHUB_HEADER: &str = "Authorization: basic eC1hY2Nlc3MtdG9rZW46Z2l0aHViLXRlc3QtdG9rZW4=";

#[derive(Clone, Copy)]
pub enum Side {
    Forgejo,
    Github,
}

impl Side {
    pub fn name(self) -> &'static str {
        match self {
            Side::Forgejo => "forgejo",
            Side::Github => "github",
        }
    }

    pub fn other(self) -> Side {
        match self {
            Side::Forgejo => Side::Github,
            Side::Github => Side::Forgejo,
        }
    }
}

/// What one run of the script printed and how it exited.
pub struct Run {
    pub ok: bool,
    pub stdout: String,
    pub stderr: String,
}

impl Run {
    /// Both streams, for assertion messages.
    pub fn transcript(&self) -> String {
        format!(
            "ok={}\n--- stdout\n{}--- stderr\n{}",
            self.ok, self.stdout, self.stderr
        )
    }
}

pub struct Rig {
    root: ScratchPath,
    real_git: PathBuf,
    env: Vec<(String, String)>,
}

impl Rig {
    /// Empty remotes, a scratch repository to build commits in, and the
    /// stub `curl` first on the script's PATH.
    pub fn new(name: &str) -> Self {
        let root = scratch_path(&format!("main-sync-{name}"));
        let _ = fs::remove_dir_all(&*root);
        for dir in ["stubs", "calls", "home", "tmp"] {
            fs::create_dir_all(root.join(dir)).unwrap();
        }
        let rig = Self {
            root,
            real_git: on_path("git"),
            env: Vec::new(),
        };
        for repo in ["work.git", "forgejo.git", "github.git"] {
            rig.git(&["init", "--quiet", "--bare", &rig.path(repo)]);
        }
        write_script(&rig.root.join("stubs/curl"), CURL_STUB);
        write_script(&rig.root.join("stubs/git"), RECORDING_GIT);
        rig
    }

    pub fn set(&mut self, key: &str, value: &str) {
        self.env.push((key.to_string(), value.to_string()));
    }

    fn path(&self, relative: &str) -> String {
        self.root.join(relative).to_str().unwrap().to_string()
    }

    fn repo(&self, side: Side) -> String {
        self.path(&format!("{}.git", side.name()))
    }

    /// A new commit with an empty tree, as its hash.
    pub fn commit(&self, parent: Option<&str>, message: &str) -> String {
        let work = format!("--git-dir={}", self.path("work.git"));
        let tree = self.git(&[&work, "mktree"]);
        let mut args = vec![work.as_str(), "commit-tree", &tree, "-m", message];
        if let Some(parent) = parent {
            args.extend(["-p", parent]);
        }
        self.git(&args)
    }

    /// Points a remote's main at `commit`, whatever it held.
    pub fn set_main(&self, side: Side, commit: &str) {
        let work = format!("--git-dir={}", self.path("work.git"));
        let refspec = format!("{commit}:refs/heads/main");
        self.git(&[
            &work,
            "push",
            "--quiet",
            "--force",
            &self.repo(side),
            &refspec,
        ]);
    }

    /// Mains that each hold one commit the other lacks, over a shared base:
    /// `(base, forgejo, github)`.
    pub fn split(&self, forgejo_message: &str, github_message: &str) -> (String, String, String) {
        let base = self.commit(None, "base");
        let forgejo = self.commit(Some(&base), forgejo_message);
        let github = self.commit(Some(&base), github_message);
        self.set_main(Side::Forgejo, &forgejo);
        self.set_main(Side::Github, &github);
        (base, forgejo, github)
    }

    pub fn main_of(&self, side: Side) -> Option<String> {
        let output = self.git_output(&[
            &format!("--git-dir={}", self.repo(side)),
            "rev-parse",
            "--verify",
            "--quiet",
            "refs/heads/main",
        ]);
        output
            .status
            .success()
            .then(|| String::from_utf8(output.stdout).unwrap().trim().to_string())
    }

    /// Makes `side`'s main move to `commit` right before the script pushes.
    pub fn race_before_push(&mut self, side: Side, commit: &str) {
        // The remote must hold the commit before its main can point at it.
        let work = format!("--git-dir={}", self.path("work.git"));
        let refspec = format!("{commit}:refs/race/pending");
        self.git(&[&work, "push", "--quiet", &self.repo(side), &refspec]);
        let repo = self.repo(side);
        self.set("RACE_REPO", &repo);
        self.set("RACE_COMMIT", commit);
    }

    /// The API calls the script made, as `METHOD URL AUTHORIZATION`.
    pub fn api_calls(&self) -> Vec<String> {
        fs::read_to_string(self.root.join("calls/curl.log"))
            .map(|log| log.lines().map(str::to_string).collect())
            .unwrap_or_default()
    }

    /// The git command lines the script ran.
    pub fn git_commands(&self) -> Vec<String> {
        fs::read_to_string(self.root.join("calls/git.log"))
            .map(|log| log.lines().map(str::to_string).collect())
            .unwrap_or_default()
    }

    /// The body the script posted in its `call`th API call, from 1.
    pub fn posted_body(&self, call: usize) -> String {
        fs::read_to_string(self.root.join(format!("calls/body-{call}"))).unwrap()
    }

    /// Runs the script against the two remotes. No token may reach its
    /// output, whatever happened.
    pub fn run(&self) -> Run {
        let path = format!("{}:{}", self.path("stubs"), std::env::var("PATH").unwrap());
        let mut command = self.isolated(Command::new("bash"));
        command
            .arg(SCRIPT)
            .env("PATH", path)
            .env("CALLS", self.path("calls"))
            .env("REAL_GIT", &self.real_git)
            .env(
                "SYNC_FORGEJO_URL",
                format!("file://{}", self.repo(Side::Forgejo)),
            )
            .env(
                "SYNC_GITHUB_URL",
                format!("file://{}", self.repo(Side::Github)),
            )
            .env("SYNC_FORGEJO_API", FORGEJO_API)
            .env("SYNC_GITHUB_API", GITHUB_API)
            .env("FORGEJO_TOKEN", FORGEJO_TOKEN)
            .env("GITHUB_FORWARD_TOKEN", GITHUB_TOKEN)
            .envs(self.env.iter().map(|(key, value)| (key, value)));
        let output = spawn_output(&mut command);
        let run = Run {
            ok: output.status.success(),
            stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
        };
        let transcript = run.transcript();
        for secret in [FORGEJO_TOKEN, GITHUB_TOKEN, FORGEJO_HEADER, GITHUB_HEADER] {
            assert!(
                !transcript.contains(secret),
                "token in output:\n{transcript}"
            );
        }
        self.assert_each_remote_gets_only_its_own_token();
        run
    }

    /// Every git command that names a remote carries that remote's token
    /// and not the other's.
    fn assert_each_remote_gets_only_its_own_token(&self) {
        let log = fs::read_to_string(self.root.join("calls/git.log")).unwrap_or_default();
        let forgejo = format!("file://{}", self.repo(Side::Forgejo));
        let github = format!("file://{}", self.repo(Side::Github));
        for line in log.lines() {
            let (own, other) = match (line.contains(&forgejo), line.contains(&github)) {
                (false, false) => continue,
                (true, false) => (FORGEJO_HEADER, GITHUB_HEADER),
                (false, true) => (GITHUB_HEADER, FORGEJO_HEADER),
                (true, true) => panic!("one git command names both remotes: {line}"),
            };
            assert!(line.contains(own) && !line.contains(other), "{line}");
        }
    }

    /// git and the script see no configuration but their own, write their
    /// scratch files under this rig, and ignore any repository an outer git
    /// pointed at.
    fn isolated(&self, mut command: Command) -> Command {
        for var in [
            "GIT_DIR",
            "GIT_WORK_TREE",
            "GIT_INDEX_FILE",
            "GIT_OBJECT_DIRECTORY",
            "GIT_ALTERNATE_OBJECT_DIRECTORIES",
        ] {
            command.env_remove(var);
        }
        command
            .current_dir(&*self.root)
            .env("HOME", self.path("home"))
            .env("XDG_CONFIG_HOME", self.path("home"))
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("TMPDIR", self.path("tmp"))
            .env("GIT_AUTHOR_NAME", "Sync Test")
            .env("GIT_AUTHOR_EMAIL", "sync-test@example.invalid")
            .env("GIT_COMMITTER_NAME", "Sync Test")
            .env("GIT_COMMITTER_EMAIL", "sync-test@example.invalid")
            .stdin(Stdio::null());
        command
    }

    fn git_output(&self, args: &[&str]) -> Output {
        let mut command = self.isolated(Command::new(&self.real_git));
        command.args(args);
        spawn_output(&mut command)
    }

    /// Stdout of a git command that must succeed, trimmed.
    fn git(&self, args: &[&str]) -> String {
        let output = self.git_output(args);
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    }
}

/// Held while a stub is written and while this process starts a child.
/// A child started in between would hold the stub's write descriptor until
/// its own exec, and the kernel refuses to run a file open for writing.
fn no_stub_open_for_writing() -> MutexGuard<'static, ()> {
    static GATE: Mutex<()> = Mutex::new(());
    GATE.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn write_script(path: &Path, body: &str) {
    let _exclusive = no_stub_open_for_writing();
    fs::write(path, format!("#!/usr/bin/env bash\n{body}\n")).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

fn spawn_output(command: &mut Command) -> Output {
    let child = {
        let _exclusive = no_stub_open_for_writing();
        command
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    };
    child.wait_with_output().unwrap()
}

/// An executable from this process's PATH, by absolute path.
fn on_path(name: &str) -> PathBuf {
    let path = std::env::var_os("PATH").expect("PATH");
    std::env::split_paths(&path)
        .map(|dir| dir.join(name))
        .find(|candidate| candidate.is_file())
        .unwrap_or_else(|| panic!("a {name} executable on PATH"))
}
