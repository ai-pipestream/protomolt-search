//! Two throwaway bare repositories standing in for Forgejo and GitHub, a
//! stub `curl` standing in for the GitHub API, a git wrapper that records
//! every git command line, and a run of the real script against them.

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::{Mutex, MutexGuard};

use super::scratch::{scratch_path, ScratchPath};

pub const FORGEJO_TOKEN: &str = "forgejo-test-token";
pub const GITHUB_TOKEN: &str = "github-test-token";
pub const GITHUB_API: &str = "https://github-api.invalid/repos/owner/repo";

/// The header each token travels in to git: basic auth of
/// `x-access-token:<token>`.
const FORGEJO_HEADER: &str = "Authorization: basic eC1hY2Nlc3MtdG9rZW46Zm9yZ2Vqby10ZXN0LXRva2Vu";
const GITHUB_HEADER: &str = "Authorization: basic eC1hY2Nlc3MtdG9rZW46Z2l0aHViLXRlc3QtdG9rZW4=";

const SCRIPT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/scripts/sync-main.sh");

/// Logs its raw arguments and `METHOD URL AUTHORIZATION` for each call, keeps
/// each posted body as `body-<call number>`, and answers from the `STUB_*`
/// variables a test sets. A created issue is answered with the title it was
/// posted with.
const CURL_STUB: &str = r#"printf '%s\n' "$*" >> "$CALLS/curl-argv.log"
out= method=GET url= data= auth=
while [ $# -gt 0 ]; do
  case $1 in
    -o) out=$2; shift 2 ;;
    -X) method=$2; shift 2 ;;
    --data) data=${2#@}; shift 2 ;;
    -H) header=$2; case $header in @*) header=$(cat "${header#@}") ;; esac
        case $header in Authorization:*) auth=${header#Authorization: } ;; esac; shift 2 ;;
    --connect-timeout|--max-time|-w) shift 2 ;;
    -*) shift ;;
    *) url=$1; shift ;;
  esac
done
echo "$method $url $auth" >> "$CALLS/curl.log"
if [ -n "$data" ]; then cp "$data" "$CALLS/body-$(wc -l < "$CALLS/curl.log" | tr -d ' ')"; fi
case "$method $url" in
  "GET "*"/issues?"*) status=${STUB_LIST_STATUS:-200} body=${STUB_OPEN_ISSUES:-[]} ;;
  "POST "*/labels) status=${STUB_LABEL_STATUS:-201} body='{}' ;;
  "POST "*/issues) status=${STUB_ISSUE_STATUS:-201}
    body="{\"html_url\": \"https://github.invalid/owner/repo/issues/42\", \"title\": $(sed -n 's/^{"title":\("[^"]*"\).*/\1/p' "$data")}" ;;
  *) status=404 body='{}' ;;
esac
printf '%s' "$body" > "$out"
printf '%s' "$status""#;

/// Logs each git command line the script runs, with every setting it passes
/// through the environment, then runs it. Before each push it moves
/// `$RACE_REPO`'s main to the next commit listed in `$CALLS/race-steps`:
/// someone else's push landing between the script's read and its own.
/// `LIE_AFTER_PUSH` reports a failure for a push that landed,
/// `FAIL_READS_AFTER_PUSH` loses the network once a push was tried, and
/// `FAIL_MERGE_BASE` makes git unable to compare two commits.
const RECORDING_GIT: &str = r#"line="$*"
for ((i = 0; i < ${GIT_CONFIG_COUNT:-0}; i++)); do
  key="GIT_CONFIG_KEY_$i" value="GIT_CONFIG_VALUE_$i"
  line="$line [${!key}=${!value}]"
done
printf '%s\n' "$line" >> "$CALLS/git.log"
pushing= reading= comparing=
for arg in "$@"; do
  case $arg in push) pushing=1 ;; ls-remote) reading=1 ;; --is-ancestor) comparing=1 ;; esac
done
if [ -n "$comparing" ] && [ -n "${FAIL_MERGE_BASE:-}" ]; then exit 128; fi
if [ -n "$reading" ] && [ -n "${FAIL_READS_AFTER_PUSH:-}" ] && [ -e "$CALLS/pushed" ]; then
  echo "fatal: unable to access the remote" >&2
  exit 128
fi
if [ -n "$pushing" ]; then
  : > "$CALLS/pushed"
  steps="$CALLS/race-steps"
  if [ -s "$steps" ]; then
    next=$(head -n 1 "$steps")
    tail -n +2 "$steps" > "$steps.rest" && mv "$steps.rest" "$steps"
    "$REAL_GIT" --git-dir "$RACE_REPO" update-ref refs/heads/main "$next" || exit 97
  fi
  if [ -n "${LIE_AFTER_PUSH:-}" ]; then
    "$REAL_GIT" "$@" || exit 96
    echo "error: the connection was reset" >&2
    exit 1
  fi
fi
exec "$REAL_GIT" "$@""#;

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
    /// stubs first on the script's PATH. The remotes accept forced pushes on
    /// purpose: a script that forced would get its way here.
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

    fn url(&self, side: Side) -> String {
        format!("file://{}", self.repo(side))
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

    /// Copies `commit` into a remote under `remote_ref`, whatever it held.
    fn store(&self, side: Side, commit: &str, remote_ref: &str) {
        let work = format!("--git-dir={}", self.path("work.git"));
        let refspec = format!("{commit}:{remote_ref}");
        let repo = self.repo(side);
        self.git(&[&work, "push", "--quiet", "--force", &repo, &refspec]);
    }

    /// Points a remote's main at `commit`, whatever it held.
    pub fn set_main(&self, side: Side, commit: &str) {
        self.store(side, commit, "refs/heads/main");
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

    /// Makes `side`'s main move to the next of `steps` right before each of
    /// the script's pushes.
    pub fn race_before_push(&mut self, side: Side, steps: &[&str]) {
        for (n, commit) in steps.iter().enumerate() {
            self.store(side, commit, &format!("refs/race/{n}"));
        }
        fs::write(self.root.join("calls/race-steps"), steps.join("\n") + "\n").unwrap();
        let repo = self.repo(side);
        self.set("RACE_REPO", &repo);
    }

    /// Makes `side` deny every push, as a server policy would; the rig's own
    /// pushes included, so call it last.
    pub fn refuse_pushes(&self, side: Side) {
        let hook = self
            .root
            .join(format!("{}.git/hooks/pre-receive", side.name()));
        write_script(&hook, "echo 'denied by policy' >&2\nexit 1");
    }

    /// The API calls the script made, as `METHOD URL AUTHORIZATION`.
    pub fn api_calls(&self) -> Vec<String> {
        self.lines("calls/curl.log")
    }

    /// The git command lines the script ran.
    pub fn git_commands(&self) -> Vec<String> {
        self.lines("calls/git.log")
    }

    fn lines(&self, relative: &str) -> Vec<String> {
        fs::read_to_string(self.root.join(relative))
            .map(|log| log.lines().map(str::to_string).collect())
            .unwrap_or_default()
    }

    /// The body the script posted in its `call`th API call, from 1.
    pub fn posted_body(&self, call: usize) -> String {
        fs::read_to_string(self.root.join(format!("calls/body-{call}"))).unwrap()
    }

    /// Runs the script against the two remotes, then checks what must hold
    /// whatever happened: no token in its output, each remote addressed with
    /// its own token only, and no push but a plain one.
    pub fn run(&self) -> Run {
        let path = format!("{}:{}", self.path("stubs"), std::env::var("PATH").unwrap());
        let mut command = self.isolated(Command::new("bash"));
        command
            .arg(SCRIPT)
            .env("PATH", path)
            .env("CALLS", self.path("calls"))
            .env("REAL_GIT", &self.real_git)
            .env("SYNC_FORGEJO_URL", self.url(Side::Forgejo))
            .env("SYNC_GITHUB_URL", self.url(Side::Github))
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
        for line in self.git_commands() {
            self.assert_own_token_only(&line);
            assert_plain_push(&line);
            assert!(
                !line.contains(" fetch ") || line.contains(" --no-tags "),
                "{line}"
            );
        }
        for line in self.lines("calls/curl-argv.log") {
            assert!(
                !line.contains(GITHUB_TOKEN),
                "token on curl's command line: {line}"
            );
            assert!(
                line.contains("--max-time "),
                "curl without a time limit: {line}"
            );
        }
        // The scratch directory, with the header file, is gone.
        let left: Vec<_> = fs::read_dir(self.root.join("tmp")).unwrap().collect();
        assert!(left.is_empty(), "left behind: {left:?}");
        run
    }

    /// A git command that names a remote carries that remote's token, scoped
    /// to that remote's URL, as its only header, and a stall limit.
    fn assert_own_token_only(&self, line: &str) {
        let forgejo = self.url(Side::Forgejo);
        let github = self.url(Side::Github);
        let (url, own, other) = match (line.contains(&forgejo), line.contains(&github)) {
            (false, false) => return,
            (true, false) => (forgejo, FORGEJO_HEADER, GITHUB_HEADER),
            (false, true) => (github, GITHUB_HEADER, FORGEJO_HEADER),
            (true, true) => panic!("one git command names both remotes: {line}"),
        };
        let scoped = format!("[http.{url}.extraHeader={own}]");
        assert!(line.contains(&scoped) && !line.contains(other), "{line}");
        assert_eq!(line.matches("extraHeader").count(), 1, "{line}");
        for limit in ["[http.lowSpeedLimit=1000]", "[http.lowSpeedTime=60]"] {
            assert!(line.contains(limit), "{line}");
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
            "GIT_CONFIG_COUNT",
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

/// A push is `push --quiet <remote> <hash>:refs/heads/main` and nothing
/// else: no force flag, no `+` refspec, no mirror or delete.
fn assert_plain_push(line: &str) {
    let words: Vec<&str> = line.split_whitespace().collect();
    let Some(at) = words.iter().position(|word| *word == "push") else {
        return;
    };
    let refspec = words.get(at + 3).copied().unwrap_or_default();
    let plain = words.get(at + 1) == Some(&"--quiet")
        && words
            .get(at + 2)
            .is_some_and(|url| url.starts_with("file://"))
        && refspec.len() == 40 + ":refs/heads/main".len()
        && refspec.ends_with(":refs/heads/main")
        && refspec[..40].bytes().all(|b| b.is_ascii_hexdigit())
        && words.get(at + 4).is_some_and(|next| next.starts_with('['));
    assert!(plain, "not a plain fast-forward push: {line}");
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
