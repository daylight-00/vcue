use serde_json::Value;
use std::{fs, os::unix::fs::PermissionsExt, process::Command};
use tempfile::TempDir;

struct Sandbox(TempDir);
impl Sandbox {
    fn new() -> Self {
        Self(tempfile::tempdir().unwrap())
    }
    fn script(&self, name: &str, body: &str) {
        let path = self.0.path().join(name);
        fs::write(&path, format!("#!/bin/sh\nset -e\n{body}\n")).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
    }
    fn run(&self, args: &[&str], success: bool) -> Value {
        let root = self.0.path();
        let out = Command::new(env!("CARGO_BIN_EXE_vcue"))
            .current_dir(root)
            .env_clear()
            .env("VCUE_STATE_DIR", root.join("state"))
            .env("XDG_CONFIG_HOME", root.join("config"))
            .env("PATH", format!("{}:/usr/bin:/bin", root.display()))
            .env("VCUE_SLACK_TOKEN", "fake-token")
            .env("VCUE_SLACK_CHANNEL", "test")
            .env("VCUE_WEBHOOK_URL", "https://example.invalid/private")
            .args(args)
            .arg("--json")
            .output()
            .unwrap();
        assert_eq!(
            out.status.success(),
            success,
            "{:?}: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
        if out.stdout.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&out.stdout).unwrap()
        }
    }
}

#[test]
fn active_jobs_and_unknown_records_survive() {
    let s = Sandbox::new();
    s.script("ssh","echo called >> calls; printf '2|TIMEOUT|0:9|2024|2024\\n3|COMPLETED|0:0|2024|2024\\n@QUEUE\\n1|RUNNING\\n'");
    for id in ["1", "2", "3", "4"] {
        s.run(&["watch", &format!("test:{id}"), "--on", "failure"], true);
    }
    let events = s.run(&["reconcile"], true);
    assert_eq!(events.as_array().unwrap().len(), 1);
    assert!(events[0]["message"].as_str().unwrap().contains("TIMEOUT"));
    assert_eq!(
        fs::read_to_string(s.0.path().join("calls")).unwrap(),
        "called\n"
    );
    let pending = s.run(&["list"], true);
    assert_eq!(pending[0]["trigger"]["state"], "RUNNING");
    assert_eq!(pending[1]["trigger"]["state"], "UNKNOWN");
    assert_eq!(s.run(&["reconcile"], true), serde_json::json!([]));
    s.script("ssh", "exit 1");
    s.run(&["reconcile"], false);
    assert_eq!(s.run(&["list"], true).as_array().unwrap().len(), 2);
}

#[test]
fn reminders_coalesce_and_emit_does_not_run_scheduled_work() {
    let s = Sandbox::new();
    s.run(&["after", "1m"], true);
    s.run(&["every", "2h"], true);
    let path = s.0.path().join("state/state.json");
    let mut state: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    for c in state["active"].as_array_mut().unwrap() {
        c["trigger"]["due"] = 1.into();
    }
    fs::write(path, state.to_string()).unwrap();
    assert_eq!(s.run(&["emit", "check"], true).as_array().unwrap().len(), 1);
    assert_eq!(s.run(&["reconcile"], true).as_array().unwrap().len(), 2);
    assert_eq!(s.run(&["reconcile"], true), serde_json::json!([]));
    assert_eq!(s.run(&["cancel", "2"], true)["cancelled"], 2);
    assert_eq!(s.run(&["list"], true), serde_json::json!([]));
    s.run(&["every", "0s"], false);
    s.run(&["after", "1h", "--notify", "codex"], false);
}

#[test]
fn destinations_are_independent_and_warnings_are_visible() {
    let s = Sandbox::new();
    s.script(
        "codex",
        r#"printf '%s\n' "$@" > args; echo 'resume failed' >&2"#,
    );
    s.script("curl", r#"cat > request; printf '{"ok":true}\n200'"#);
    s.run(
        &[
            "emit",
            "checkpoint",
            "--notify",
            "codex,slack",
            "--thread",
            "session",
        ],
        false,
    );
    let event = &s.run(&["history"], true)[0];
    assert!(event["delivery"][0].as_str().unwrap().contains("warning"));
    assert_eq!(event["delivery"][1], "Slack: accepted");
    assert_eq!(
        fs::read_to_string(s.0.path().join("args")).unwrap(),
        "queue\n--thread\nsession\n--message\n[vcue #1] checkpoint\n--resume\n"
    );
    assert!(
        !fs::read_to_string(s.0.path().join("state/state.json"))
            .unwrap()
            .contains("fake-token")
    );
    assert_eq!(s.run(&["reconcile"], true), serde_json::json!([]));
}

#[test]
fn fast_jobs_still_report_start_and_exit() {
    let s = Sandbox::new();
    s.script("sacct", "echo '42_0|COMPLETED|0:0|2024|2024'");
    s.script("squeue", ":");
    for condition in ["started", "terminal", "completed"] {
        s.run(&["watch", "local:42_0", "--on", condition], true);
    }
    assert_eq!(s.run(&["reconcile"], true).as_array().unwrap().len(), 3);
    assert_eq!(s.run(&["list"], true), serde_json::json!([]));
}

#[test]
fn heartbeat_waits_for_running_and_retires_at_termination() {
    let s = Sandbox::new();
    s.run(&["every", "1h", "--job", "test:7"], true);
    let path = s.0.path().join("state/state.json");
    let mut state: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    state["active"][0]["trigger"]["due"] = 1.into();
    fs::write(path, state.to_string()).unwrap();
    s.script("ssh", "printf '@QUEUE\\n7|PENDING\\n'");
    assert_eq!(s.run(&["reconcile"], true), serde_json::json!([]));
    s.script("ssh", "printf '@QUEUE\\n7|RUNNING\\n'");
    assert_eq!(s.run(&["reconcile"], true).as_array().unwrap().len(), 1);
    s.script("ssh", "printf '7|NODE_FAIL|0:9|2025|2025\\n@QUEUE\\n'");
    assert_eq!(s.run(&["reconcile"], true), serde_json::json!([]));
    assert_eq!(s.run(&["list"], true), serde_json::json!([]));
}

#[test]
fn wait_does_not_register_or_lock() {
    let s = Sandbox::new();
    s.script("ssh", "printf '42|FAILED|1:0|2025|2025\\n@QUEUE\\n'");
    let r = s.run(
        &["wait", "test:42", "--on", "failure", "--timeout", "5s"],
        true,
    );
    assert_eq!(r["trigger"]["state"], "FAILED");
    s.run(&["wait", "test:42", "--on", "completed"], false);
    assert!(!s.0.path().join("state").exists());
}

#[test]
fn agents_validate_session_and_run_in_registration_workspace() {
    let s = Sandbox::new();
    let uuid = "12345678-1234-1234-1234-123456789abc";
    let dir = s.0.path().join("project with space");
    fs::create_dir(&dir).unwrap();
    s.script(
        "claude",
        r#"if [ "$1" = agents ]; then echo '[]'; exit; fi
test "$1" = --resume
test "$5" = -p
touch claude-ran
printf '{"session_id":"%s","subtype":"success","is_error":false}' "$2""#,
    );
    s.script(
        "agy",
        r#"test "$1" = --conversation
touch agy-ran
printf '{"conversation_id":"%s","status":"SUCCESS"}' "$2""#,
    );
    s.run(
        &[
            "emit",
            "review",
            "--notify",
            "claude,agy",
            "--cwd",
            dir.to_str().unwrap(),
            "--claude-session",
            uuid,
            "--agy-conversation",
            uuid,
        ],
        true,
    );
    assert!(dir.join("claude-ran").exists() && dir.join("agy-ran").exists());
    s.script(
        "agy",
        "echo '{\"conversation_id\":\"different\",\"status\":\"SUCCESS\"}'",
    );
    s.run(
        &[
            "emit",
            "review",
            "--notify",
            "agy",
            "--agy-conversation",
            uuid,
        ],
        false,
    );
    s.script(
        "claude",
        &format!("echo '[{{\"sessionId\":\"{uuid}\",\"state\":\"working\"}}]'"),
    );
    let fail = s.run(
        &[
            "emit",
            "review",
            "--notify",
            "claude",
            "--claude-session",
            uuid,
        ],
        false,
    );
    assert!(fail[0]["delivery"][0].as_str().unwrap().contains("active"));
    s.run(&["after", "1m", "--notify", "agy"], false);
}

#[test]
fn durable_retry_is_per_target_and_keys_survive_restart() {
    let s = Sandbox::new();
    s.script("codex", "echo called >> calls");
    s.script("curl", "cat >/dev/null; exit 7");
    let args = [
        "emit",
        "result",
        "--notify",
        "codex,slack",
        "--thread",
        "t",
        "--key",
        "experiment-1",
    ];
    let e = s.run(&args, false);
    assert!(e[0]["delivery"][1].as_str().unwrap().contains("retry in"));
    assert_eq!(s.run(&args, true)["duplicate"], true);
    assert_eq!(s.run(&["reconcile"], true), serde_json::json!([]));
    let path = s.0.path().join("state/state.json");
    let mut state: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    state["pending"][0]["due"] = 0.into();
    fs::write(&path, state.to_string()).unwrap();
    s.script("curl", r#"cat >/dev/null; printf '{"ok":true}\n200'"#);
    let e = s.run(&["reconcile"], true);
    assert_eq!(e[0]["delivery"][1], "Slack: accepted");
    assert_eq!(
        fs::read_to_string(s.0.path().join("calls")).unwrap(),
        "called\n"
    );
    s.run(&["retry", "1", "--target", "slack"], false);
}

#[test]
fn uncertain_delivery_needs_manual_retry() {
    let s = Sandbox::new();
    s.script("codex", "echo warning >&2");
    s.run(
        &["emit", "review", "--thread", "s", "--notify", "codex"],
        false,
    );
    s.script("codex", "touch delivered");
    s.run(&["reconcile"], true);
    assert!(!s.0.path().join("delivered").exists());
    s.run(&["retry", "1", "--target", "codex"], true);
    assert!(s.0.path().join("delivered").exists());
}

#[test]
fn multi_host_all_remembers_and_any_can_fire_early() {
    let s = Sandbox::new();
    s.script(
        "ssh",
        "printf '1|COMPLETED|0:0|2025|2025\\n@QUEUE\\n2|RUNNING\\n'",
    );
    s.run(&["wait", "east:1", "west:2", "--any"], true);
    s.run(&["watch", "east:1", "west:2", "--on", "completed"], true);
    assert_eq!(s.run(&["reconcile"], true), serde_json::json!([]));
    s.script("ssh", "printf '2|COMPLETED|0:0|2025|2025\\n@QUEUE\\n'");
    let e = s.run(&["reconcile"], true);
    let msg = e[0]["message"].as_str().unwrap();
    assert!(msg.contains("east:1") && msg.contains("west:2"));
    s.run(&["watch", "east:1", "east:1"], false);
}

#[test]
fn campaign_uses_one_snapshot_and_allows_recovery() {
    let s = Sandbox::new();
    s.script(
        "python3",
        "test \"$2\" = status; echo called >> calls; cat snapshot",
    );
    for event in ["failure", "completed"] {
        s.run(
            &["campaign", "demo", "--adapter", "python3", "--on", event],
            true,
        );
    }
    let snapshot = s.0.path().join("snapshot");
    fs::write(&snapshot,r#"{"drain":false,"campaigns":{"demo":{"total":3,"held":false,"done":0,"pending":1,"busy":0,"removed":1,"failed":1}}}"#).unwrap();
    assert_eq!(s.run(&["reconcile"], true).as_array().unwrap().len(), 1);
    assert_eq!(
        fs::read_to_string(s.0.path().join("calls")).unwrap(),
        "called\n"
    );
    fs::write(&snapshot,r#"{"drain":false,"campaigns":{"demo":{"total":3,"held":false,"done":2,"pending":0,"busy":0,"removed":1,"failed":0}}}"#).unwrap();
    assert_eq!(s.run(&["reconcile"], true).as_array().unwrap().len(), 1);
    assert_eq!(s.run(&["list"], true), serde_json::json!([]));
}

#[test]
fn webhook_retries_keep_the_same_request_and_hide_url() {
    let s = Sandbox::new();
    s.script("curl", r#"echo "$@" > argv; cat > request; printf '\n503'"#);
    s.run(&["emit", "example", "--notify", "webhook"], false);
    let dir = s.0.path();
    let first = fs::read_to_string(dir.join("request")).unwrap();
    assert!(first.contains("Idempotency-Key: vcue-"));
    assert!(first.contains("example.invalid/private"));
    for name in ["argv", "state/state.json"] {
        assert!(
            !fs::read_to_string(dir.join(name))
                .unwrap()
                .contains("example.invalid")
        );
    }
    assert!(
        s.run(&["history"], true)[0]["delivery"][0]
            .as_str()
            .unwrap()
            .contains("retry in 60s")
    );
    s.script("curl", r#"cat > request; printf '\n204'"#);
    let retry = s.run(&["retry", "1", "--target", "webhook"], true);
    assert_eq!(retry[0]["delivery"][0], "Webhook: accepted");
    assert_eq!(first, fs::read_to_string(dir.join("request")).unwrap());
    s.script("curl", r#"cat >/dev/null; printf '\n403'"#);
    let e = s.run(&["emit", "denied", "--notify", "webhook"], false);
    assert!(
        e[0]["delivery"][0]
            .as_str()
            .unwrap()
            .contains("review before retry")
    );
}

#[test]
fn mcp_exposes_only_scoped_read_tools() {
    use std::{io::Write, process::Stdio};
    let s = Sandbox::new();
    s.run(&["emit", "hidden"], true);
    s.run(&["emit", "visible", "--channel", "lab"], true);
    let mut child = Command::new(env!("CARGO_BIN_EXE_vcue"))
        .env_clear()
        .env("VCUE_STATE_DIR", s.0.path().join("state"))
        .args(["mcp", "--channel", "lab"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(br#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18"}}
{"jsonrpc":"2.0","method":"notifications/initialized"}
{"jsonrpc":"2.0","id":2,"method":"tools/list"}
{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"vcue_history"}}
{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"vcue_emit"}}
"#).unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success());
    let responses: Vec<Value> = serde_json::Deserializer::from_slice(&out.stdout)
        .into_iter()
        .map(Result::unwrap)
        .collect();
    assert_eq!(responses.len(), 4);
    assert_eq!(responses[0]["result"]["protocolVersion"], "2025-06-18");
    assert_eq!(responses[1]["result"]["tools"].as_array().unwrap().len(), 2);
    assert!(responses[2].to_string().contains("visible"));
    assert!(!responses[2].to_string().contains("hidden"));
    assert_eq!(responses[3]["error"]["code"], -32602);
}

impl Sandbox {
    fn config(&self, text: &str) {
        let dir = self.0.path().join("config/vcue");
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("config.toml"), text).unwrap();
    }
}

#[test]
fn custom_command_preserves_arguments_and_context() {
    let s = Sandbox::new();
    s.config(
        r#"[notify.lab]
command=["capture","{session}","{thread}","{event_id}","{cue_id}","{message}"]"#,
    );
    s.script(
        "capture",
        r#"test -z "$VCUE_SLACK_TOKEN$VCUE_WEBHOOK_URL"
test "$#" -eq 5
printf '%s\n' "$@" > captured
echo ignored"#,
    );
    s.script("ssh", "printf '8|COMPLETED|0:0|2024|2024\\n@QUEUE\\n'");
    let msg = "hello ' \" $(touch injected) {thread}\nsecond line";
    s.run(&["after", "1d"], true);
    s.run(
        &[
            "watch",
            "east:8",
            "--notify",
            "log,lab",
            "--session",
            "my session",
            "--thread",
            "thread-1",
            "--message",
            msg,
        ],
        true,
    );
    let event = s.run(&["reconcile"], true);
    assert_eq!(event[0]["delivery"][1], "lab: completed");
    let captured = fs::read_to_string(s.0.path().join("captured")).unwrap();
    assert!(captured.starts_with("my session\nthread-1\n1\n2\n[vcue #2]"));
    assert!(captured.ends_with(&format!("{msg}\n")));
    assert!(!s.0.path().join("injected").exists());
}

#[test]
fn custom_destinations_fail_early_and_do_not_override_builtins() {
    let s = Sandbox::new();
    for config in [
        "",
        r#"[notify.codex]
command=["cmd","{message}"]"#,
        r#"[notify.lab]
command=["cmd","{session}","{message}"]"#,
        r#"[notify.lab]
command=["cmd","{typo}","{message}"]"#,
        r#"[notify.lab]
command=["cmd","--text={message}"]"#,
    ] {
        s.config(config);
        s.run(&["after", "1m", "--notify", "lab"], false);
    }
    assert_eq!(s.run(&["list"], true), serde_json::json!([]));
    s.config("bad syntax");
    s.run(&["emit", "local"], true);
}

#[test]
fn custom_retry_uses_current_config_and_preserves_event_id() {
    let s = Sandbox::new();
    s.config(
        r#"[notify.lab]
command=["fail","{message}"]"#,
    );
    s.script("fail", "exit 75");
    let e = s.run(&["emit", "test", "--notify", "lab"], false);
    assert!(
        e[0]["delivery"][0]
            .as_str()
            .unwrap()
            .contains("retry in 60s")
    );
    s.config(
        r#"[notify.lab]
command=["capture","{event_id}","{message}"]"#,
    );
    s.script("capture", r#"echo "$1" > id"#);
    s.run(&["retry", "1", "--target", "lab"], true);
    assert_eq!(fs::read_to_string(s.0.path().join("id")).unwrap(), "1\n");
    s.run(&["retry", "1", "--target", "lab"], false);
}
