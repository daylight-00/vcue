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
            .env("PATH", format!("{}:/usr/bin:/bin", root.display()))
            .env("VCUE_SLACK_TOKEN", "fake-token")
            .env("VCUE_SLACK_CHANNEL", "test")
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
    s.script("curl", r#"cat > request; echo '{"ok":true}'"#);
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
