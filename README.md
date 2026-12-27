# vcue

Send a reminder to a human or resume an agent conversation when a Slurm job
ends. A single check runs from your workstation, records events and exits.
No agent needs to stay active between checks.

```sh
vcue watch cluster:12345
vcue every 3h --job cluster:12345 --message "Review the latest checkpoint"
vcue reconcile
vcue list
vcue history
```

By default all messages stay in local history. Choose destinations explicitly
with `--notify codex`, `--notify slack` or `--notify slack,codex`.
Each registration is independent. Use `vcue cancel 2` to remove cue 2.
This leaves the Slurm job alone.

## Install on Linux

From a checkout with a recent stable Rust toolchain and GNU coreutils:

```sh
cargo install --locked --path . --root "$HOME/.local"
export PATH="$HOME/.local/bin:$PATH"
vcue emit "Local test"
vcue history
```

Registration saves a cue. Run `vcue reconcile` manually, from cron, or with
the provided systemd user timer. To check every minute:

```sh
mkdir -p ~/.config/systemd/user
install -m 644 systemd/vcue.{service,timer} ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now vcue.timer
systemctl --user list-timers vcue.timer
```

The timer uses the user manager's environment and runs while that manager
is active. For unattended use, check login persistence and noninteractive
SSH access. Check service errors with `journalctl --user -u vcue.service`.
Disable checks with `systemctl --user disable --now vcue.timer`.
Schedules fire at the first eligible check. A 10-second cue may wait up to
the next minute. If several intervals elapsed, a recurring cue fires once.

## Watch a job

```sh
vcue watch user@cluster:12345 --on failure --notify slack
vcue watch cluster:12345_7 --on started
vcue watch local:12345 --on completed
vcue list --json
```

Use an SSH destination or `local` for the current machine. Watch jobs
belonging to the login account. Each check groups IDs by destination
and runs `sacct` and `squeue` once per destination. No compute node
installation or batch script edit is required. Use a single array element
when tracking arrays. Whole-array completion is not implemented.

| Condition | When the one-shot cue fires |
| --- | --- |
| `terminal` (default) | Final accounting record with an end time, including cancellation or node failure |
| `completed` | COMPLETED with exit status 0:0 |
| `failure` | Any other recognized terminal outcome, including cancellation |
| `started` | Running, suspended, completing, or a recorded start even if the job already ended |

Active queue entries take precedence over historical accounting, so a
visible requeue keeps the watch open. If a final state does not match the
condition, the watch retires quietly. A missing record or query error leaves
the watch pending. Check UNKNOWN watches for a wrong ID, missing accounting
or a connection issue. Polling can miss transitions between checks.
Register near submission time and cancel stale watches before IDs are reused.
Slurm success alone says nothing about the validity of experiment outputs.

## Agent reminders

```sh
vcue after 30m --notify codex --thread "$THREAD_ID" --message "Review the run log"
vcue every 3h --job cluster:12345 --notify codex --thread "$THREAD_ID" \
  --message "Check progress and report anomalies"
vcue watch cluster:12345 --notify codex --thread "$THREAD_ID" \
  --message "Review outputs and report the result"
```

Set `THREAD_ID` to a session UUID. Inside a Codex shell,
omit `--thread` to capture `CODEX_THREAD_ID` when registering. Codex
delivery uses [codex queue --resume](https://developers.openai.com/codex/cli/reference#codex-queue).
A running local Codex daemon is required to resume unloaded sessions.
Queued means the CLI accepted the request. Check the thread for execution.
Only use trusted messages because Codex treats them as follow-up prompts.

Durations accept a positive integer followed by s, m, h or d. With
`--job`, the clock starts at registration, reminders fire only while the
job is RUNNING and its terminal record retires the reminder. Register a
separate watch for the final report.

## Slack and explicit events

Slack delivery requires curl and a bot with permission to post to the target
channel. Set `VCUE_SLACK_TOKEN` and `VCUE_SLACK_CHANNEL` in the calling
environment. For the user timer, put these assignments in
`~/.config/vcue/env` with permissions 0600. Keep secrets out of messages.

```sh
vcue emit "Checkpoint published" --notify slack
vcue watch cluster:12345 --on terminal --notify slack,codex --thread "$THREAD_ID"
```

`emit` delivers immediately on the calling machine. It can be called by a
script or a dispatcher. Watches and credentials stay on the machine running
vcue. There is no inbound network listener.

## State and delivery

- State lives in `$XDG_STATE_HOME/vcue` or `~/.local/state/vcue`. Use
  `VCUE_STATE_DIR` for an isolated instance. The timer must see the same path.
- A file lock serializes operations. A concurrent command may return busy.
  Reconciliation makes no SSH connections when no job cues are registered.
- History retains the last 500 events. Messages and destinations may appear
  in local state or the user journal. Slack credentials are read at delivery.
- Each event is saved before delivery. A crash or warning can leave a pending
  or uncertain outcome. Inspect history and the destination before manually
  resending with `emit`. External sends are not retried automatically.
- Use `--json` for machine-readable output. History timestamps are Unix seconds.

Run `cargo test --locked` for isolated tests using simulated SSH, Slurm, Slack
and Codex commands.
