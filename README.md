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
with `--notify codex`, `--notify claude`, `--notify agy`, `--notify slack`,
`--notify webhook` or a comma-separated combination.
Use a unique `--key run-42-end` to make registration or emission idempotent.
The last 500 distinct keys are shared across commands, including fired and
cancelled cues. A duplicate returns the original cue ID and ignores new options.
Without a key each registration is independent. Use `vcue cancel 2` to remove cue 2.
This leaves the Slurm job alone.

## Install on Linux

From a checkout with a recent stable Rust toolchain and GNU coreutils:

```sh
cargo install --locked --path . --root "$HOME/.local"
export PATH="$HOME/.local/bin:$PATH"
vcue doctor
vcue emit "Local test"
vcue history
```

`vcue doctor` checks local CLI capabilities and environment variables without
sending a message. Check the timer environment separately. The service waits
for the batch to finish, with individual timeouts on queries and deliveries.
Long agent turns can delay subsequent checks.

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

## Multiple jobs and foreground waits

```sh
vcue watch east:123 west:456 --on completed
vcue watch east:123 west:456 --any --on failure --notify slack
vcue wait east:123 west:456 --interval 30s --timeout 6h --json
```

All jobs must match by default. Each match is remembered across polls.
Use `--any` for the first matching poll. Register both watches above to
distinguish total success from an early failure. `wait` polls in the current
process and prints one matching event without writing state. It exits nonzero
on timeout or when a match becomes impossible. Query errors go to stderr
and polling continues. This works with a client that monitors command output.

## Custom destinations

Add a named command to `~/.config/vcue/config.toml` (or
`$XDG_CONFIG_HOME/vcue/config.toml`). Built-in destinations work without
this file and their names are reserved.

```toml
[notify.desktop]
command = ["notify-send", "vcue", "{message}"]

[notify.review]
command = ["/opt/lab/review", "--session", "{session}", "--event", "{event_id}", "{message}"]
```

```sh
vcue watch east:123 --notify desktop
vcue watch east:123 west:456 --notify review --session run42
vcue emit "Campaign finished" --key run42-end --notify desktop,review --session run42
```

Use the last pattern in a dispatcher that already knows when a campaign ends.
Run it on the machine with the desired vcue environment. For dispatchers
without an event hook, use the campaign watcher below.

Each placeholder occupies one argument. `{message}` is required and includes
the cue prefix. `{cue_id}` identifies the registration, `{event_id}` identifies
one occurrence, `{session}` takes `--session`, and `{thread}` takes `--thread`
or the registration-time `CODEX_THREAD_ID`. A single registration shares
these values across destinations.

Only configure trusted programs. Use an absolute path or a program available
on the timer's PATH. vcue passes arguments directly without shell expansion.
Keep secrets out of arguments and never pass messages as shell code.
Commands run in the registration directory or `--cwd` with a 180-second
timeout. Standard streams are discarded. Exit 0 confirms command success,
75 requests a retry, and other nonzero exits require review. A custom
agent wrapper must check its own session and response. The built-in agent
adapters retain their provider-specific checks.

Only the destination name and route context are saved. Delivery and retries
read the current config, so editing a command also changes pending deliveries.
Use a new name to change the command for future registrations only.

## Dispatcher campaigns

```sh
vcue campaign run42 --adapter ./project_pool.py --on completed
vcue campaign run42 --host east --adapter /srv/project/pool.py --on blocked
```

Use a trusted Python adapter that prints dispatcher status JSON when invoked
with `status`. Specify a virtual environment with `--python /path/to/python`.
The report contains a `campaigns` map keyed by name, with counts for
`total`, `done`, `pending`, `busy`, `failed`, `removed` and a `held` flag.
`completed` requires at least one done shard and all others done or removed.
`failure` fires on any failed shard. `blocked` covers failed or held campaigns.
`drained` requires the top-level `drain` flag and no busy shard in this campaign.
Each watch fires once. A completion watch survives failures while shards retry.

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

### Claude Code and Antigravity

```sh
vcue watch east:123 --notify claude --claude-session "$SESSION_UUID"
vcue after 30m --notify agy --agy-conversation "$CONVERSATION_UUID" --cwd "$PWD"
```

Use a saved, idle conversation. Supply the full UUID via the flag or set
`CLAUDE_CODE_SESSION_ID` or `AGY_CONVERSATION_ID` yourself. The workspace
defaults to the registration directory. These adapters invoke a headless turn
with [Claude Code](https://code.claude.com/docs/en/headless) or
[Antigravity](https://antigravity.google/docs/cli/headless/) and verify the
returned ID and success status. They allow 180 seconds and keep the CLI's
normal permissions. Treat prompts and workspaces as trusted. Claude sessions
reported active by `claude agents --json` require manual review. A headless
turn may not appear in an already running terminal.

### MCP and Claude Channels

Configure a local stdio MCP server with command `vcue` and arguments
`["mcp"]`. It exposes read-only `vcue_list` and `vcue_history` (latest 50)
tools. For a live channel use arguments `["mcp", "--channel", "lab"]`
and enable that server in a compatible client following the
[Claude Channels instructions](https://code.claude.com/docs/en/channels-reference).

```sh
vcue watch east:123 --channel lab --message "Review the final metrics"
```

A named server scopes both tools to its tag. It checks local state every
second while connected and sends new matching events to each listener.
No replay or acknowledgment is provided. Use history to catch up. Tags are
filters within one user's state. Only connect trusted clients. Scheduled
events still require reconciliation.

## Slack, webhooks and explicit events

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

For an outgoing webhook set `VCUE_WEBHOOK_URL` to an HTTPS endpoint in
the delivery environment and use `--notify webhook`. The JSON POST contains
`event_id`, `cue_id`, `at` (Unix seconds) and `message`. Return a 2xx code.
Deduplicate retries using the stable `Idempotency-Key` header per vcue
instance. Redirects are disabled.

## State and delivery

- State lives in `$XDG_STATE_HOME/vcue` or `~/.local/state/vcue`. Use
  `VCUE_STATE_DIR` for an isolated instance. The timer must see the same path.
- A file lock serializes operations. A concurrent command may return busy.
  Reconciliation makes no SSH connections when no job cues are registered.
- History retains the latest 500 events plus older outstanding deliveries.
  Messages and destinations may appear in state or the user journal.
  Slack and webhook secrets are read at delivery.
- Each destination is tracked separately. Known transient failures such as
  connection refusal, rate limits and webhook 5xx responses are retried on
  reconciliation after 1, 5 and 15 minutes. Successful targets stay complete.
- Check `vcue history --json` and the destination before retrying a warning,
  timeout or interrupted attempt. Use `vcue retry 42 --target webhook` with
  the **event ID**. The cue number in the message can span multiple events.
  Old 0.1 history entries have event ID zero and cannot be retried.
- Use `--json` for machine-readable output. History timestamps are Unix seconds.

Run `cargo test --locked` for isolated CLI and protocol tests.
