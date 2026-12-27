//! Record each delivery independently. Drop the state lock before invoking
//! any outside program, including an agent that might register another cue.
use crate::{Event, Route, State, Target, delivery, load, show_event};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, fs::File, path::Path};

#[derive(Serialize, Deserialize)]
pub struct Pending {
    pub event: u64,
    index: usize,
    route: Route,
    attempts: usize,
    due: Option<u64>,
}

impl Pending {
    pub fn new(event: u64, index: usize, route: Route, now: u64) -> Self {
        Self {
            event,
            index,
            route,
            attempts: 0,
            due: Some(now),
        }
    }
    fn target(&self) -> &Target {
        &self.route.notify[self.index]
    }
}

pub fn retry(state: &mut State, event: u64, target: &Target, now: u64) -> Result<()> {
    let p = state
        .pending
        .iter_mut()
        .find(|p| p.event == event && p.target() == target)
        .context("no outstanding delivery for this event and target")?;
    p.due = Some(now);
    p.attempts = 0;
    Ok(())
}

fn success(t: &Target) -> &'static str {
    match t {
        Target::Custom(_) => "completed",
        Target::Log => "recorded",
        Target::Codex => "queued",
        Target::Claude | Target::Agy => "completed",
        Target::Slack | Target::Webhook => "accepted",
    }
}

fn event(state: &mut State, id: u64) -> Result<&mut Event> {
    state
        .history
        .iter_mut()
        .find(|e| e.event_id == id)
        .context("missing event")
}

pub fn flush(
    path: &Path,
    now: u64,
    only: Option<(u64, Option<Target>)>,
    json: bool,
    mut failed: bool,
) -> Result<()> {
    let mut touched = BTreeSet::new();
    loop {
        let (lock, mut state) = load(path)?;
        let Some(p) = state.pending.iter_mut().find(|p| {
            only.as_ref().is_none_or(|(id, t)| {
                p.event == *id && t.as_ref().is_none_or(|target| p.target() == target)
            }) && p.due.is_some_and(|due| due <= now)
        }) else {
            let events: Vec<_> = state
                .history
                .iter()
                .filter(|e| touched.contains(&e.event_id))
                .collect();
            if json {
                println!("{}", serde_json::to_string(&events)?);
            } else {
                for e in events {
                    show_event(e);
                }
            }
            break;
        };
        let (id, index, target, route) = (p.event, p.index, p.target().clone(), p.route.clone());
        // An interrupted in-flight attempt remains uncertain, never auto-replayed.
        p.due = None;
        p.attempts += 1;
        let attempt = p.attempts;
        let item = event(&mut state, id)?;
        item.delivery[index] = format!("{target}: in flight or interrupted");
        let snapshot = item.clone();
        state.save(path)?;
        drop(lock);
        let outcome = delivery::deliver(&target, &route, &snapshot);
        let (_lock, mut state) = load(path)?;
        let pos = state
            .pending
            .iter()
            .position(|p| p.event == id && p.index == index)
            .context("missing delivery")?;
        let status = match outcome {
            Ok(()) => {
                state.pending.remove(pos);
                format!("{target}: {}", success(&target))
            }
            Err(e) => {
                failed = true;
                let retryable = e.is::<delivery::Retryable>()
                    || e.downcast_ref::<std::io::Error>()
                        .is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound);
                let mut status = format!("{target}: {e:#}");
                if retryable && attempt <= 3 {
                    let delay = [60, 300, 900][attempt - 1];
                    state.pending[pos].due = Some(now + delay);
                    status.push_str(&format!(" (retry in {delay}s)"));
                } else {
                    status.push_str(" (review before retry)");
                }
                status
            }
        };
        event(&mut state, id)?.delivery[index] = status;
        touched.insert(id);
        state.trim();
        state.save(path)?;
    }
    ensure!(
        !failed,
        "one or more queries or deliveries failed; check vcue list and history"
    );
    Ok(())
}

// One flusher at a time. A concurrent invocation can enqueue more work.
pub fn guard(path: &Path) -> Result<File> {
    let file = File::options()
        .write(true)
        .create(true)
        .truncate(false)
        .open(path.with_extension("dispatch"))?;
    file.try_lock()
        .context("delivery in progress; queued events will run on the next check")?;
    Ok(file)
}
