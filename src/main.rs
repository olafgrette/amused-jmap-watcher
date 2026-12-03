mod config;
mod jmap;
mod store;

use amused_sdk::{ChatSendError, Connection, Role};
use anyhow::{Context, Result};
use std::{
    collections::HashMap,
    env,
    path::{Path, PathBuf},
    process::ExitCode,
    time::Duration,
};
use tokio::{
    sync::watch,
    time::{Instant, sleep, sleep_until},
};

use config::Config;
use jmap::{Jmap, SelectionError, SetupError};
use store::Store;

const POLL: Duration = Duration::from_secs(60);

#[derive(Default)]
struct Backoff {
    failures: u32,
}

impl Backoff {
    fn delay(&mut self, reason: &dyn std::fmt::Display) -> Duration {
        let seconds = (1_u64 << self.failures.min(9)).min(300);
        eprintln!("{reason}; retrying in {seconds}s");
        self.failures = self.failures.saturating_add(1);
        Duration::from_secs(seconds)
    }
}

fn is_setup_error(error: &anyhow::Error) -> bool {
    error.is::<SetupError>() || error.is::<SelectionError>()
}

async fn poll(
    config: &Config,
    api: Jmap,
    store: &Store,
    ready: watch::Sender<Option<i64>>,
) -> Result<()> {
    let mut backoff = Backoff::default();
    let mut resolved_once = false;
    loop {
        // A path or Inbox role can move to another mailbox without a session change.
        let source = match api.resolve(config).await {
            Ok(source) => source,
            Err(e) if !resolved_once && is_setup_error(&e) => return Err(e),
            Err(e) => {
                if e.is::<SelectionError>() {
                    ready.send_if_modified(|scope| scope.take().is_some());
                }
                sleep(backoff.delay(&format_args!("JMAP: {e:#}"))).await;
                continue;
            }
        };
        resolved_once = true;
        let scope = store
            .watch(&config.jmap_session_url, &source.account, &source.mailbox)
            .context("select watch in state.sqlite3")?;
        if *ready.borrow() != Some(scope) {
            store
                .log_inactive(scope)
                .context("inspect inactive watches in state.sqlite3")?;
            ready.send_replace(Some(scope));
        }
        let old = store
            .checkpoint(scope)
            .context("read checkpoint from state.sqlite3")?;
        let (ids, next) = match api.changes(&source, old.as_ref()).await {
            Ok(update) => update,
            Err(e) => {
                sleep(backoff.delay(&format_args!("JMAP: {e:#}"))).await;
                continue;
            }
        };
        if let Err(e) = store::validate_ids(&ids) {
            sleep(backoff.delay(&format_args!("JMAP watch={scope}: {e}"))).await;
            continue;
        }
        store
            .save(scope, config, &ids, next, old.is_none())
            .context("save emails and checkpoint in state.sqlite3")?;
        if old.is_none() {
            eprintln!("watch started: {} existing emails recorded", ids.len());
        }
        ready.send_replace(Some(scope));
        backoff = Backoff::default();
        sleep(POLL).await;
    }
}

fn broker_refused_all(error: &ChatSendError) -> bool {
    let ChatSendError::Refused(rpc) = error else {
        return false;
    };
    matches!(
        (rpc.code, rpc.data.as_ref().and_then(|d| d["kind"].as_str())),
        (-32004, Some("unavailable")) | (-32000, Some("busy"))
    )
}

async fn deliver(
    store: &Store,
    socket: &Path,
    mut ready: watch::Receiver<Option<i64>>,
) -> Result<()> {
    let mut broker = None;
    let mut broker_backoff = Backoff::default();
    let mut broker_retry_at = Instant::now();
    // Only retry timing is volatile. Refused rows stay pending across restarts.
    let mut retries = HashMap::<i64, (Backoff, Instant)>::new();
    while ready.has_changed().is_ok() {
        let scope = *ready.borrow_and_update();
        let now = Instant::now();
        if now < broker_retry_at {
            tokio::select! {
                _ = ready.changed() => (),
                _ = sleep_until(broker_retry_at) => (),
            }
            continue;
        }
        let mut wake_at: Option<Instant> = None;
        let pending = match scope {
            Some(watch) => store
                .pending(watch, |row| {
                    if let Some(&(_, at)) = retries.get(&row).filter(|(_, at)| *at > now) {
                        wake_at = Some(wake_at.map_or(at, |old| old.min(at)));
                        return false;
                    }
                    true
                })
                .context("read pending emails from state.sqlite3")?,
            None => None,
        };
        let Some(item) = pending else {
            if let Some(at) = wake_at {
                tokio::select! {
                    _ = ready.changed() => (),
                    _ = sleep_until(at) => (),
                }
            } else {
                let _ = ready.changed().await;
            }
            continue;
        };
        let connection = match &broker {
            Some(connection) => connection,
            None => {
                let result = tokio::select! {
                    biased;
                    _ = ready.wait_for(|active| *active != scope) => continue,
                    result = Connection::connect(socket, Role::Client) => result,
                };
                match result {
                    Ok(connection) => broker.insert(connection),
                    Err(e) => {
                        broker_retry_at = Instant::now()
                            + broker_backoff.delay(&format_args!("connect to AMuseD: {e}"));
                        continue;
                    }
                }
            }
        };
        // Recheck after the handshake, before claiming the row.
        if ready.has_changed().is_err() || *ready.borrow() != scope {
            continue;
        }
        let client = connection.client();
        store
            .mark_sending(item.row)
            .context("mark email in flight in state.sqlite3")?;
        // Once marked, let the SDK decide the outcome even if polling stops.
        match client.send_chat_text(&item.destination, &item.text).await {
            Ok(ack) => {
                store
                    .finish(item.row, "sent", Some(&ack.message_id))
                    .context("record chat acknowledgement in state.sqlite3")?;
                retries.remove(&item.row);
            }
            Err(ChatSendError::OutcomeUnknown(e)) => {
                store
                    .finish(item.row, "uncertain", None)
                    .context("record uncertain delivery in state.sqlite3")?;
                retries.remove(&item.row);
                eprintln!(
                    "delivery uncertain: email={} side_chat={}: {e}",
                    item.id, item.destination
                );
                broker = None;
            }
            Err(e) => {
                store
                    .finish(item.row, "pending", None)
                    .context("return unsent email to pending in state.sqlite3")?;
                if broker_refused_all(&e) {
                    broker_retry_at = Instant::now()
                        + broker_backoff
                            .delay(&format_args!("AMuseD unavailable for delivery: {e}"));
                    continue;
                }
                broker = None;
                let (backoff, at) = retries
                    .entry(item.row)
                    .or_insert_with(|| (Backoff::default(), now));
                *at = Instant::now()
                    + backoff.delay(&format_args!("AMuseD did not send email={}: {e}", item.id));
            }
        }
        broker_backoff = Backoff::default();
    }
    Ok(())
}

async fn run(path: &Path) -> Result<()> {
    let (config, auth) = Config::load(path).map_err(|e| SetupError(format!("{e:#}")))?;
    let state = env::var_os("STATE_DIRECTORY")
        .filter(|dir| !dir.is_empty())
        .context("set STATE_DIRECTORY to a private state directory")?;
    let socket = env::var_os("AMUSED_SOCKET")
        .filter(|socket| !socket.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/run/amused/control.sock"));
    let store = Store::open(Path::new(&state)).context("initialize watcher state")?;
    let (tx, rx) = watch::channel(None);
    let mut delivery = std::pin::pin!(deliver(&store, &socket, rx));
    tokio::select! {
        result = poll(&config, Jmap::new(auth)?, &store, tx) => {
            // Returning from poll closes the watch channel and wakes the sender.
            match (result, delivery.await) {
                (Err(poll), Err(send)) => Err(send.context(format!("poll failed: {poll:#}; delivery also failed"))),
                (poll, send) => poll.and(send),
            }
        }
        result = &mut delivery => result,
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let mut args = env::args_os().skip(1);
    let usage = "Usage: amused-jmap-watcher <watch.toml>";
    let Some(path) = args.next() else {
        eprintln!("{usage}");
        return ExitCode::from(64);
    };
    if args.next().is_some() {
        eprintln!("{usage}");
        return ExitCode::from(64);
    }
    if path == "--help" || path == "-h" {
        println!("{usage}");
        return ExitCode::SUCCESS;
    }
    match run(Path::new(&path)).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("amused-jmap-watcher: {e:#}");
            if is_setup_error(&e) {
                ExitCode::from(78)
            } else {
                ExitCode::FAILURE
            }
        }
    }
}
