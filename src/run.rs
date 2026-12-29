use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;

use serde_json::{Map, Value};
use tokio::time::{Instant, sleep, sleep_until, timeout};
use tokio_util::sync::CancellationToken;

use crate::client::{CANCEL_JOBS_API, CANCEL_LEGACY, Client, QueueOptions};
use crate::error::{BoxError, Error, ExecutionFailed, Result};
use crate::events::Event;
use crate::json::{self, is_job_id, new_uuid};
use crate::models::HistoryEntry;
use crate::workflow::Workflow;
use crate::ws::{CONNECT_TIMEOUT, EventStream};

pub(crate) const CLEANUP_TIMEOUT: Duration = Duration::from_secs(5);
pub(crate) const CLEANUP_BUDGET: Duration = Duration::from_secs(10);
const CLEANUP_SETTLE: Duration = Duration::from_millis(300);
pub(crate) const INTERRUPT_RETRY: Duration = Duration::from_millis(500);
const SOCKET_HISTORY_CHECK: Duration = Duration::from_secs(10);
const TRANSIENT_RETRIES: usize = 3;
const RETRY_WAIT: Duration = Duration::from_millis(500);

/// The first ComfyUI release whose /interrupt only stops the prompt named by prompt_id.
const TARGETED_MIN_VERSION: [u64; 3] = [0, 3, 57];

// Where the queue request stands, for cleanup.
const NOT_SENT: u8 = 0;
const IN_FLIGHT: u8 = 1;
const ANSWERED: u8 = 2;

type OnEvent = Box<dyn FnMut(&Event) -> std::result::Result<(), BoxError> + Send>;

/// Options for [`Client::run`].
#[derive(Default)]
#[non_exhaustive]
pub struct RunOptions {
    /// Prompt id for the prompt; a new lowercase UUID by default.
    pub prompt_id: Option<String>,
    /// Put the prompt at the front of the queue.
    pub front: bool,
    /// Fields to add to `extra_data`.
    pub extra_data: Option<Map<String, Value>>,
    /// The slowest history poll when the websocket isn't available. Default 1s.
    pub poll_interval: Option<Duration>,
    /// Stops the run when cancelled; the run then cleans up and returns [`Error::Cancelled`].
    pub cancel: Option<CancellationToken>,
    on_event: Option<OnEvent>,
}

impl std::fmt::Debug for RunOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RunOptions")
            .field("prompt_id", &self.prompt_id)
            .field("front", &self.front)
            .field("extra_data", &self.extra_data)
            .field("poll_interval", &self.poll_interval)
            .field("cancel", &self.cancel)
            .field("on_event", &self.on_event.is_some())
            .finish()
    }
}

impl RunOptions {
    /// Default options.
    pub fn new() -> Self {
        Self::default()
    }
    /// Sets [`RunOptions::prompt_id`].
    pub fn prompt_id(mut self, id: impl Into<String>) -> Self {
        self.prompt_id = Some(id.into());
        self
    }
    /// Sets [`RunOptions::front`].
    pub fn front(mut self, front: bool) -> Self {
        self.front = front;
        self
    }
    /// Sets [`RunOptions::extra_data`].
    pub fn extra_data(mut self, extra: Map<String, Value>) -> Self {
        self.extra_data = Some(extra);
        self
    }
    /// Sets [`RunOptions::poll_interval`].
    pub fn poll_interval(mut self, d: Duration) -> Self {
        self.poll_interval = Some(d);
        self
    }
    /// Sets [`RunOptions::cancel`].
    pub fn cancel(mut self, token: CancellationToken) -> Self {
        self.cancel = Some(token);
        self
    }
    /// Called for websocket events that belong to this prompt, plus queue status and node text that carry no
    /// prompt id. Returning an error stops the run (with cleanup) and comes back as [`Error::Callback`].
    pub fn on_event<F>(mut self, f: F) -> Self
    where
        F: FnMut(&Event) -> std::result::Result<(), BoxError> + Send + 'static,
    {
        self.on_event = Some(Box::new(f));
        self
    }
}

/// Cleans up a run whose future was dropped before it finished.
struct CleanupGuard {
    client: Client,
    id: String,
    state: Arc<AtomicU8>,
    handle: tokio::runtime::Handle,
    armed: bool,
}

impl CleanupGuard {
    /// Starts cleanup in its own task, so it finishes even if the run future is dropped meanwhile.
    fn spawn(&mut self, unsure: bool) -> tokio::task::JoinHandle<()> {
        self.armed = false;
        let client = self.client.clone();
        let id = self.id.clone();
        self.handle
            .spawn(async move { client.clean_up(&id, unsure).await })
    }
}

impl Drop for CleanupGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let st = self.state.load(Ordering::SeqCst);
        if st != NOT_SENT {
            drop(self.spawn(st == IN_FLIGHT));
        }
    }
}

impl Client {
    /// Queues `workflow`, waits for it to finish and returns its history entry.
    ///
    /// Progress comes from a websocket opened for this call only. If the socket can't connect or drops, `run`
    /// polls `/history` instead. It also checks history now and then while following the socket, so a silent
    /// socket can't stall it.
    ///
    /// If the run ends early (the cancel token fires, `on_event` returns an error, a network error) the prompt
    /// is cancelled on the server, best effort: one jobs cancel call on ComfyUI 0.26.0 and newer, see
    /// [`Client::cancel_prompt`]. That cleanup can delay the return by a few seconds, at most about 10s if the
    /// server stops answering. Dropping the future (say, from `tokio::time::timeout`) runs the same cleanup in a
    /// spawned task. Single failed history or queue checks (a timeout, a 5xx from a proxy) are retried.
    ///
    /// If the queue request failed or was cancelled before its reply came back, the server may still have the
    /// prompt. Cleanup then checks for it at about 0.3s and again at about 0.6s or later, removing or
    /// interrupting it each time. A 4xx answer means the request was turned away, so cleanup makes one quick
    /// pass instead. A prompt that shows up in the queue after the last check can still run; check
    /// [`Client::queue`] or [`Client::history_for`] with the prompt id if that matters.
    ///
    /// Errors to expect: [`Error::PromptRejected`], [`Error::ExecutionFailed`], [`Error::ExecutionInterrupted`],
    /// [`Error::PromptLost`], [`Error::Cancelled`] and [`Error::Callback`].
    pub async fn run(&self, workflow: &Workflow, mut opts: RunOptions) -> Result<HistoryEntry> {
        let id = opts
            .prompt_id
            .take()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(new_uuid);
        let token = opts.cancel.take().unwrap_or_default();
        if token.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let state = Arc::new(AtomicU8::new(NOT_SENT));
        let mut guard = CleanupGuard {
            client: self.clone(),
            id: id.clone(),
            state: state.clone(),
            handle: tokio::runtime::Handle::current(),
            armed: true,
        };
        // A finished run wins over a cancel that arrives at the same moment.
        let res = tokio::select! {
            biased;
            r = self.run_inner(workflow, &id, &mut opts, &state, &token) => r,
            _ = token.cancelled() => Err(Error::Cancelled),
        };
        match res {
            Ok(h) => {
                guard.armed = false;
                Ok(h)
            }
            Err(e) if e.is_prompt_outcome() => {
                guard.armed = false;
                Err(e)
            }
            Err(e) => {
                let st = state.load(Ordering::SeqCst);
                if st != NOT_SENT {
                    // Spawned and awaited: dropping this future now doesn't stop the cleanup.
                    let _ = guard.spawn(st == IN_FLIGHT).await;
                } else {
                    guard.armed = false;
                }
                if token.is_cancelled() {
                    Err(Error::Cancelled)
                } else {
                    Err(e)
                }
            }
        }
    }

    async fn run_inner(
        &self,
        workflow: &Workflow,
        id: &str,
        opts: &mut RunOptions,
        state: &AtomicU8,
        token: &CancellationToken,
    ) -> Result<HistoryEntry> {
        let poll = opts
            .poll_interval
            .filter(|d| !d.is_zero())
            .unwrap_or(Duration::from_secs(1));
        let socket_id = new_uuid();
        let mut stream = None;
        let mut early = Vec::new();
        if let Ok(mut s) = self.events_as(&socket_id).await {
            // The server registers the socket under its id before it sends the first status, so prompts queued
            // after that reach the socket.
            let ok;
            (early, ok) = await_registered(&mut s).await;
            if ok {
                stream = Some(s);
            } else {
                s.close().await;
            }
        }
        if token.is_cancelled() {
            return Err(Error::Cancelled);
        }

        let qopts = QueueOptions {
            prompt_id: Some(id.to_string()),
            front: opts.front,
            extra_data: opts.extra_data.clone(),
            partial_execution_targets: None,
        };
        state.store(IN_FLIGHT, Ordering::SeqCst);
        match self.queue_prompt_as(workflow, &qopts, &socket_id).await {
            Ok(_) => state.store(ANSWERED, Ordering::SeqCst),
            Err(e) => {
                // A 4xx is an answer: the request was turned away, so nothing is still on its way.
                if e.status().is_some_and(|s| (400..500).contains(&s)) {
                    state.store(ANSWERED, Ordering::SeqCst);
                }
                return Err(e);
            }
        }
        for e in &early {
            emit(&mut opts.on_event, e, token)?;
        }
        if let Some(mut s) = stream {
            let r = self
                .follow_socket(&mut s, id, poll, &mut opts.on_event, token)
                .await;
            s.close().await;
            r?;
        }
        self.await_history(id, poll).await
    }

    /// Returns when the prompt finished, when history shows it done, or when the socket ended without saying
    /// (the caller then polls).
    async fn follow_socket(
        &self,
        s: &mut EventStream,
        id: &str,
        poll: Duration,
        on_event: &mut Option<OnEvent>,
        token: &CancellationToken,
    ) -> Result<()> {
        let check = SOCKET_HISTORY_CHECK.max(poll);
        let mut missing = 0;
        let mut deadline = Instant::now() + check;
        loop {
            tokio::select! {
                _ = sleep_until(deadline) => {
                    // Events or not: make sure the prompt didn't finish without us hearing, or vanish from the
                    // queue (a cleared queue sends no event for it).
                    match retrying(|| self.history_for(id)).await? {
                        Some(h) => {
                            if h.completed() || !h.status_text().is_empty() {
                                return Ok(());
                            }
                            missing = 0;
                        }
                        None => {
                            if self.is_queued(id).await? {
                                missing = 0;
                            } else {
                                missing += 1;
                                if missing >= 2 && retrying(|| self.history_for(id)).await?.is_none() {
                                    return Err(Error::PromptLost { prompt_id: id.to_string() });
                                }
                            }
                        }
                    }
                    deadline = Instant::now() + check;
                }
                r = s.next() => {
                    let Ok(Some(e)) = r else { return Ok(()) };
                    if e.prompt_id().is_some_and(|p| p != id) {
                        continue;
                    }
                    emit(on_event, &e, token)?;
                    let mine = e.prompt_id() == Some(id);
                    match e {
                        Event::ExecutionSuccess { .. } if mine => return Ok(()),
                        Event::Executing { node_id: None, .. } if mine => return Ok(()),
                        Event::ExecutionError(mut f) if mine => {
                            f.prompt_id = id.to_string();
                            return Err(Error::ExecutionFailed(Box::new(f)));
                        }
                        Event::ExecutionInterrupted { node_id, .. } if mine => {
                            return Err(Error::ExecutionInterrupted { prompt_id: id.to_string(), node_id });
                        }
                        _ => {}
                    }
                }
            }
        }
    }

    /// Polls until the history entry is complete. The server writes history just after it reports success.
    async fn await_history(&self, id: &str, poll: Duration) -> Result<HistoryEntry> {
        let mut wait = Duration::from_millis(50);
        let (mut missing, mut polls) = (0, 0);
        loop {
            let h = retrying(|| self.history_for(id)).await?;
            if let Some(h) = &h {
                if h.completed() || !h.status_text().is_empty() {
                    if h.status_text() == "error" {
                        return Err(history_failure(id, h));
                    }
                    return Ok(h.clone());
                }
            } else {
                // Every few polls, check the prompt is still queued. Gone from both queue and history means
                // lost.
                polls += 1;
                if polls % 5 == 0 {
                    if self.is_queued(id).await? {
                        missing = 0;
                    } else {
                        missing += 1;
                        if missing >= 3 {
                            if retrying(|| self.history_for(id)).await?.is_none() {
                                return Err(Error::PromptLost {
                                    prompt_id: id.to_string(),
                                });
                            }
                            continue;
                        }
                    }
                }
            }
            sleep(wait).await;
            wait = (wait * 2).min(poll);
        }
    }

    async fn is_queued(&self, id: &str) -> Result<bool> {
        Ok(retrying(|| self.queue()).await?.contains(id))
    }

    /// Cancels the prompt after a run ended early. On servers with the jobs cancel call (ComfyUI 0.26.0+)
    /// that's one call the server checks itself, resent while the prompt is still listed as running. Otherwise
    /// it takes the prompt off the queue, and interrupts it only if it's the one running: older servers ignore
    /// prompt_id on /interrupt and stop whatever runs, so a blind interrupt could hit someone else's job. When
    /// the queue request may still be landing on the server, it waits a moment first and checks once more
    /// afterwards. All of it stops after about 10s.
    pub(crate) async fn clean_up(&self, id: &str, queue_unsure: bool) {
        let work = async {
            let rounds = if queue_unsure { 2 } else { 1 };
            for _ in 0..rounds {
                if queue_unsure {
                    sleep(CLEANUP_SETTLE).await;
                }
                if self.inner.jobs_cancel.load(Ordering::SeqCst) != CANCEL_LEGACY {
                    match timeout(CLEANUP_TIMEOUT, self.cancel_job(id)).await {
                        Ok(Ok(ok)) => {
                            self.inner
                                .jobs_cancel
                                .store(CANCEL_JOBS_API, Ordering::SeqCst);
                            if ok {
                                self.stop_running(id, Again::CancelJob).await;
                            }
                            continue;
                        }
                        Ok(Err(e)) if e.is_jobs_unsupported() && is_job_id(id) => {
                            self.inner
                                .jobs_cancel
                                .store(CANCEL_LEGACY, Ordering::SeqCst);
                        }
                        // A timeout or a 5xx from a proxy: use the older calls for this round.
                        _ => {}
                    }
                }
                let _ = timeout(CLEANUP_TIMEOUT, self.delete_from_queue(&[id])).await;
                let running = matches!(timeout(CLEANUP_TIMEOUT, self.queue()).await, Ok(Ok(q)) if q.is_running(id));
                if running {
                    if self.targeted_interrupt().await {
                        self.interrupt_until_stopped(id).await;
                    } else {
                        let _ = timeout(CLEANUP_TIMEOUT, self.interrupt(Some(id))).await;
                    }
                }
            }
        };
        let _ = timeout(CLEANUP_BUDGET, work).await;
    }

    /// Interrupts the prompt and resends the interrupt while /queue still lists it as running, for up to about
    /// 5s. ComfyUI lists a prompt as running a moment before its executor picks it up, and an interrupt that
    /// lands in that gap is dropped. Only for servers that honor prompt_id.
    async fn interrupt_until_stopped(&self, id: &str) {
        let work = async {
            loop {
                let _ = self.interrupt(Some(id)).await;
                sleep(INTERRUPT_RETRY).await;
                match self.queue().await {
                    Ok(q) if q.is_running(id) => {}
                    _ => return,
                }
            }
        };
        let _ = timeout(CLEANUP_TIMEOUT, work).await;
    }

    /// Waits while /queue lists the prompt as running, calling `again` every half second, for up to about 5s.
    /// Errors end the wait quietly; the cancel itself already went out.
    pub(crate) async fn stop_running(&self, id: &str, again: Again) {
        let work = async {
            match self.queue().await {
                Ok(q) if q.is_running(id) => {}
                _ => return,
            }
            loop {
                sleep(INTERRUPT_RETRY).await;
                match self.queue().await {
                    Ok(q) if q.is_running(id) => {}
                    _ => return,
                }
                let _ = match again {
                    Again::CancelJob => self.cancel_job(id).await.map(drop),
                    Again::Interrupt => self.interrupt(Some(id)).await,
                };
            }
        };
        let _ = timeout(CLEANUP_TIMEOUT, work).await;
    }

    /// Whether the server honors prompt_id on /interrupt, from its version in /system_stats. An unknown or
    /// unreadable version counts as no. A successful answer is cached.
    pub(crate) async fn targeted_interrupt(&self) -> bool {
        match self.inner.targeted.load(Ordering::SeqCst) {
            1 => return true,
            2 => return false,
            _ => {}
        }
        let Ok(Ok(st)) = timeout(CLEANUP_TIMEOUT, self.system_stats()).await else {
            return false;
        };
        let yes = version_at_least(&st.comfyui_version, TARGETED_MIN_VERSION);
        self.inner
            .targeted
            .store(if yes { 1 } else { 2 }, Ordering::SeqCst);
        yes
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Again {
    CancelJob,
    Interrupt,
}

fn emit(on_event: &mut Option<OnEvent>, e: &Event, token: &CancellationToken) -> Result<()> {
    if token.is_cancelled() {
        return Err(Error::Cancelled);
    }
    match on_event {
        Some(f) => f(e).map_err(Error::Callback),
        None => Ok(()),
    }
}

async fn await_registered(s: &mut EventStream) -> (Vec<Event>, bool) {
    let mut early = Vec::new();
    let deadline = Instant::now() + CONNECT_TIMEOUT;
    loop {
        match tokio::time::timeout_at(deadline, s.next()).await {
            Ok(Ok(Some(e))) => {
                let status = matches!(e, Event::Status { .. });
                early.push(e);
                if status {
                    return (early, true);
                }
            }
            _ => return (early, false),
        }
    }
}

fn history_failure(id: &str, h: &HistoryEntry) -> Error {
    for m in h.messages() {
        match m.event.as_str() {
            "execution_error" => {
                return Error::ExecutionFailed(Box::new(ExecutionFailed::from_data(
                    id,
                    Some(&m.data),
                )));
            }
            "execution_interrupted" => {
                return Error::ExecutionInterrupted {
                    prompt_id: id.to_string(),
                    node_id: json::opt_string(m.data.get("node_id")),
                };
            }
            _ => {}
        }
    }
    Error::ExecutionFailed(Box::new(ExecutionFailed {
        prompt_id: id.to_string(),
        ..Default::default()
    }))
}

/// Retries transport errors and 5xx answers a few times, so one bad response doesn't end a long run.
async fn retrying<T, F, Fut>(mut call: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T>>,
{
    let mut wait = RETRY_WAIT;
    for _ in 0..TRANSIENT_RETRIES {
        match call().await {
            Err(e) if transient(&e) => {
                sleep(wait).await;
                wait *= 2;
            }
            r => return r,
        }
    }
    call().await
}

fn transient(e: &Error) -> bool {
    match e {
        Error::Http(h) => matches!(h.status, 500 | 502 | 503 | 504),
        Error::Transport(t) => t
            .downcast_ref::<reqwest::Error>()
            .is_some_and(|t| t.is_timeout() || t.is_connect() || t.is_request() || t.is_body()),
        _ => false,
    }
}

/// Compares a `major.minor.patch` version, with an optional leading v and trailing suffix.
pub(crate) fn version_at_least(v: &str, min: [u64; 3]) -> bool {
    let v = v.trim();
    let v = v.strip_prefix('v').unwrap_or(v);
    let parts: Vec<&str> = v.splitn(3, '.').collect();
    if parts.len() < 2 {
        return false;
    }
    let mut got = [0u64; 3];
    for (i, p) in parts.iter().enumerate() {
        let digits: String = p.chars().take_while(char::is_ascii_digit).collect();
        match digits.parse() {
            Ok(n) => got[i] = n,
            Err(_) => return false,
        }
    }
    got >= min
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versions() {
        let m = TARGETED_MIN_VERSION;
        assert!(version_at_least("0.3.57", m));
        assert!(version_at_least("v0.50.0", m));
        assert!(version_at_least("0.4", m));
        assert!(version_at_least("1.0.0-rc1", m));
        assert!(!version_at_least("0.3.56", m));
        assert!(!version_at_least("0.3", m));
        assert!(!version_at_least("", m));
        assert!(!version_at_least("abc", m));
        assert!(!version_at_least("0.x.1", m));
    }
}
