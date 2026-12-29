use std::collections::HashSet;
use std::sync::atomic::Ordering;

use crate::client::{CANCEL_JOBS_API, CANCEL_LEGACY, Client, strings};
use crate::error::{Error, Result};
use crate::json::is_job_id;
use crate::models::{QueueItem, QueueState};
use crate::run::Again;

impl Client {
    /// Stops a prompt whether it's waiting in the queue or running, on any server version. Reports whether
    /// there was anything to cancel right then: a finished or unknown id gives `false`, not an error.
    ///
    /// On ComfyUI 0.26.0 and newer it uses the jobs API's cancel call, which checks and acts on the server in
    /// one step, so it can't stop another prompt that started in the meantime. On older servers it takes the
    /// prompt off the queue and, if `/api/queue` lists it as running, interrupts it by id. Servers older than
    /// 0.3.57 ignore the id on `/api/interrupt` and stop whatever runs, so there is a small window where a
    /// prompt that just started could be hit. A 404 or 405 from the jobs cancel call for a UUID prompt id
    /// switches this client to the older calls for good.
    ///
    /// On servers that check the id, a running prompt is waited on: the call returns once the server no longer
    /// lists it as running, resending the cancel meanwhile, for up to about 5s. A node that never checks for
    /// interrupts can make it take the full 5s. Older servers get a single interrupt and no wait.
    ///
    /// An error doesn't mean nothing was cancelled: a later step may have failed after an earlier one went
    /// through.
    pub async fn cancel_prompt(&self, prompt_id: &str) -> Result<bool> {
        if prompt_id.is_empty() {
            return Err(Error::InvalidArgument("empty prompt id".into()));
        }
        let mode = &self.inner.jobs_cancel;
        if mode.load(Ordering::SeqCst) != CANCEL_LEGACY {
            match self.cancel_job(prompt_id).await {
                Ok(ok) => {
                    mode.store(CANCEL_JOBS_API, Ordering::SeqCst);
                    if ok {
                        self.stop_running(prompt_id, Again::CancelJob).await;
                    }
                    return Ok(ok);
                }
                Err(e) if e.is_jobs_unsupported() => {
                    // Only a UUID is sure to fit the route; any other id can miss it on a server that has the
                    // call.
                    if is_job_id(prompt_id) {
                        mode.store(CANCEL_LEGACY, Ordering::SeqCst);
                    }
                }
                Err(e) => return Err(e),
            }
        }
        self.cancel_old(prompt_id).await
    }

    /// cancel_prompt for servers without the jobs cancel call.
    async fn cancel_old(&self, id: &str) -> Result<bool> {
        let mut q = self.queue().await?;
        let pending = q.is_pending(id);
        let mut running = q.is_running(id);
        if pending {
            self.delete_from_queue(&[id]).await?;
            // It may have started between the snapshot and the delete.
            q = self.queue().await?;
            running = q.is_running(id);
        }
        if !running {
            return Ok(pending);
        }
        self.interrupt(Some(id)).await?;
        // Resending only makes sense where the server checks the id; elsewhere a resend could hit the next
        // prompt.
        if self.targeted_interrupt().await {
            self.stop_running(id, Again::Interrupt).await;
        }
        Ok(true)
    }

    /// Cancels several prompts, pending or running, on any server version, and returns the ids that had
    /// something to cancel, in the order given. Finished and unknown ids are left out, not errors. Repeated ids
    /// count once.
    ///
    /// Each id goes through [`Client::cancel_prompt`]. ComfyUI's batch call ([`Client::cancel_jobs`]) only
    /// says whether any of the ids was cancelled, which is why this doesn't use it.
    ///
    /// The order comes from one `/api/queue` snapshot: pending prompts first, in the order they would run,
    /// then ids the snapshot didn't list, then a running one last, so stopping one doesn't hand the worker to
    /// another prompt from the list.
    ///
    /// An empty id is an error before any request. If the queue snapshot fails, that error comes back as is.
    /// Otherwise it stops at the first failed cancel with [`Error::CancelFailed`], which names the id it failed
    /// on and lists the ids cancelled before it. As with `cancel_prompt`, the error doesn't prove that id
    /// wasn't cancelled.
    pub async fn cancel_prompts(
        &self,
        prompt_ids: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> Result<Vec<String>> {
        let given = strings(prompt_ids);
        let mut seen = HashSet::new();
        let mut uniq = Vec::new();
        for id in &given {
            if id.is_empty() {
                return Err(Error::InvalidArgument("empty prompt id".into()));
            }
            if seen.insert(id.as_str()) {
                uniq.push(id.as_str());
            }
        }
        if uniq.is_empty() {
            return Ok(Vec::new());
        }
        let q = self.queue().await?;
        let mut cancelled = HashSet::new();
        for id in cancel_order(&q, &uniq) {
            match self.cancel_prompt(id).await {
                Ok(true) => {
                    cancelled.insert(id);
                }
                Ok(false) => {}
                Err(e) => {
                    return Err(Error::CancelFailed {
                        prompt_id: id.to_string(),
                        cancelled: in_order(&uniq, &cancelled),
                        source: Box::new(e),
                    });
                }
            }
        }
        Ok(in_order(&uniq, &cancelled))
    }
}

fn in_order(ids: &[&str], keep: &HashSet<&str>) -> Vec<String> {
    ids.iter()
        .filter(|i| keep.contains(*i))
        .map(|s| s.to_string())
        .collect()
}

/// Sorts ids for cancel_prompts: pending in queue order, then ids the snapshot doesn't list, then running ones.
pub(crate) fn cancel_order<'a>(q: &QueueState, ids: &[&'a str]) -> Vec<&'a str> {
    let want: HashSet<&str> = ids.iter().copied().collect();
    let mut placed: HashSet<&str> = HashSet::new();
    let mut out = Vec::with_capacity(ids.len());
    // ComfyUI sends the pending list in heap order, not run order; the lowest number runs first.
    let mut pending: Vec<&QueueItem> = q.pending.iter().collect();
    pending.sort_by_key(|i| i.number);
    for it in pending {
        let found = ids.iter().find(|i| **i == it.prompt_id);
        if let Some(id) = found.filter(|i| want.contains(**i) && placed.insert(**i)) {
            out.push(*id);
        }
    }
    let mut running = Vec::new();
    for id in ids {
        if placed.contains(*id) {
            continue;
        }
        if q.is_running(id) {
            running.push(*id);
        } else {
            out.push(*id);
        }
    }
    out.extend(running);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn order() {
        let q = QueueState::from_value(&json!({
            "queue_running": [[1, "run"]],
            "queue_pending": [[5, "c"], [3, "a"], [4, "b"], [6, "other"]]
        }))
        .unwrap();
        assert_eq!(
            cancel_order(&q, &["run", "unknown", "c", "a", "b"]),
            ["a", "b", "c", "unknown", "run"]
        );
    }
}
