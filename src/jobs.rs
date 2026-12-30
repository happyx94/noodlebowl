use std::time::{Duration, SystemTime, UNIX_EPOCH};

use reqwest::Method;
use serde_json::{Map, Value, json};

use crate::client::{Client, strings};
use crate::error::{Error, ExecutionFailed, HttpError, Result};
use crate::json::{self, is_job_id};
use crate::models::{OutputFile, files_in};

/// A job's state in the jobs API.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum JobStatus {
    /// Waiting in the queue.
    Pending,
    /// Running.
    InProgress,
    /// Finished without errors.
    Completed,
    /// Failed.
    Failed,
    /// Interrupted. Servers older than 0.9.0 report those as failed and reject this value in a filter.
    Cancelled,
    /// A status this crate doesn't know.
    Other(String),
}

impl JobStatus {
    /// The status as the server spells it.
    pub fn as_str(&self) -> &str {
        match self {
            JobStatus::Pending => "pending",
            JobStatus::InProgress => "in_progress",
            JobStatus::Completed => "completed",
            JobStatus::Failed => "failed",
            JobStatus::Cancelled => "cancelled",
            JobStatus::Other(s) => s,
        }
    }

    fn from_str(s: &str) -> Self {
        match s {
            "pending" => JobStatus::Pending,
            "in_progress" => JobStatus::InProgress,
            "completed" => JobStatus::Completed,
            "failed" => JobStatus::Failed,
            "cancelled" => JobStatus::Cancelled,
            other => JobStatus::Other(other.to_string()),
        }
    }
}

/// A sort field for [`JobsQuery`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum JobSort {
    /// By creation time (the default).
    #[default]
    Created,
    /// By execution time. Jobs still queued or running sort as 0.
    Duration,
}

/// Filters and paging for [`Client::jobs`]. The default lists every job, newest first.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct JobsQuery {
    /// Keep only jobs in these states.
    pub status: Vec<JobStatus>,
    /// Keep only jobs queued with this `extra_data.extra_pnginfo.workflow.id`, which is what the ComfyUI
    /// frontend sends.
    pub workflow_id: Option<String>,
    /// Sort field.
    pub sort_by: JobSort,
    /// Oldest or shortest first. The default is newest or longest first.
    pub ascending: bool,
    /// Page size; 0 means no limit.
    pub limit: usize,
    /// Jobs to skip.
    pub offset: usize,
}

impl JobsQuery {
    /// Every job, newest first.
    pub fn new() -> Self {
        Self::default()
    }
    /// Adds a status to [`JobsQuery::status`].
    pub fn status(mut self, s: JobStatus) -> Self {
        self.status.push(s);
        self
    }
    /// Sets [`JobsQuery::workflow_id`].
    pub fn workflow_id(mut self, id: impl Into<String>) -> Self {
        self.workflow_id = Some(id.into());
        self
    }
    /// Sets [`JobsQuery::sort_by`].
    pub fn sort_by(mut self, s: JobSort) -> Self {
        self.sort_by = s;
        self
    }
    /// Sets [`JobsQuery::ascending`].
    pub fn ascending(mut self, a: bool) -> Self {
        self.ascending = a;
        self
    }
    /// Sets [`JobsQuery::limit`].
    pub fn limit(mut self, n: usize) -> Self {
        self.limit = n;
        self
    }
    /// Sets [`JobsQuery::offset`].
    pub fn offset(mut self, n: usize) -> Self {
        self.offset = n;
        self
    }
}

/// One page of [`Client::jobs`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct JobPage {
    /// The jobs.
    pub jobs: Vec<Job>,
    /// Echo of the request's offset.
    pub offset: i64,
    /// Echo of the request's limit; 0 when there was none.
    pub limit: i64,
    /// Every job that matched, across pages.
    pub total: i64,
    /// More pages follow.
    pub has_more: bool,
}

/// One job from the jobs API: a queued, running or finished prompt. The id is the prompt id. `raw` has
/// everything the server sent.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Job {
    /// The job (prompt) id.
    pub id: String,
    /// The state.
    pub status: JobStatus,
    /// The queue number. Prompts queued at the front get negative numbers.
    pub priority: i64,
    /// When it was queued.
    pub created: Option<SystemTime>,
    /// When it started; only set once the job has finished.
    pub started: Option<SystemTime>,
    /// When it ended; only set once the job has finished.
    pub ended: Option<SystemTime>,
    /// The `execution_error` message data of a failed job. See [`Job::failure`].
    pub execution_error: Option<Value>,
    /// Number of outputs.
    pub outputs_count: i64,
    /// Number of outputs the frontend can preview. Needs ComfyUI 0.32.0 or newer.
    pub previewable_outputs_count: i64,
    /// The output the ComfyUI frontend would show for the job, with nodeId and mediaType added.
    pub preview_output: Option<Value>,
    /// The frontend's workflow id, when it was sent.
    pub workflow_id: String,
    /// Output per node id. Only [`Client::job`] fills this, for finished jobs.
    pub outputs: Option<Value>,
    /// The history status object. Only from [`Client::job`].
    pub execution_status: Option<Value>,
    /// The history meta object (ComfyUI 0.44.0 or newer). Only from [`Client::job`].
    pub execution_meta: Option<Value>,
    /// The prompt and its extra_data. Only from [`Client::job`].
    pub workflow: Option<Value>,
    /// The job as sent.
    pub raw: Map<String, Value>,
}

impl Job {
    fn from_object(o: &Map<String, Value>) -> Self {
        Job {
            id: json::string(o.get("id")),
            status: JobStatus::from_str(&json::string(o.get("status"))),
            priority: json::int(o.get("priority")),
            created: ms_time(o.get("create_time")),
            started: ms_time(o.get("execution_start_time")),
            ended: ms_time(o.get("execution_end_time")),
            execution_error: json::non_null(o.get("execution_error")),
            outputs_count: json::int(o.get("outputs_count")),
            previewable_outputs_count: json::int(o.get("previewable_outputs_count")),
            preview_output: json::non_null(o.get("preview_output")),
            workflow_id: json::string(o.get("workflow_id")),
            outputs: json::non_null(o.get("outputs")),
            execution_status: json::non_null(o.get("execution_status")),
            execution_meta: json::non_null(o.get("execution_meta")),
            workflow: json::non_null(o.get("workflow")),
            raw: o.clone(),
        }
    }

    /// Decodes `execution_error`, or `None` if the job didn't fail.
    pub fn failure(&self) -> Option<ExecutionFailed> {
        let d = self.execution_error.as_ref()?.as_object()?;
        Some(ExecutionFailed::from_data(&self.id, Some(d)))
    }

    /// The files in `outputs`, the way [`HistoryEntry::files`](crate::HistoryEntry::files) lists them. Empty for
    /// jobs from [`Client::jobs`].
    pub fn files(&self) -> Vec<OutputFile> {
        files_in(self.outputs.as_ref())
    }
}

pub(crate) fn ms_time(v: Option<&Value>) -> Option<SystemTime> {
    let ms = v?.as_f64()?;
    if ms <= 0.0 {
        return None;
    }
    UNIX_EPOCH.checked_add(Duration::from_millis(ms as u64))
}

impl Client {
    /// Lists jobs from the queue and history in one list (`GET /api/jobs`, ComfyUI 0.6.0+). Bad filter values
    /// come back as [`Error::Http`] with status 400.
    pub async fn jobs(&self, q: &JobsQuery) -> Result<JobPage> {
        let mut query = Vec::new();
        let st: Vec<&str> = q
            .status
            .iter()
            .map(JobStatus::as_str)
            .filter(|s| !s.is_empty())
            .collect();
        if !st.is_empty() {
            query.push(("status", st.join(",")));
        }
        if let Some(w) = q.workflow_id.as_ref().filter(|s| !s.is_empty()) {
            query.push(("workflow_id", w.clone()));
        }
        if q.sort_by == JobSort::Duration {
            query.push(("sort_by", "execution_duration".to_string()));
        }
        if q.ascending {
            query.push(("sort_order", "asc".to_string()));
        }
        if q.limit > 0 {
            query.push(("limit", q.limit.to_string()));
        }
        if q.offset > 0 {
            query.push(("offset", q.offset.to_string()));
        }
        let v = self
            .call_exact(Method::GET, &["api", "jobs"], &query, None, jobs_error)
            .await?;
        let Some(Value::Array(list)) = v.get("jobs") else {
            return Err(Error::UnexpectedResponse(
                "/api/jobs response has no jobs list".into(),
            ));
        };
        let p = v.get("pagination");
        let get = |k: &str| p.and_then(|p| p.get(k));
        Ok(JobPage {
            jobs: list
                .iter()
                .filter_map(Value::as_object)
                .map(Job::from_object)
                .collect(),
            offset: json::int(get("offset")),
            limit: json::int(get("limit")),
            total: json::int(get("total")),
            has_more: json::boolean(get("has_more")),
        })
    }

    /// One job (`GET /api/jobs/{id}`, ComfyUI 0.6.0+), or `None` if the server doesn't know the id. Finished
    /// jobs come with outputs, execution status, meta and the workflow.
    pub async fn job(&self, id: &str) -> Result<Option<Job>> {
        if id.is_empty() {
            return Err(Error::InvalidArgument("empty job id".into()));
        }
        let v = match self
            .call_exact(Method::GET, &["api", "jobs", id], &[], None, job_error)
            .await
        {
            Err(Error::Http(h)) if h.status == 404 => return Ok(None),
            r => r?,
        };
        match v.as_object() {
            Some(o) => Ok(Some(Job::from_object(o))),
            None => Err(Error::UnexpectedResponse(format!(
                "/api/jobs/{id} response is not an object"
            ))),
        }
    }

    /// Cancels a job whatever its state (`POST /api/jobs/{id}/cancel`, ComfyUI 0.26.0+): a running job is
    /// interrupted and a pending one leaves the queue. Reports whether there was anything to cancel; a
    /// finished or unknown id gives `false`, not an error.
    pub async fn cancel_job(&self, id: &str) -> Result<bool> {
        if id.is_empty() {
            return Err(Error::InvalidArgument("empty job id".into()));
        }
        self.cancel_jobs_at(&["api", "jobs", id, "cancel"], json!({}))
            .await
    }

    /// Cancels several jobs in one call (`POST /api/jobs/cancel`, ComfyUI 0.26.0+). Reports whether any of
    /// them was running or pending. The server only takes canonical lowercase UUIDs and refuses the whole
    /// batch otherwise, so ids are checked here first and nothing is sent if one is malformed. With no ids it
    /// returns `false` without a request.
    pub async fn cancel_jobs(
        &self,
        ids: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> Result<bool> {
        let ids = strings(ids);
        if ids.is_empty() {
            return Ok(false);
        }
        let bad: Vec<String> = ids
            .iter()
            .filter(|i| !is_job_id(i))
            .map(|i| format!("{i:?}"))
            .collect();
        if !bad.is_empty() {
            return Err(Error::InvalidArgument(format!(
                "job ids must be lowercase UUIDs: {}",
                bad.join(", ")
            )));
        }
        self.cancel_jobs_at(&["api", "jobs", "cancel"], json!({"job_ids": ids}))
            .await
    }

    async fn cancel_jobs_at(&self, path: &[&str], body: Value) -> Result<bool> {
        let v = self
            .call_exact(Method::POST, path, &[], Some(body), jobs_error)
            .await?;
        match v.get("cancelled") {
            Some(c) => Ok(json::boolean(Some(c))),
            None => Err(Error::UnexpectedResponse(format!(
                "/{} response has no cancelled field",
                path.join("/")
            ))),
        }
    }
}

/// Marks answers from servers without the route: 405 when the path matches another route, or 404 from the
/// static file handler. The jobs API itself never sends either for these calls.
fn jobs_error(status: u16, body: &[u8]) -> Error {
    let h = HttpError::from_body(status, body);
    if status == 404 || status == 405 {
        Error::JobsUnsupported(h)
    } else {
        Error::Http(h)
    }
}

/// jobs_error for `GET /api/jobs/{id}`, where the jobs API answers an unknown id with a 404 and
/// `{"error": "Job not found"}`. Only that 404 stays a plain HTTP error, so a proxy's JSON 404 still reads as
/// unsupported.
fn job_error(status: u16, body: &[u8]) -> Error {
    let msg = serde_json::from_slice::<Value>(body)
        .ok()
        .map(|v| json::string(v.get("error")))
        .unwrap_or_default();
    if status == 404 && msg == "Job not found" {
        Error::Http(HttpError::from_body(status, body))
    } else {
        jobs_error(status, body)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn job_parse() {
        let j = Job::from_object(
            json!({
                "id": "p", "status": "failed", "priority": -3, "create_time": 1700000000123u64,
                "execution_start_time": null, "outputs_count": 1, "workflow_id": "w",
                "execution_error": {"node_id": "4", "exception_message": "boom"},
                "outputs": {"9": {"images": [{"filename": "a.png", "subfolder": "", "type": "output"}]}}
            })
            .as_object()
            .unwrap(),
        );
        assert_eq!(j.status, JobStatus::Failed);
        assert_eq!(j.priority, -3);
        assert_eq!(
            j.created
                .unwrap()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis(),
            1700000000123
        );
        assert!(j.started.is_none());
        assert_eq!(j.failure().unwrap().node_id, "4");
        assert_eq!(j.files()[0].node_id, "9");
        assert_eq!(JobStatus::from_str("weird").as_str(), "weird");
    }

    #[test]
    fn error_kinds() {
        assert!(jobs_error(405, b"").is_jobs_unsupported());
        assert!(jobs_error(404, b"").is_jobs_unsupported());
        assert!(!jobs_error(400, b"").is_jobs_unsupported());
        assert!(!job_error(404, br#"{"error": "Job not found"}"#).is_jobs_unsupported());
        assert!(job_error(404, br#"{"error": "nope"}"#).is_jobs_unsupported());
    }
}
