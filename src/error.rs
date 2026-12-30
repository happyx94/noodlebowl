use std::fmt;

use serde_json::{Map, Value};

use crate::json::{self, clip, node_cmp};

/// A boxed error, as returned by an `on_event` callback.
pub type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

/// Result with this crate's [`Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// How much of an error response body is kept on errors.
pub(crate) const MAX_ERROR_BODY: usize = 4000;

/// Everything that can go wrong. Errors never include the base URL, so a token in a proxy path doesn't end up in
/// logs.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The base URL given to [`Client::new`](crate::Client::new) can't be used. The message doesn't repeat the
    /// URL.
    #[error("invalid base URL: {0}")]
    InvalidBaseUrl(&'static str),
    /// A bad argument, caught before any request went out.
    #[error("{0}")]
    InvalidArgument(String),
    /// The server answered with an error status.
    #[error("{0}")]
    Http(HttpError),
    /// `/prompt` refused the workflow, usually because it failed validation.
    #[error("{0}")]
    PromptRejected(Box<PromptRejected>),
    /// A queued prompt failed while it ran.
    #[error("{0}")]
    ExecutionFailed(Box<ExecutionFailed>),
    /// A queued prompt was interrupted before it finished.
    #[error("prompt {prompt_id} was interrupted{}", at_node(.node_id))]
    ExecutionInterrupted {
        /// The prompt.
        prompt_id: String,
        /// The node that was running, when the server said.
        node_id: Option<String>,
    },
    /// The prompt is neither queued, running nor in history anymore. Someone removed it from the queue, or the
    /// server restarted and lost it.
    #[error("prompt {prompt_id} is no longer queued and has no history")]
    PromptLost {
        /// The prompt.
        prompt_id: String,
    },
    /// The server doesn't have the jobs API, or the part of it that was called. `/api/jobs` and
    /// `/api/jobs/{id}` need ComfyUI 0.6.0 or newer; the cancel calls need 0.26.0 or newer.
    #[error("server doesn't support this jobs API call ({})", .0.message)]
    JobsUnsupported(HttpError),
    /// The user data file or folder doesn't exist (HTTP 404). A 404 from a proxy that doesn't forward the user
    /// data paths can't be told apart from a missing file, so it ends up here too.
    #[error("user data file not found ({})", .0.message)]
    UserFileNotFound(HttpError),
    /// The target user data file already exists and
    /// [`UserFileOptions::overwrite`](crate::UserFileOptions::overwrite) wasn't set (HTTP 409).
    #[error("user data file already exists ({})", .0.message)]
    UserFileExists(HttpError),
    /// A response this crate couldn't make sense of.
    #[error("unexpected response: {0}")]
    UnexpectedResponse(String),
    /// The request didn't get an answer: connection refused, reset, TLS failure and so on. The URL is removed
    /// from the inner error, which is available through [`std::error::Error::source`]. See
    /// [`Error::is_timeout`] and [`Error::is_connect`].
    #[error("request failed")]
    Transport(#[source] BoxError),
    /// The websocket broke. The cause is available through [`std::error::Error::source`].
    #[error("websocket error")]
    WebSocket(#[source] BoxError),
    /// The server or a proxy refused the websocket upgrade.
    #[error("websocket upgrade refused (HTTP {status})")]
    WebSocketUnsupported {
        /// The status that came back instead of 101.
        status: u16,
    },
    /// A response body was larger than the limit set with
    /// [`ClientBuilder::max_response_size`](crate::ClientBuilder::max_response_size). Use
    /// [`Client::download`](crate::Client::download) to stream large files.
    #[error("response is larger than {limit} bytes")]
    ResponseTooLarge {
        /// The limit in bytes.
        limit: usize,
    },
    /// A step took too long.
    #[error("{0} timed out")]
    Timeout(&'static str),
    /// [`EventStream::next`](crate::EventStream::next) was called after the stream was closed.
    #[error("stream closed")]
    StreamClosed,
    /// [`Client::cancel_prompts`](crate::Client::cancel_prompts) failed on `prompt_id`. `cancelled` lists the
    /// ids it cancelled before that.
    #[error("cancel {prompt_id} failed")]
    CancelFailed {
        /// The id it failed on.
        prompt_id: String,
        /// Ids cancelled before the failure, in the order given.
        cancelled: Vec<String>,
        /// What went wrong.
        #[source]
        source: Box<Error>,
    },
    /// The run's cancellation token fired.
    #[error("cancelled")]
    Cancelled,
    /// The `on_event` callback returned this error.
    #[error("on_event stopped the run")]
    Callback(#[source] BoxError),
    /// Writing a download or reading a local file failed.
    #[error("I/O error")]
    Io(#[from] std::io::Error),
    /// The workflow JSON can't be used.
    #[error("{0}")]
    Workflow(WorkflowError),
}

fn at_node(node: &Option<String>) -> String {
    match node {
        Some(n) => format!(" at node {n}"),
        None => String::new(),
    }
}

impl From<reqwest::Error> for Error {
    fn from(e: reqwest::Error) -> Self {
        Error::Transport(Box::new(e.without_url()))
    }
}

impl From<tokio_tungstenite::tungstenite::Error> for Error {
    fn from(e: tokio_tungstenite::tungstenite::Error) -> Self {
        Error::WebSocket(Box::new(e))
    }
}

impl From<WorkflowError> for Error {
    fn from(e: WorkflowError) -> Self {
        Error::Workflow(e)
    }
}

impl Error {
    /// The HTTP status for [`Error::Http`], [`Error::PromptRejected`], [`Error::JobsUnsupported`],
    /// [`Error::UserFileNotFound`], [`Error::UserFileExists`] and [`Error::WebSocketUnsupported`].
    pub fn status(&self) -> Option<u16> {
        match self {
            Error::Http(h)
            | Error::JobsUnsupported(h)
            | Error::UserFileNotFound(h)
            | Error::UserFileExists(h) => Some(h.status),
            Error::PromptRejected(p) => Some(p.status),
            Error::WebSocketUnsupported { status } => Some(*status),
            _ => None,
        }
    }

    /// True for [`Error::Timeout`] and for requests that timed out at the transport level.
    pub fn is_timeout(&self) -> bool {
        match self {
            Error::Timeout(_) => true,
            Error::Transport(e) => e
                .downcast_ref::<reqwest::Error>()
                .is_some_and(|r| r.is_timeout()),
            _ => false,
        }
    }

    /// True when the request failed while connecting: refused, unreachable, DNS or TLS setup.
    pub fn is_connect(&self) -> bool {
        match self {
            Error::Transport(e) => e
                .downcast_ref::<reqwest::Error>()
                .is_some_and(|r| r.is_connect()),
            _ => false,
        }
    }

    /// True for [`Error::JobsUnsupported`].
    pub fn is_jobs_unsupported(&self) -> bool {
        matches!(self, Error::JobsUnsupported(_))
    }

    /// True for errors that say how the prompt ended: rejected, failed, interrupted or lost. A run that ends
    /// with one of these doesn't need cleaning up.
    pub fn is_prompt_outcome(&self) -> bool {
        matches!(
            self,
            Error::PromptRejected(_)
                | Error::ExecutionFailed(_)
                | Error::ExecutionInterrupted { .. }
                | Error::PromptLost { .. }
        )
    }
}

/// An error status from the server. `body` is the start of the response body.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct HttpError {
    /// The HTTP status.
    pub status: u16,
    /// `HTTP <status>`, plus the server's error message when it sent one.
    pub message: String,
    /// Up to 4000 bytes of the response body.
    pub body: String,
}

impl fmt::Display for HttpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl HttpError {
    pub(crate) fn from_body(status: u16, body: &[u8]) -> Self {
        let v: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
        let err = v.get("error");
        let msg = match err {
            Some(Value::Object(e)) => json::string(e.get("message")),
            other => json::string(other),
        };
        let mut message = format!("HTTP {status}");
        if !msg.is_empty() {
            message.push_str(": ");
            message.push_str(&msg);
        }
        HttpError {
            status,
            message,
            body: clip(body, MAX_ERROR_BODY),
        }
    }
}

pub(crate) fn http_error(status: u16, body: &[u8]) -> Error {
    Error::Http(HttpError::from_body(status, body))
}

pub(crate) fn prompt_error(status: u16, body: &[u8]) -> Error {
    let v: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
    let Some(raw) = v.get("error") else {
        return http_error(status, body);
    };
    let (message, error_type, details) = match raw {
        Value::Object(e) => (
            json::string(e.get("message")),
            json::string(e.get("type")),
            json::string(e.get("details")),
        ),
        Value::String(s) => (s.clone(), String::new(), String::new()),
        _ => return http_error(status, body),
    };
    let message = if message.is_empty() {
        format!("HTTP {status}")
    } else {
        message
    };
    Error::PromptRejected(Box::new(PromptRejected {
        status,
        error_type,
        message,
        details,
        node_errors: json::object(v.get("node_errors"))
            .cloned()
            .unwrap_or_default(),
        body: clip(body, MAX_ERROR_BODY),
    }))
}

/// `/prompt` refused the workflow (a missing model, a bad input value, an unknown node class).
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct PromptRejected {
    /// The HTTP status, usually 400.
    pub status: u16,
    /// For example `prompt_outputs_failed_validation` or `invalid_prompt`.
    pub error_type: String,
    /// The server's message.
    pub message: String,
    /// Extra detail, when the server sent some.
    pub details: String,
    /// Node id to its errors, as the server sent them.
    pub node_errors: Map<String, Value>,
    /// Up to 4000 bytes of the response body.
    pub body: String,
}

impl fmt::Display for PromptRejected {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "prompt rejected: {}", self.message)?;
        if !self.details.is_empty() {
            write!(f, ": {}", self.details)?;
        }
        if !self.node_errors.is_empty() {
            let mut ids: Vec<&str> = self.node_errors.keys().map(String::as_str).collect();
            ids.sort_by(|a, b| node_cmp(a, b));
            write!(f, " (nodes {})", ids.join(", "))?;
        }
        Ok(())
    }
}

/// A prompt failed at a node while it ran.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ExecutionFailed {
    /// The prompt.
    pub prompt_id: String,
    /// The node that failed.
    pub node_id: String,
    /// Its class.
    pub node_type: String,
    /// The Python exception type.
    pub exception_type: String,
    /// The Python exception message.
    pub exception_message: String,
    /// The Python traceback lines.
    pub traceback: Vec<String>,
}

impl ExecutionFailed {
    pub(crate) fn from_data(prompt_id: &str, d: Option<&Map<String, Value>>) -> Self {
        let get = |k: &str| d.and_then(|d| d.get(k));
        ExecutionFailed {
            prompt_id: prompt_id.to_string(),
            node_id: json::string(get("node_id")),
            node_type: json::string(get("node_type")),
            exception_type: json::string(get("exception_type")),
            exception_message: json::string(get("exception_message")),
            traceback: json::strings(get("traceback")),
        }
    }
}

impl fmt::Display for ExecutionFailed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "prompt {} failed", self.prompt_id)?;
        if !self.node_id.is_empty() {
            write!(f, " at node {}", self.node_id)?;
        }
        if !self.node_type.is_empty() {
            write!(f, " ({})", self.node_type)?;
        }
        let m = self.exception_message.trim();
        if !m.is_empty() {
            write!(f, ": {m}")?;
        }
        Ok(())
    }
}

/// Problems with a workflow's JSON.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum WorkflowError {
    /// Not valid JSON.
    #[error("workflow is not valid JSON: {0}")]
    InvalidJson(#[source] serde_json::Error),
    /// The top level isn't an object.
    #[error("workflow JSON must be an object")]
    NotAnObject,
    /// The editor's save format, not the API format.
    #[error(
        "this is an editor workflow, not the API format; in ComfyUI use Workflow > Export (API) and load that file"
    )]
    EditorFormat,
    /// A node without `class_type`.
    #[error("node {0} has no class_type; is this an API-format workflow?")]
    MissingClass(String),
    /// [`Workflow::set`](crate::Workflow::set) on a node that isn't there.
    #[error("no such node: {0}")]
    NoSuchNode(String),
    /// The value couldn't be turned into JSON.
    #[error("input value can't be encoded as JSON: {0}")]
    BadValue(#[source] serde_json::Error),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn http_error_message() {
        let e = HttpError::from_body(500, br#"{"error": {"message": "boom"}}"#);
        assert_eq!(e.message, "HTTP 500: boom");
        let e = HttpError::from_body(404, b"not json");
        assert_eq!(e.message, "HTTP 404");
        assert_eq!(e.body, "not json");
        let e = HttpError::from_body(400, br#"{"error": "Job not found"}"#);
        assert_eq!(e.message, "HTTP 400: Job not found");
    }

    #[test]
    fn prompt_rejected_lists_nodes() {
        let body = br#"{"error": {"type": "prompt_outputs_failed_validation", "message": "Prompt outputs failed validation", "details": ""}, "node_errors": {"10": {}, "2": {}}}"#;
        let Error::PromptRejected(p) = prompt_error(400, body) else {
            panic!("want PromptRejected")
        };
        assert_eq!(p.error_type, "prompt_outputs_failed_validation");
        assert_eq!(
            p.to_string(),
            "prompt rejected: Prompt outputs failed validation (nodes 2, 10)"
        );
        assert!(matches!(prompt_error(502, b"bad gateway"), Error::Http(_)));
        assert!(matches!(
            prompt_error(400, br#"{"error": "no prompt"}"#),
            Error::PromptRejected(_)
        ));
    }

    #[test]
    fn display() {
        let e = Error::ExecutionInterrupted {
            prompt_id: "p".into(),
            node_id: Some("3".into()),
        };
        assert_eq!(e.to_string(), "prompt p was interrupted at node 3");
        let f = ExecutionFailed {
            prompt_id: "p".into(),
            node_id: "4".into(),
            node_type: "KSampler".into(),
            exception_message: " out of memory \n".into(),
            ..Default::default()
        };
        assert_eq!(
            f.to_string(),
            "prompt p failed at node 4 (KSampler): out of memory"
        );
    }
}
