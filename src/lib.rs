//! An unofficial async Rust client for the [ComfyUI](https://github.com/Comfy-Org/ComfyUI) HTTP and
//! websocket API.
//!
//! Queue a workflow exported with "Export (API)", wait for it, and fetch the images:
//!
//! ```no_run
//! use noodlebowl::{Client, RunOptions, Workflow};
//!
//! # async fn demo() -> noodlebowl::Result<()> {
//! let client = Client::new("http://gpu.example.com:8188")?;
//! let mut wf: Workflow = std::fs::read_to_string("workflow_api.json")?.parse()?;
//! wf.set("6", "text", "a bowl of noodles, studio light")?;
//!
//! let entry = client.run(&wf, RunOptions::new()).await?;
//! for out in entry.files() {
//!     let png = client.view(&out.file).await?;
//!     // The name comes from the server, so keep only the last part.
//!     if let Some(name) = std::path::Path::new(&out.file.filename).file_name() {
//!         std::fs::write(name, &png)?;
//!     }
//! }
//! # Ok(())
//! # }
//! ```
//!
//! [`Client::run`] follows progress over a websocket and falls back to polling `/history` when the socket isn't
//! available. Use [`Client::queue_prompt`] and [`Client::events`] for lower-level control.
//!
//! Errors never include the base URL, so a token in it can't leak into logs. URLs with userinfo are refused;
//! send credentials with [`ClientBuilder::header`] instead. Redirects are only followed to the same origin.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod cancel;
mod client;
mod error;
mod events;
mod jobs;
mod json;
mod models;
mod run;
mod userdata;
mod workflow;
mod ws;

pub use client::{Client, ClientBuilder, QueueOptions, UploadOptions};
pub use error::{
    BoxError, Error, ExecutionFailed, HttpError, PromptRejected, Result, WorkflowError,
};
pub use events::Event;
pub use jobs::{Job, JobPage, JobSort, JobStatus, JobsQuery};
pub use models::{
    Device, FOLDER_INPUT, FOLDER_OUTPUT, FOLDER_TEMP, FileRef, HistoryEntry, OutputFile, QueueItem,
    QueueState, QueuedPrompt, StatusMessage, SystemStats,
};
pub use run::RunOptions;
pub use tokio_util::sync::CancellationToken;
pub use userdata::{UserFile, UserFileOptions, UserFilesOptions};
pub use workflow::Workflow;
pub use ws::EventStream;

#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
