use std::fmt;

use serde_json::{Map, Value};

use crate::json::{self, Object, node_cmp};

/// The server's input folder, for [`FileRef::folder`].
pub const FOLDER_INPUT: &str = "input";
/// The server's output folder.
pub const FOLDER_OUTPUT: &str = "output";
/// The server's temp folder, where preview nodes write.
pub const FOLDER_TEMP: &str = "temp";

/// A file on the server, as ComfyUI names it in history outputs and upload responses.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct FileRef {
    /// File name.
    pub filename: String,
    /// Subfolder inside the folder, often empty.
    pub subfolder: String,
    /// The server folder (ComfyUI calls it `type`): [`FOLDER_INPUT`], [`FOLDER_OUTPUT`] or [`FOLDER_TEMP`].
    pub folder: String,
}

impl FileRef {
    /// A file in the given folder with no subfolder.
    pub fn new(filename: impl Into<String>, folder: impl Into<String>) -> Self {
        FileRef {
            filename: filename.into(),
            subfolder: String::new(),
            folder: folder.into(),
        }
    }

    /// The value a LoadImage-style node expects for this file: `subfolder/filename`, or just the file name when
    /// there is no subfolder.
    pub fn input_path(&self) -> String {
        if self.subfolder.is_empty() {
            self.filename.clone()
        } else {
            format!("{}/{}", self.subfolder, self.filename)
        }
    }
}

impl fmt::Display for FileRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.folder, self.input_path())
    }
}

/// One file listed under a node's output in a history entry.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct OutputFile {
    /// The node that produced it.
    pub node_id: String,
    /// The output key it was listed under, for example `images`, `gifs`, `video` or `audio`.
    pub kind: String,
    /// The file.
    pub file: FileRef,
}

/// The server's answer to a queued prompt.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct QueuedPrompt {
    /// The prompt id.
    pub prompt_id: String,
    /// The queue number. Prompts queued at the front get negative numbers.
    pub number: i64,
    /// Validation errors for output nodes that were skipped. Usually empty.
    pub node_errors: Map<String, Value>,
}

/// One status message recorded in a history entry, for example `execution_start`.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct StatusMessage {
    /// The message type.
    pub event: String,
    /// Its data.
    pub data: Map<String, Value>,
}

/// One finished (or failed) prompt from `/history`. `raw` has everything the server sent.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct HistoryEntry {
    /// The prompt id.
    pub prompt_id: String,
    /// The entry as the server sent it.
    pub raw: Map<String, Value>,
}

impl HistoryEntry {
    fn status(&self) -> Option<&Object> {
        json::object(self.raw.get("status"))
    }

    /// `success` or `error`, or empty on servers that don't report it.
    pub fn status_text(&self) -> String {
        json::string(self.status().and_then(|s| s.get("status_str")))
    }

    /// True once the server marked the prompt complete.
    pub fn completed(&self) -> bool {
        json::boolean(self.status().and_then(|s| s.get("completed")))
    }

    /// True when the prompt completed without an execution error.
    pub fn succeeded(&self) -> bool {
        self.completed() && self.status_text() != "error"
    }

    /// The output per node id, as the server sent it.
    pub fn outputs(&self) -> Vec<(String, Map<String, Value>)> {
        let mut out: Vec<(String, Map<String, Value>)> = json::object(self.raw.get("outputs"))
            .map(|o| {
                o.iter()
                    .filter_map(|(k, v)| v.as_object().map(|m| (k.clone(), m.clone())))
                    .collect()
            })
            .unwrap_or_default();
        out.sort_by(|a, b| node_cmp(&a.0, &b.0));
        out
    }

    /// The status messages the server recorded.
    pub fn messages(&self) -> Vec<StatusMessage> {
        let Some(Value::Array(list)) = self.status().and_then(|s| s.get("messages")) else {
            return Vec::new();
        };
        list.iter()
            .filter_map(|m| {
                let a = m.as_array()?;
                let event = match a.first()? {
                    Value::String(s) => s.clone(),
                    _ => return None,
                };
                let data = a
                    .get(1)
                    .and_then(Value::as_object)
                    .cloned()
                    .unwrap_or_default();
                Some(StatusMessage { event, data })
            })
            .collect()
    }

    /// Every file in the outputs, sorted by node id and then output kind. UI-only entries without a file name
    /// are skipped.
    pub fn files(&self) -> Vec<OutputFile> {
        files_in(self.raw.get("outputs"))
    }

    /// Files of one kind, for example `images`.
    pub fn files_of_kind(&self, kind: &str) -> Vec<OutputFile> {
        self.files()
            .into_iter()
            .filter(|f| f.kind == kind)
            .collect()
    }
}

pub(crate) fn files_in(outputs: Option<&Value>) -> Vec<OutputFile> {
    let Some(outs) = json::object(outputs) else {
        return Vec::new();
    };
    let mut ids: Vec<&String> = outs.keys().collect();
    ids.sort_by(|a, b| node_cmp(a, b));
    let mut files = Vec::new();
    for id in ids {
        let Some(node) = outs[id].as_object() else {
            continue;
        };
        let mut kinds: Vec<&String> = node.keys().collect();
        kinds.sort();
        for k in kinds {
            for f in json::file_refs(node.get(k)) {
                files.push(OutputFile {
                    node_id: id.clone(),
                    kind: k.clone(),
                    file: f,
                });
            }
        }
    }
    files
}

/// One item in the server queue.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct QueueItem {
    /// The queue number; the lowest pending number runs next.
    pub number: i64,
    /// The prompt id.
    pub prompt_id: String,
    /// The queue tuple as the server sent it: number, prompt id, prompt, extra data, outputs.
    pub raw: Vec<Value>,
}

/// The running and pending items.
#[derive(Debug, Clone, Default, PartialEq)]
#[non_exhaustive]
pub struct QueueState {
    /// Running prompts (one, on a stock server).
    pub running: Vec<QueueItem>,
    /// Waiting prompts, in the order the server sent them (not run order).
    pub pending: Vec<QueueItem>,
}

impl QueueState {
    pub(crate) fn from_value(v: &Value) -> Option<Self> {
        let o = v.as_object()?;
        Some(QueueState {
            running: queue_items(o.get("queue_running")),
            pending: queue_items(o.get("queue_pending")),
        })
    }

    /// True if the prompt is running.
    pub fn is_running(&self, prompt_id: &str) -> bool {
        self.running.iter().any(|i| i.prompt_id == prompt_id)
    }

    /// True if the prompt is waiting.
    pub fn is_pending(&self, prompt_id: &str) -> bool {
        self.pending.iter().any(|i| i.prompt_id == prompt_id)
    }

    /// True if the prompt is running or waiting.
    pub fn contains(&self, prompt_id: &str) -> bool {
        self.is_running(prompt_id) || self.is_pending(prompt_id)
    }
}

fn queue_items(v: Option<&Value>) -> Vec<QueueItem> {
    let Some(Value::Array(list)) = v else {
        return Vec::new();
    };
    list.iter()
        .filter_map(|item| {
            let a = item.as_array()?;
            if a.len() < 2 {
                return None;
            }
            let prompt_id = json::str_ok(a.get(1))?;
            Some(QueueItem {
                number: json::int(a.first()),
                prompt_id,
                raw: a.clone(),
            })
        })
        .collect()
}

/// One compute device from `/system_stats`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Device {
    /// Device name.
    pub name: String,
    /// Device type, for example `cuda` or `cpu`.
    pub device_type: String,
    /// Total VRAM in bytes.
    pub vram_total: i64,
    /// Free VRAM in bytes.
    pub vram_free: i64,
}

/// The server's `/system_stats` answer. `raw` has everything the server sent.
#[derive(Debug, Clone, Default, PartialEq)]
#[non_exhaustive]
pub struct SystemStats {
    /// ComfyUI version, for example `0.50.0`.
    pub comfyui_version: String,
    /// Python version.
    pub python_version: String,
    /// Operating system.
    pub os: String,
    /// Compute devices.
    pub devices: Vec<Device>,
    /// The answer as sent.
    pub raw: Map<String, Value>,
}

impl SystemStats {
    pub(crate) fn from_object(m: &Object) -> Self {
        let sys = json::object(m.get("system"));
        let get = |k: &str| sys.and_then(|s| s.get(k));
        let devices = match m.get("devices") {
            Some(Value::Array(a)) => a
                .iter()
                .filter_map(Value::as_object)
                .map(|o| Device {
                    name: json::string(o.get("name")),
                    device_type: json::string(o.get("type")),
                    vram_total: json::int(o.get("vram_total")),
                    vram_free: json::int(o.get("vram_free")),
                })
                .collect(),
            _ => Vec::new(),
        };
        SystemStats {
            comfyui_version: json::string(get("comfyui_version")),
            python_version: json::string(get("python_version")),
            os: json::string(get("os")),
            devices,
            raw: m.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn entry(v: Value) -> HistoryEntry {
        HistoryEntry {
            prompt_id: "p".into(),
            raw: v.as_object().unwrap().clone(),
        }
    }

    #[test]
    fn history_files_sorted() {
        let h = entry(json!({
            "outputs": {
                "10": {"images": [{"filename": "b.png", "subfolder": "", "type": "output"}]},
                "9": {"images": [{"filename": "a.png", "subfolder": "x", "type": "output"}],
                      "gifs": [{"filename": "a.gif", "subfolder": "", "type": "output"}],
                      "text": ["not a file"]}
            },
            "status": {"status_str": "success", "completed": true,
                       "messages": [["execution_start", {"prompt_id": "p"}], ["bad"], 3]}
        }));
        let files = h.files();
        let names: Vec<_> = files.iter().map(|f| f.file.filename.as_str()).collect();
        assert_eq!(names, ["a.gif", "a.png", "b.png"]);
        assert_eq!(files[1].file.input_path(), "x/a.png");
        assert_eq!(h.files_of_kind("images").len(), 2);
        assert!(h.succeeded());
        assert_eq!(h.messages().len(), 2);
        assert_eq!(h.messages()[0].event, "execution_start");
        assert_eq!(h.outputs()[0].0, "9");
    }

    #[test]
    fn queue_numbers() {
        let q = QueueState::from_value(&json!({
            "queue_running": [[3, "a", {}, {}, []]],
            "queue_pending": [[5.0, "b"], [-2, 7], ["x"]]
        }))
        .unwrap();
        assert!(q.is_running("a"));
        assert_eq!(q.pending[0].number, 5);
        assert_eq!(q.pending[1].prompt_id, "7");
        assert_eq!(q.pending.len(), 2);
        assert!(q.contains("b") && !q.contains("c"));
    }

    #[test]
    fn stats() {
        let s = SystemStats::from_object(
            json!({"system": {"comfyui_version": "0.50.0"}, "devices": [{"name": "cpu", "type": "cpu", "vram_total": 1e9}]})
                .as_object()
                .unwrap(),
        );
        assert_eq!(s.comfyui_version, "0.50.0");
        assert_eq!(s.devices[0].vram_total, 1_000_000_000);
    }
}
