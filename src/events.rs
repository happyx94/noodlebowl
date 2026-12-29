use bytes::Bytes;
use serde_json::{Map, Value};

use crate::error::ExecutionFailed;
use crate::json;
use crate::models::FileRef;

/// One message from the ComfyUI websocket.
///
/// New variants may be added in minor releases, and messages this crate doesn't model arrive as
/// [`Event::Unknown`]. [`Client::run`](crate::Client::run) turns [`Event::ExecutionError`] and
/// [`Event::ExecutionInterrupted`] into [`Error::ExecutionFailed`](crate::Error::ExecutionFailed) and
/// [`Error::ExecutionInterrupted`](crate::Error::ExecutionInterrupted).
#[derive(Clone, PartialEq)]
#[non_exhaustive]
pub enum Event {
    /// Queue status. `sid` is set on the first status after connecting.
    Status {
        /// Prompts left in the queue, when the server sent it.
        queue_remaining: Option<i64>,
        /// The socket's client id, on the first status.
        sid: Option<String>,
    },
    /// The prompt started running.
    ExecutionStart {
        /// The prompt.
        prompt_id: Option<String>,
    },
    /// Nodes skipped because their cached output was reused.
    ExecutionCached {
        /// The prompt.
        prompt_id: Option<String>,
        /// The cached node ids.
        nodes: Vec<String>,
    },
    /// A node started running. `node_id` is `None` when the server sent a null node, which older servers use
    /// to say the prompt finished.
    Executing {
        /// The prompt.
        prompt_id: Option<String>,
        /// The node, or `None` when the prompt is done.
        node_id: Option<String>,
        /// The node the editor shows as running, when different.
        display_node: Option<String>,
    },
    /// Step progress inside a node, such as sampler steps.
    Progress {
        /// The prompt.
        prompt_id: Option<String>,
        /// The node.
        node_id: String,
        /// Steps done.
        value: i64,
        /// Steps in total.
        max: i64,
    },
    /// A node finished and produced output, for example `{"images": [...]}`.
    Executed {
        /// The prompt.
        prompt_id: Option<String>,
        /// The node.
        node_id: String,
        /// The node's output.
        output: Map<String, Value>,
    },
    /// The whole prompt finished without errors.
    ExecutionSuccess {
        /// The prompt.
        prompt_id: Option<String>,
    },
    /// A node failed.
    ExecutionError(ExecutionFailed),
    /// The prompt was interrupted.
    ExecutionInterrupted {
        /// The prompt.
        prompt_id: Option<String>,
        /// The node that was running.
        node_id: Option<String>,
    },
    /// A live preview image while a sampler runs.
    Preview {
        /// `image/jpeg` or `image/png`.
        mime_type: String,
        /// The image bytes.
        data: Bytes,
        /// The prompt, on servers that send preview metadata.
        prompt_id: Option<String>,
        /// The node, on servers that send preview metadata.
        node_id: Option<String>,
    },
    /// Progress text a node sent, for example from a downloader node.
    Text {
        /// The node.
        node_id: String,
        /// The text.
        text: String,
    },
    /// A message this crate doesn't model yet. Text messages keep their data in `data`. Binary messages show up
    /// with kind `binary:<n>` and the whole message in `binary`.
    Unknown {
        /// The message type.
        kind: String,
        /// The data of a text message.
        data: Value,
        /// The whole binary message.
        binary: Bytes,
        /// The prompt, when the data named one.
        prompt_id: Option<String>,
    },
}

/// Binary payloads show as their length, not their bytes.
struct Len(usize);

impl std::fmt::Debug for Len {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "<{} bytes>", self.0)
    }
}

impl std::fmt::Debug for Event {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Event::Status {
                queue_remaining,
                sid,
            } => f
                .debug_struct("Status")
                .field("queue_remaining", queue_remaining)
                .field("sid", sid)
                .finish(),
            Event::ExecutionStart { prompt_id } => f
                .debug_struct("ExecutionStart")
                .field("prompt_id", prompt_id)
                .finish(),
            Event::ExecutionCached { prompt_id, nodes } => f
                .debug_struct("ExecutionCached")
                .field("prompt_id", prompt_id)
                .field("nodes", nodes)
                .finish(),
            Event::Executing {
                prompt_id,
                node_id,
                display_node,
            } => f
                .debug_struct("Executing")
                .field("prompt_id", prompt_id)
                .field("node_id", node_id)
                .field("display_node", display_node)
                .finish(),
            Event::Progress {
                prompt_id,
                node_id,
                value,
                max,
            } => f
                .debug_struct("Progress")
                .field("prompt_id", prompt_id)
                .field("node_id", node_id)
                .field("value", value)
                .field("max", max)
                .finish(),
            Event::Executed {
                prompt_id,
                node_id,
                output,
            } => f
                .debug_struct("Executed")
                .field("prompt_id", prompt_id)
                .field("node_id", node_id)
                .field("output", output)
                .finish(),
            Event::ExecutionSuccess { prompt_id } => f
                .debug_struct("ExecutionSuccess")
                .field("prompt_id", prompt_id)
                .finish(),
            Event::ExecutionError(e) => f.debug_tuple("ExecutionError").field(e).finish(),
            Event::ExecutionInterrupted { prompt_id, node_id } => f
                .debug_struct("ExecutionInterrupted")
                .field("prompt_id", prompt_id)
                .field("node_id", node_id)
                .finish(),
            Event::Preview {
                mime_type,
                data,
                prompt_id,
                node_id,
            } => f
                .debug_struct("Preview")
                .field("mime_type", mime_type)
                .field("data", &Len(data.len()))
                .field("prompt_id", prompt_id)
                .field("node_id", node_id)
                .finish(),
            Event::Text { node_id, text } => f
                .debug_struct("Text")
                .field("node_id", node_id)
                .field("text", text)
                .finish(),
            Event::Unknown {
                kind,
                data,
                binary,
                prompt_id,
            } => f
                .debug_struct("Unknown")
                .field("kind", kind)
                .field("data", data)
                .field("binary", &Len(binary.len()))
                .field("prompt_id", prompt_id)
                .finish(),
        }
    }
}

impl Event {
    /// The prompt the event is about, or `None` when the server didn't say.
    pub fn prompt_id(&self) -> Option<&str> {
        match self {
            Event::Status { .. } | Event::Text { .. } => None,
            Event::ExecutionError(f) => Some(f.prompt_id.as_str()).filter(|s| !s.is_empty()),
            Event::ExecutionStart { prompt_id }
            | Event::ExecutionCached { prompt_id, .. }
            | Event::Executing { prompt_id, .. }
            | Event::Progress { prompt_id, .. }
            | Event::Executed { prompt_id, .. }
            | Event::ExecutionSuccess { prompt_id }
            | Event::ExecutionInterrupted { prompt_id, .. }
            | Event::Preview { prompt_id, .. }
            | Event::Unknown { prompt_id, .. } => prompt_id.as_deref(),
        }
    }

    /// For [`Event::Executed`], the files in the node's output, sorted by output key. Empty otherwise.
    pub fn files(&self) -> Vec<FileRef> {
        let Event::Executed { output, .. } = self else {
            return Vec::new();
        };
        let mut keys: Vec<&String> = output.keys().collect();
        keys.sort();
        keys.into_iter()
            .flat_map(|k| json::file_refs(output.get(k)))
            .collect()
    }

    /// Parses a text websocket message. Returns `None` if it isn't a `{"type", "data"}` object.
    pub fn from_text(msg: &str) -> Option<Event> {
        let v: Value = serde_json::from_str(msg).ok()?;
        let kind = match v.get("type")? {
            Value::String(s) => s.clone(),
            _ => return None,
        };
        let data = v.get("data").cloned().unwrap_or(Value::Null);
        let d = data.as_object();
        let get = |k: &str| d.and_then(|d| d.get(k));
        let prompt_id = json::opt_string(get("prompt_id"));
        Some(match kind.as_str() {
            "status" => Event::Status {
                queue_remaining: get("status")
                    .and_then(|s| s.get("exec_info"))
                    .and_then(|e| e.get("queue_remaining"))
                    .and_then(Value::as_i64),
                sid: json::opt_string(get("sid")),
            },
            "execution_start" => Event::ExecutionStart { prompt_id },
            "execution_cached" => Event::ExecutionCached {
                prompt_id,
                nodes: json::strings(get("nodes")),
            },
            "executing" => Event::Executing {
                prompt_id,
                node_id: json::str_ok(get("node")),
                display_node: json::opt_string(get("display_node")),
            },
            "progress" => Event::Progress {
                prompt_id,
                node_id: json::string(get("node")),
                value: json::int(get("value")),
                max: json::int(get("max")),
            },
            "executed" => match json::str_ok(get("node")) {
                Some(node_id) => Event::Executed {
                    prompt_id,
                    node_id,
                    output: json::object(get("output")).cloned().unwrap_or_default(),
                },
                None => Event::Unknown {
                    kind,
                    data,
                    binary: Bytes::new(),
                    prompt_id,
                },
            },
            "execution_success" => Event::ExecutionSuccess { prompt_id },
            "execution_error" => Event::ExecutionError(ExecutionFailed::from_data(
                prompt_id.as_deref().unwrap_or(""),
                d,
            )),
            "execution_interrupted" => Event::ExecutionInterrupted {
                prompt_id,
                node_id: json::opt_string(get("node_id")),
            },
            _ => Event::Unknown {
                kind,
                data,
                binary: Bytes::new(),
                prompt_id,
            },
        })
    }

    /// Parses a binary websocket message: preview images (types 1 and 4) and node text (type 3).
    pub fn from_binary(msg: &[u8]) -> Event {
        let unknown = |kind: String| Event::Unknown {
            kind,
            data: Value::Null,
            binary: Bytes::copy_from_slice(msg),
            prompt_id: None,
        };
        if msg.len() < 4 {
            return unknown("binary".into());
        }
        let kind = u32::from_be_bytes([msg[0], msg[1], msg[2], msg[3]]);
        let rest = &msg[4..];
        let bad = || unknown(format!("binary:{kind}"));
        match kind {
            1 => {
                if rest.len() < 4 {
                    return bad();
                }
                let fmt = u32::from_be_bytes([rest[0], rest[1], rest[2], rest[3]]);
                Event::Preview {
                    mime_type: if fmt == 2 { "image/png" } else { "image/jpeg" }.into(),
                    data: Bytes::copy_from_slice(&rest[4..]),
                    prompt_id: None,
                    node_id: None,
                }
            }
            3 => match len_string(rest) {
                Some((node, tail)) => Event::Text {
                    node_id: node,
                    text: String::from_utf8_lossy(tail).into_owned(),
                },
                None => bad(),
            },
            4 => {
                let Some((meta, tail)) = len_string(rest) else {
                    return bad();
                };
                let Ok(Value::Object(m)) = serde_json::from_str::<Value>(&meta) else {
                    return bad();
                };
                let mut mime = json::string(m.get("image_type"));
                if mime.is_empty() {
                    mime = "image/png".into();
                }
                Event::Preview {
                    mime_type: mime,
                    data: Bytes::copy_from_slice(tail),
                    prompt_id: json::opt_string(m.get("prompt_id")),
                    node_id: json::opt_string(m.get("node_id")),
                }
            }
            _ => bad(),
        }
    }
}

fn len_string(b: &[u8]) -> Option<(String, &[u8])> {
    if b.len() < 4 {
        return None;
    }
    let n = u32::from_be_bytes([b[0], b[1], b[2], b[3]]) as usize;
    if n > b.len() - 4 {
        return None;
    }
    Some((
        String::from_utf8_lossy(&b[4..4 + n]).into_owned(),
        &b[4 + n..],
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_events() {
        let e = Event::from_text(
            r#"{"type":"status","data":{"status":{"exec_info":{"queue_remaining":2}},"sid":"abc"}}"#,
        )
        .unwrap();
        assert_eq!(
            e,
            Event::Status {
                queue_remaining: Some(2),
                sid: Some("abc".into())
            }
        );
        let e = Event::from_text(r#"{"type":"executing","data":{"node":null,"prompt_id":"p"}}"#)
            .unwrap();
        assert!(matches!(e, Event::Executing { node_id: None, .. }));
        assert_eq!(e.prompt_id(), Some("p"));
        let e =
            Event::from_text(r#"{"type":"executing","data":{"node":5,"prompt_id":"p"}}"#).unwrap();
        assert!(matches!(e, Event::Executing { node_id: Some(ref n), .. } if n == "5"));
        let e = Event::from_text(
            r#"{"type":"progress","data":{"node":"3","value":4,"max":20,"prompt_id":"p"}}"#,
        )
        .unwrap();
        assert!(matches!(
            e,
            Event::Progress {
                value: 4,
                max: 20,
                ..
            }
        ));
        let e = Event::from_text(
            r#"{"type":"executed","data":{"node":"9","prompt_id":"p","output":{"images":[{"filename":"a.png","subfolder":"","type":"output"}]}}}"#,
        )
        .unwrap();
        assert_eq!(e.files()[0].filename, "a.png");
        let e = Event::from_text(r#"{"type":"executed","data":{"prompt_id":"p"}}"#).unwrap();
        assert!(matches!(e, Event::Unknown { .. }));
        let e = Event::from_text(
            r#"{"type":"execution_error","data":{"prompt_id":"p","node_id":"4","node_type":"KSampler","exception_message":"oom","traceback":["a","b"]}}"#,
        )
        .unwrap();
        let Event::ExecutionError(f) = &e else {
            panic!()
        };
        assert_eq!(f.traceback, ["a", "b"]);
        assert_eq!(e.prompt_id(), Some("p"));
        let e = Event::from_text(
            r#"{"type":"execution_interrupted","data":{"prompt_id":"p","node_id":"1"}}"#,
        )
        .unwrap();
        assert!(matches!(
            e,
            Event::ExecutionInterrupted {
                node_id: Some(_),
                ..
            }
        ));
        let e = Event::from_text(
            r#"{"type":"execution_cached","data":{"nodes":["1",2],"prompt_id":"p"}}"#,
        )
        .unwrap();
        assert!(matches!(e, Event::ExecutionCached { ref nodes, .. } if nodes == &["1", "2"]));
        let e = Event::from_text(r#"{"type":"crystools.monitor","data":{"cpu":3}}"#).unwrap();
        assert!(matches!(e, Event::Unknown { ref kind, .. } if kind == "crystools.monitor"));
        assert!(Event::from_text("[]").is_none());
        assert!(Event::from_text(r#"{"data":{}}"#).is_none());
        assert!(Event::from_text("nope").is_none());
    }

    #[test]
    fn binary_events() {
        let mut m = vec![0, 0, 0, 1, 0, 0, 0, 2];
        m.extend_from_slice(b"PNG");
        assert_eq!(
            Event::from_binary(&m),
            Event::Preview {
                mime_type: "image/png".into(),
                data: Bytes::from_static(b"PNG"),
                prompt_id: None,
                node_id: None
            }
        );
        let mut m = vec![0, 0, 0, 3, 0, 0, 0, 2];
        m.extend_from_slice(b"12hello");
        assert_eq!(
            Event::from_binary(&m),
            Event::Text {
                node_id: "12".into(),
                text: "hello".into()
            }
        );
        let meta = br#"{"image_type":"image/webp","prompt_id":"p","node_id":"3"}"#;
        let mut m = vec![0, 0, 0, 4];
        m.extend_from_slice(&(meta.len() as u32).to_be_bytes());
        m.extend_from_slice(meta);
        m.extend_from_slice(b"IMG");
        let e = Event::from_binary(&m);
        assert_eq!(e.prompt_id(), Some("p"));
        assert!(matches!(e, Event::Preview { ref mime_type, .. } if mime_type == "image/webp"));
        let m = [0, 0, 0, 3, 0, 0, 0, 9, b'x'];
        assert!(
            matches!(Event::from_binary(&m), Event::Unknown { ref kind, ref binary, .. } if kind == "binary:3" && binary.len() == 9)
        );
        assert!(
            matches!(Event::from_binary(&[1, 2]), Event::Unknown { ref kind, .. } if kind == "binary")
        );
        assert!(
            matches!(Event::from_binary(&[0, 0, 0, 9]), Event::Unknown { ref kind, .. } if kind == "binary:9")
        );
    }
}
