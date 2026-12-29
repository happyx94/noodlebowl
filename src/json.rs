//! Small helpers for reading loosely shaped JSON from the server.

use std::cmp::Ordering;

use serde::de::{Deserialize, Deserializer, MapAccess, Visitor};
use serde_json::{Map, Value};

use crate::models::{FOLDER_OUTPUT, FileRef};

pub(crate) type Object = Map<String, Value>;

/// Reads a JSON string, or a number as its text. ComfyUI node ids are usually strings, but some custom nodes
/// send numbers.
pub(crate) fn str_ok(v: Option<&Value>) -> Option<String> {
    match v {
        Some(Value::String(s)) => Some(s.clone()),
        Some(Value::Number(n)) => Some(n.to_string()),
        _ => None,
    }
}

pub(crate) fn string(v: Option<&Value>) -> String {
    str_ok(v).unwrap_or_default()
}

pub(crate) fn opt_string(v: Option<&Value>) -> Option<String> {
    str_ok(v).filter(|s| !s.is_empty())
}

pub(crate) fn strings(v: Option<&Value>) -> Vec<String> {
    match v {
        Some(Value::Array(a)) => a.iter().filter_map(|x| str_ok(Some(x))).collect(),
        _ => Vec::new(),
    }
}

pub(crate) fn int(v: Option<&Value>) -> i64 {
    match v {
        Some(Value::Number(n)) => n
            .as_i64()
            .or_else(|| n.as_u64().map(|u| u.min(i64::MAX as u64) as i64))
            .or_else(|| n.as_f64().map(|f| f as i64))
            .unwrap_or(0),
        _ => 0,
    }
}

pub(crate) fn boolean(v: Option<&Value>) -> bool {
    matches!(v, Some(Value::Bool(true)))
}

pub(crate) fn object(v: Option<&Value>) -> Option<&Object> {
    v.and_then(Value::as_object)
}

pub(crate) fn non_null(v: Option<&Value>) -> Option<Value> {
    match v {
        None | Some(Value::Null) => None,
        Some(v) => Some(v.clone()),
    }
}

/// Reads a JSON array of `{"filename", "subfolder", "type"}` objects and skips entries without a name.
pub(crate) fn file_refs(v: Option<&Value>) -> Vec<FileRef> {
    match v {
        Some(Value::Array(a)) => a
            .iter()
            .filter_map(|x| file_ref_from(x.as_object(), FOLDER_OUTPUT))
            .collect(),
        _ => Vec::new(),
    }
}

/// Reads one file object; `default_type` is used when the server left out `type`.
pub(crate) fn file_ref_from(o: Option<&Object>, default_type: &str) -> Option<FileRef> {
    let o = o?;
    let name = str_ok(o.get("filename")).or_else(|| str_ok(o.get("name")))?;
    if name.is_empty() {
        return None;
    }
    let mut folder = string(o.get("type"));
    if folder.is_empty() {
        folder = default_type.to_string();
    }
    Some(FileRef {
        filename: name,
        subfolder: string(o.get("subfolder")),
        folder,
    })
}

/// Orders node ids: numeric ids by value, then everything else as text.
pub(crate) fn node_cmp(a: &str, b: &str) -> Ordering {
    match (a.parse::<i64>(), b.parse::<i64>()) {
        (Ok(x), Ok(y)) => x.cmp(&y).then_with(|| a.cmp(b)),
        (Ok(_), Err(_)) => Ordering::Less,
        (Err(_), Ok(_)) => Ordering::Greater,
        _ => a.cmp(b),
    }
}

/// A JSON object read with its keys in the order the server wrote them.
pub(crate) struct Ordered(pub(crate) Vec<(String, Value)>);

impl<'de> Deserialize<'de> for Ordered {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = Ordered;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a JSON object")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut m: A) -> Result<Ordered, A::Error> {
                let mut out = Vec::new();
                while let Some((k, v)) = m.next_entry::<String, Value>()? {
                    out.push((k, v));
                }
                Ok(Ordered(out))
            }
        }
        d.deserialize_map(V)
    }
}

/// Matches what ComfyUI's job id check accepts: a UUID in canonical lowercase hyphenated form.
pub(crate) fn is_job_id(s: &str) -> bool {
    s.len() == 36
        && s.bytes().enumerate().all(|(i, c)| match i {
            8 | 13 | 18 | 23 => c == b'-',
            _ => c.is_ascii_digit() || (b'a'..=b'f').contains(&c),
        })
}

/// A new random UUID in lowercase hyphenated form.
pub(crate) fn new_uuid() -> String {
    uuid::Uuid::new_v4().hyphenated().to_string()
}

/// Keeps the first `max` bytes of `body` without splitting a UTF-8 sequence.
pub(crate) fn clip(body: &[u8], max: usize) -> String {
    if body.len() <= max {
        return String::from_utf8_lossy(body).into_owned();
    }
    let mut cut = max;
    while cut > 0 && (body[cut] & 0xC0) == 0x80 {
        cut -= 1;
    }
    let mut s = String::from_utf8_lossy(&body[..cut]).into_owned();
    s.push_str("...");
    s
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn job_ids() {
        assert!(is_job_id("123e4567-e89b-42d3-a456-426614174000"));
        assert!(!is_job_id("123E4567-E89B-42D3-A456-426614174000"));
        assert!(!is_job_id("123e4567e89b42d3a456426614174000"));
        assert!(!is_job_id(""));
        assert!(is_job_id(&new_uuid()));
    }

    #[test]
    fn node_order() {
        let mut ids = vec!["10", "b", "2", "a", "1"];
        ids.sort_by(|a, b| node_cmp(a, b));
        assert_eq!(ids, ["1", "2", "10", "a", "b"]);
    }

    #[test]
    fn loose_reads() {
        assert_eq!(str_ok(Some(&json!(7))).as_deref(), Some("7"));
        assert_eq!(str_ok(Some(&json!(null))), None);
        assert_eq!(int(Some(&json!(3.0))), 3);
        assert_eq!(int(Some(&json!("3"))), 0);
        let refs = file_refs(Some(&json!([
            {"filename": "a.png", "subfolder": "", "type": "output"},
            {"filename": null},
            {"name": "b.png"},
            "junk"
        ])));
        assert_eq!(refs.len(), 2);
        assert_eq!(refs[1].folder, "output");
    }

    #[test]
    fn clip_keeps_utf8() {
        let s = "aé".repeat(10);
        let c = clip(s.as_bytes(), 4);
        assert!(c.ends_with("..."));
        assert!(!c.contains('\u{FFFD}'));
    }
}
