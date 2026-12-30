//! User data files (saved workflows, templates and so on) and the web app's settings.

use std::time::SystemTime;

use bytes::Bytes;
use reqwest::header::CONTENT_TYPE;
use reqwest::{Method, Response};
use serde::Serialize;
use serde_json::{Map, Value};

use crate::client::{Client, MAX_ERROR_READ, read_capped, read_limited};
use crate::error::{Error, HttpError, Result, http_error};
use crate::jobs::ms_time;

/// A file in the user data folder: `user/default` on the server, or the user's own folder when the server runs
/// with `--multi-user`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct UserFile {
    /// Relative to the user data folder, with `/` between folders, so it can be passed straight to
    /// [`Client::read_user_file`] and the other calls.
    pub path: String,
    /// Size in bytes.
    pub size: u64,
    /// When the file was last changed.
    pub modified: Option<SystemTime>,
    /// The file's ctime as the server reports it: creation time on Windows, the last metadata change on Linux
    /// and macOS.
    pub created: Option<SystemTime>,
}

/// Options for [`Client::user_files`].
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct UserFilesOptions {
    /// Also list files in subfolders.
    pub recurse: bool,
}

impl UserFilesOptions {
    /// Default options: only the folder itself.
    pub fn new() -> Self {
        Self::default()
    }
    /// Sets [`UserFilesOptions::recurse`].
    pub fn recurse(mut self, r: bool) -> Self {
        self.recurse = r;
        self
    }
}

/// Options for [`Client::write_user_file`] and [`Client::move_user_file`].
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct UserFileOptions {
    /// Replace a file that's already there. Without it the call fails with [`Error::UserFileExists`].
    pub overwrite: bool,
}

impl UserFileOptions {
    /// Default options: never replace an existing file.
    pub fn new() -> Self {
        Self::default()
    }
    /// Sets [`UserFileOptions::overwrite`].
    pub fn overwrite(mut self, o: bool) -> Self {
        self.overwrite = o;
        self
    }
}

fn check_path(p: &str) -> Result<()> {
    if p.is_empty() || p.starts_with('/') || p == "." || p == ".." {
        return Err(Error::InvalidArgument(
            "invalid user data path: it must be a relative path inside the user data folder".into(),
        ));
    }
    Ok(())
}

/// Maps an error answer from the user data routes. They answer with plain text such as "File already exists",
/// or with an empty body and the message in the reason phrase ("Invalid filename").
pub(crate) fn user_error(status: u16, reason: Option<&str>, body: &[u8]) -> Error {
    let mut h = HttpError::from_body(status, body);
    if h.message == format!("HTTP {status}") {
        let text = String::from_utf8_lossy(body.trim_ascii()).into_owned();
        let is_object = matches!(serde_json::from_slice::<Value>(body), Ok(Value::Object(_)));
        if !text.is_empty() && text.len() <= 200 && !is_object {
            h.message.push_str(": ");
            h.message.push_str(&text);
        } else if text.is_empty() {
            if let Some(r) = reason.map(str::trim).filter(|r| !r.is_empty()) {
                let canonical = reqwest::StatusCode::from_u16(status)
                    .ok()
                    .and_then(|s| s.canonical_reason());
                if Some(r) != canonical {
                    h.message.push_str(": ");
                    h.message.push_str(r);
                }
            }
        }
    }
    match status {
        404 => Error::UserFileNotFound(h),
        409 => Error::UserFileExists(h),
        _ => Error::Http(h),
    }
}

/// The reason phrase, when the server sent one that isn't the standard text for the status.
fn reason_of(resp: &Response) -> Option<String> {
    resp.extensions()
        .get::<hyper::ext::ReasonPhrase>()
        .map(|r| String::from_utf8_lossy(r.as_bytes()).into_owned())
}

/// Returns a 2xx body; other statuses become user data errors.
async fn user_body(resp: Response, max: usize) -> Result<Bytes> {
    let status = resp.status();
    if !status.is_success() {
        let reason = reason_of(&resp);
        let body = read_limited(resp, MAX_ERROR_READ).await;
        return Err(user_error(status.as_u16(), reason.as_deref(), &body));
    }
    read_capped(resp, max).await
}

fn user_file_from(v: &Value) -> Option<UserFile> {
    let o = v.as_object()?;
    let path = o.get("path")?.as_str()?;
    if path.is_empty() {
        return None;
    }
    let size = o.get("size").and_then(Value::as_f64).unwrap_or(0.0);
    Some(UserFile {
        path: path.to_string(),
        size: if size > 0.0 { size as u64 } else { 0 },
        modified: ms_time(o.get("modified")),
        created: ms_time(o.get("created")),
    })
}

/// Cleans a relative folder path the way Go's `path.Clean` does, without leading "/" (paths here never have one).
fn clean(dir: &str) -> String {
    let mut parts: Vec<&str> = Vec::new();
    for s in dir.split('/') {
        match s {
            "" | "." => {}
            ".." if parts.last().is_some_and(|p| *p != "..") => {
                parts.pop();
            }
            s => parts.push(s),
        }
    }
    parts.join("/")
}

fn join(base: &str, name: &str) -> String {
    if base.is_empty() {
        clean(name)
    } else {
        clean(&format!("{base}/{name}"))
    }
}

fn not_json(what: &str) -> Error {
    Error::UnexpectedResponse(format!("{what} response is not JSON"))
}

impl Client {
    // --- User data and settings ---

    /// Lists the files in `dir`, a folder inside the user data folder such as `"workflows"`. Each
    /// [`UserFile::path`] includes `dir`, so it can be read back as is. A folder that doesn't exist gives
    /// [`Error::UserFileNotFound`]; ComfyUI creates `workflows` when the first workflow is saved.
    pub async fn user_files(&self, dir: &str, opts: &UserFilesOptions) -> Result<Vec<UserFile>> {
        check_path(dir)?;
        let mut q = vec![("dir", dir.to_string()), ("full_info", "true".to_string())];
        if opts.recurse {
            q.push(("recurse", "true".to_string()));
        }
        let resp = self.user_send(Method::GET, &["userdata"], &q, None).await?;
        let data = user_body(resp, self.inner.max_response_size).await?;
        let list: Vec<Value> = serde_json::from_slice(&data).map_err(|_| {
            Error::UnexpectedResponse("/userdata response is not a JSON array".into())
        })?;
        let base = clean(dir);
        list.iter()
            .map(|v| {
                let mut f = user_file_from(v).ok_or_else(|| {
                    Error::UnexpectedResponse("/userdata entry has no path".into())
                })?;
                f.path = join(&base, &f.path);
                Ok(f)
            })
            .collect()
    }

    /// The contents of a user data file, for example `"workflows/portrait.json"` or `"comfy.templates.json"`,
    /// read into memory up to [`ClientBuilder::max_response_size`](crate::ClientBuilder::max_response_size). A
    /// missing file gives [`Error::UserFileNotFound`]. Like [`Client::view`], any 2xx body comes back as is, so
    /// a proxy's login page would read as the file.
    pub async fn read_user_file(&self, path: &str) -> Result<Bytes> {
        check_path(path)?;
        let resp = self
            .user_send(Method::GET, &["userdata", path], &[], None)
            .await?;
        user_body(resp, self.inner.max_response_size).await
    }

    /// Saves `data` as a user data file, creating its folders as needed. Workflows the ComfyUI web app lists in
    /// its sidebar live under `workflows/`. An existing file is only replaced with
    /// [`UserFileOptions::overwrite`]; otherwise the call fails with [`Error::UserFileExists`].
    pub async fn write_user_file(
        &self,
        path: &str,
        data: impl Into<Bytes>,
        opts: &UserFileOptions,
    ) -> Result<UserFile> {
        check_path(path)?;
        self.user_file_call(&["userdata", path], Some(data.into()), opts)
            .await
    }

    /// Moves or renames a user data file, creating the target's folders as needed. An existing file or folder at
    /// `to` gives [`Error::UserFileExists`] unless [`UserFileOptions::overwrite`] is set. With overwrite, if `to` is
    /// an existing folder the server moves the file into it and the returned [`UserFile`] describes the folder. A
    /// missing source gives [`Error::UserFileNotFound`].
    pub async fn move_user_file(
        &self,
        from: &str,
        to: &str,
        opts: &UserFileOptions,
    ) -> Result<UserFile> {
        check_path(from)?;
        check_path(to)?;
        self.user_file_call(&["userdata", from, "move", to], None, opts)
            .await
    }

    /// Deletes a user data file. A missing file gives [`Error::UserFileNotFound`].
    pub async fn delete_user_file(&self, path: &str) -> Result<()> {
        check_path(path)?;
        let resp = self
            .user_send(Method::DELETE, &["userdata", path], &[], None)
            .await?;
        user_body(resp, self.inner.max_response_size)
            .await
            .map(drop)
    }

    async fn user_file_call(
        &self,
        segments: &[&str],
        data: Option<Bytes>,
        opts: &UserFileOptions,
    ) -> Result<UserFile> {
        let mut q = vec![("full_info", "true".to_string())];
        if !opts.overwrite {
            q.push(("overwrite", "false".to_string()));
        }
        let resp = self.user_send(Method::POST, segments, &q, data).await?;
        let data = user_body(resp, self.inner.max_response_size).await?;
        let v: Value = serde_json::from_slice(&data).map_err(|_| not_json("/userdata"))?;
        user_file_from(&v)
            .ok_or_else(|| Error::UnexpectedResponse("/userdata response has no path".into()))
    }

    /// Sends a raw body (or none) to a user data route. Each segment is escaped on its own, so a "/" inside a
    /// path goes out as %2F, the way the ComfyUI web app sends it.
    async fn user_send(
        &self,
        method: Method,
        segments: &[&str],
        query: &[(&str, String)],
        data: Option<Bytes>,
    ) -> Result<Response> {
        self.send(|legacy| {
            let r = self.request(method.clone(), self.api_url(segments, query, legacy)?);
            Ok(match &data {
                Some(d) => r
                    .header(CONTENT_TYPE, "application/octet-stream")
                    .body(d.clone()),
                None => r,
            })
        })
        .await
    }

    /// The user's ComfyUI settings (`comfy.settings.json`), keyed by setting id such as
    /// `"Comfy.ColorPalette"`. A user with no saved settings gets an empty map.
    pub async fn settings(&self) -> Result<Map<String, Value>> {
        match self
            .call(Method::GET, &["settings"], &[], None, http_error)
            .await?
        {
            Value::Object(m) => Ok(m),
            _ => Err(Error::UnexpectedResponse(
                "/settings response is not an object".into(),
            )),
        }
    }

    /// One setting, or `None` if it isn't set or is set to null. The API has no call to remove a setting.
    pub async fn setting(&self, id: &str) -> Result<Option<Value>> {
        check_id(id)?;
        let v = self
            .call(Method::GET, &["settings", id], &[], None, http_error)
            .await?;
        Ok(match v {
            Value::Null => None,
            v => Some(v),
        })
    }

    /// Saves one setting. The server reads, changes and writes the whole settings file without a lock, so two
    /// saves at the same time can lose one of the changes.
    pub async fn set_setting(&self, id: &str, value: impl Serialize) -> Result<()> {
        check_id(id)?;
        let v = serde_json::to_value(value).map_err(|e| {
            Error::InvalidArgument(format!("setting value can't be encoded as JSON: {e}"))
        })?;
        self.call(Method::POST, &["settings", id], &[], Some(v), http_error)
            .await
            .map(drop)
    }

    /// Saves several settings at once. `values` must encode as a JSON object, such as a map or a struct.
    /// Settings not in it keep their saved value.
    pub async fn set_settings(&self, values: impl Serialize) -> Result<()> {
        let v = serde_json::to_value(values).map_err(|e| {
            Error::InvalidArgument(format!("settings can't be encoded as JSON: {e}"))
        })?;
        if !v.is_object() {
            return Err(Error::InvalidArgument(
                "settings must encode as a JSON object".into(),
            ));
        }
        self.call(Method::POST, &["settings"], &[], Some(v), http_error)
            .await
            .map(drop)
    }
}

fn check_id(id: &str) -> Result<()> {
    if id.is_empty() {
        return Err(Error::InvalidArgument("empty setting id".into()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cleaning() {
        assert_eq!(clean("workflows/"), "workflows");
        assert_eq!(clean("./a//b/."), "a/b");
        assert_eq!(clean("."), "");
        assert_eq!(clean("a/../b"), "b");
        assert_eq!(clean("../a"), "../a");
        assert_eq!(join("", "x.json"), "x.json");
        assert_eq!(join("workflows", "sub/x.json"), "workflows/sub/x.json");
    }

    #[test]
    fn errors() {
        let e = user_error(409, None, b"File already exists");
        assert!(
            matches!(&e, Error::UserFileExists(h) if h.message == "HTTP 409: File already exists")
        );
        assert_eq!(e.status(), Some(409));
        let e = user_error(404, Some("Not Found"), b"");
        assert!(matches!(&e, Error::UserFileNotFound(h) if h.message == "HTTP 404"));
        let e = user_error(400, Some("Invalid filename"), b"");
        assert!(matches!(&e, Error::Http(h) if h.message == "HTTP 400: Invalid filename"));
        let e = user_error(500, None, br#"{"error": "boom"}"#);
        assert!(matches!(&e, Error::Http(h) if h.message == "HTTP 500: boom"));
        let e = user_error(502, None, br#"{"x": 1}"#);
        assert!(matches!(&e, Error::Http(h) if h.message == "HTTP 502"));
        let long = "x".repeat(300);
        let e = user_error(400, None, long.as_bytes());
        assert!(matches!(&e, Error::Http(h) if h.message == "HTTP 400"));
    }

    #[test]
    fn files() {
        let f = user_file_from(&serde_json::json!({"path": "a.json", "size": 12, "modified": 1700000000123.0, "created": 0})).unwrap();
        assert_eq!(f.path, "a.json");
        assert_eq!(f.size, 12);
        assert!(f.modified.is_some() && f.created.is_none());
        assert!(user_file_from(&serde_json::json!({"path": ""})).is_none());
        assert!(user_file_from(&serde_json::json!("a.json")).is_none());
    }
}
