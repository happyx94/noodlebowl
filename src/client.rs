use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;

use bytes::Bytes;
use reqwest::header::{CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use reqwest::{Method, RequestBuilder, Response, StatusCode};
use serde_json::{Map, Value, json};
use tokio::io::{AsyncWrite, AsyncWriteExt};
use url::Url;

use crate::error::{Error, Result, http_error, prompt_error};
use crate::json::{self, Ordered, new_uuid};
use crate::models::{
    FOLDER_INPUT, FOLDER_OUTPUT, FileRef, HistoryEntry, QueueState, QueuedPrompt, SystemStats,
};
use crate::workflow::Workflow;

pub(crate) const ROUTES_UNKNOWN: u8 = 0;
pub(crate) const ROUTES_API: u8 = 1;
pub(crate) const ROUTES_LEGACY: u8 = 2;

pub(crate) const CANCEL_UNKNOWN: u8 = 0;
pub(crate) const CANCEL_JOBS_API: u8 = 1;
pub(crate) const CANCEL_LEGACY: u8 = 2;

pub(crate) const MAX_ERROR_READ: usize = 64 << 10;

/// The default for `ClientBuilder::max_response_size`: 256 MiB.
pub(crate) const DEFAULT_MAX_RESPONSE_SIZE: usize = 256 << 20;

pub(crate) type ErrorFn = fn(u16, &[u8]) -> Error;

/// A client for one ComfyUI server. Cheap to clone; clones share the connection pool and what the client has
/// learned about the server.
#[derive(Clone)]
pub struct Client {
    pub(crate) inner: Arc<Inner>,
}

pub(crate) struct Inner {
    pub(crate) base: Url,
    pub(crate) client_id: String,
    pub(crate) headers: HeaderMap,
    pub(crate) http: reqwest::Client,
    pub(crate) connect_timeout: Option<Duration>,
    pub(crate) max_response_size: usize,
    /// Which paths the server answers on: ROUTES_UNKNOWN, ROUTES_API or ROUTES_LEGACY.
    pub(crate) routes: AtomicU8,
    /// Whether the server has the jobs cancel call: CANCEL_UNKNOWN, CANCEL_JOBS_API or CANCEL_LEGACY.
    pub(crate) jobs_cancel: AtomicU8,
    /// Whether the server honors prompt_id on /interrupt: 0 unknown, 1 yes, 2 no.
    pub(crate) targeted: AtomicU8,
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The base URL and headers stay out of Debug output; either may carry a secret.
        f.debug_struct("Client")
            .field("client_id", &self.inner.client_id)
            .finish_non_exhaustive()
    }
}

/// Builds a [`Client`].
pub struct ClientBuilder {
    base: String,
    headers: Vec<(String, String)>,
    client_id: Option<String>,
    connect_timeout: Option<Duration>,
    user_agent: Option<String>,
    max_response_size: usize,
}

impl std::fmt::Debug for ClientBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The base URL and header values may carry secrets, so only header names are shown.
        struct Headers<'a>(&'a [(String, String)]);
        impl std::fmt::Debug for Headers<'_> {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.debug_map()
                    .entries(self.0.iter().map(|(k, _)| (k, "<redacted>")))
                    .finish()
            }
        }
        f.debug_struct("ClientBuilder")
            .field("headers", &Headers(&self.headers))
            .field("client_id", &self.client_id)
            .field("connect_timeout", &self.connect_timeout)
            .field("user_agent", &self.user_agent)
            .field("max_response_size", &self.max_response_size)
            .finish_non_exhaustive()
    }
}

impl ClientBuilder {
    /// Adds a header sent with every request, including the websocket upgrade. Use it for a reverse proxy that
    /// needs auth. Redirects are only followed to the same scheme, host and port, so these headers never go to
    /// another origin.
    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    /// Sets the websocket client id. The default is a new random UUID.
    pub fn client_id(mut self, id: impl Into<String>) -> Self {
        self.client_id = Some(id.into());
        self
    }

    /// Limits how long connecting may take. There is no overall request timeout, since a websocket or a large
    /// download can stay open for a long time; wrap calls in `tokio::time::timeout` where you need one.
    pub fn connect_timeout(mut self, d: Duration) -> Self {
        self.connect_timeout = Some(d);
        self
    }

    /// The largest response body read into memory, 256 MiB by default. Bigger answers fail with
    /// [`Error::ResponseTooLarge`]. It covers JSON answers and [`Client::view`]; [`Client::download`] streams
    /// and has no limit. Websocket messages have their own limit of 64 MiB.
    pub fn max_response_size(mut self, bytes: usize) -> Self {
        self.max_response_size = bytes;
        self
    }

    /// Sets the User-Agent header.
    pub fn user_agent(mut self, ua: impl Into<String>) -> Self {
        self.user_agent = Some(ua.into());
        self
    }

    /// Builds the client.
    pub fn build(self) -> Result<Client> {
        let base = parse_base(&self.base)?;
        let mut headers = HeaderMap::new();
        for (k, v) in &self.headers {
            let name = HeaderName::from_bytes(k.as_bytes())
                .map_err(|_| Error::InvalidArgument("invalid header name".into()))?;
            let mut value = HeaderValue::from_str(v)
                .map_err(|_| Error::InvalidArgument(format!("invalid value for header {name}")))?;
            value.set_sensitive(true);
            headers.append(name, value);
        }
        // HTTP/1.1 only: the websocket upgrade needs it, even when another crate turns on reqwest's http2.
        let mut hb = reqwest::Client::builder()
            .redirect(same_origin_redirects())
            .http1_only();
        if let Some(d) = self.connect_timeout {
            hb = hb.connect_timeout(d);
        }
        hb = hb.user_agent(
            self.user_agent
                .unwrap_or_else(|| concat!("noodlebowl/", env!("CARGO_PKG_VERSION")).to_string()),
        );
        let http = hb.build()?;
        Ok(Client {
            inner: Arc::new(Inner {
                base,
                client_id: self
                    .client_id
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(new_uuid),
                headers,
                http,
                connect_timeout: self.connect_timeout,
                max_response_size: self.max_response_size,
                routes: AtomicU8::new(ROUTES_UNKNOWN),
                jobs_cancel: AtomicU8::new(CANCEL_UNKNOWN),
                targeted: AtomicU8::new(0),
            }),
        })
    }
}

/// Checks the base URL. None of these errors repeat the URL: it may hold a password or a token.
fn parse_base(s: &str) -> Result<Url> {
    let u = Url::parse(s).map_err(|_| Error::InvalidBaseUrl("not a URL"))?;
    if !matches!(u.scheme(), "http" | "https") || u.cannot_be_a_base() || u.host_str().is_none() {
        return Err(Error::InvalidBaseUrl("not an http or https URL"));
    }
    if !u.username().is_empty() || u.password().is_some() {
        return Err(Error::InvalidBaseUrl(
            "put credentials in a header with ClientBuilder::header, not in the URL",
        ));
    }
    if u.query().is_some() || u.fragment().is_some() {
        return Err(Error::InvalidBaseUrl("must not have a query or fragment"));
    }
    Ok(u)
}

/// Follows redirects only within the scheme, host and port of the original request, so headers added with
/// [`ClientBuilder::header`] never reach another origin. A redirect elsewhere comes back as an HTTP error.
fn same_origin_redirects() -> reqwest::redirect::Policy {
    reqwest::redirect::Policy::custom(|attempt| {
        if attempt.previous().len() >= 10 {
            return attempt.error("stopped after 10 redirects");
        }
        let same = attempt
            .previous()
            .first()
            .is_some_and(|first| same_origin(first, attempt.url()));
        if same {
            attempt.follow()
        } else {
            attempt.stop()
        }
    })
}

pub(crate) fn same_origin(a: &Url, b: &Url) -> bool {
    a.scheme().eq_ignore_ascii_case(b.scheme())
        && a.host_str().map(str::to_ascii_lowercase) == b.host_str().map(str::to_ascii_lowercase)
        && a.port_or_known_default() == b.port_or_known_default()
}

/// Escapes one path segment, leaving only unreserved characters.
fn escape_segment(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Options for [`Client::queue_prompt`].
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct QueueOptions {
    /// Prompt id to use instead of a server-made one. Recent servers require a lowercase UUID.
    pub prompt_id: Option<String>,
    /// Put the prompt at the front of the queue.
    pub front: bool,
    /// Fields to add to `extra_data`, for example `extra_pnginfo`.
    pub extra_data: Option<Map<String, Value>>,
    /// Only run these output nodes (recent servers).
    pub partial_execution_targets: Option<Vec<String>>,
}

impl QueueOptions {
    /// Default options.
    pub fn new() -> Self {
        Self::default()
    }
    /// Sets [`QueueOptions::prompt_id`].
    pub fn prompt_id(mut self, id: impl Into<String>) -> Self {
        self.prompt_id = Some(id.into());
        self
    }
    /// Sets [`QueueOptions::front`].
    pub fn front(mut self, front: bool) -> Self {
        self.front = front;
        self
    }
    /// Sets [`QueueOptions::extra_data`].
    pub fn extra_data(mut self, extra: Map<String, Value>) -> Self {
        self.extra_data = Some(extra);
        self
    }
    /// Sets [`QueueOptions::partial_execution_targets`].
    pub fn partial_execution_targets(mut self, nodes: Vec<String>) -> Self {
        self.partial_execution_targets = Some(nodes);
        self
    }
}

/// Options for [`Client::upload_image`] and [`Client::upload_mask`].
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct UploadOptions {
    /// Subfolder to store it in.
    pub subfolder: String,
    /// Server folder; [`FOLDER_INPUT`] when empty.
    pub folder: String,
    /// Replace a file with the same name instead of letting the server pick a new name.
    pub overwrite: bool,
}

impl UploadOptions {
    /// Default options.
    pub fn new() -> Self {
        Self::default()
    }
    /// Sets [`UploadOptions::subfolder`].
    pub fn subfolder(mut self, s: impl Into<String>) -> Self {
        self.subfolder = s.into();
        self
    }
    /// Sets [`UploadOptions::folder`].
    pub fn folder(mut self, s: impl Into<String>) -> Self {
        self.folder = s.into();
        self
    }
    /// Sets [`UploadOptions::overwrite`].
    pub fn overwrite(mut self, o: bool) -> Self {
        self.overwrite = o;
        self
    }
}

impl Client {
    /// A client for the server at `base_url`, for example `http://example.com:8188`. A path prefix such as
    /// `https://example.com/comfy` works for servers behind a reverse proxy. The URL must be http or https,
    /// without a query, fragment or user info.
    pub fn new(base_url: &str) -> Result<Client> {
        Client::builder(base_url).build()
    }

    /// A builder for more options.
    pub fn builder(base_url: impl Into<String>) -> ClientBuilder {
        ClientBuilder {
            base: base_url.into(),
            headers: Vec::new(),
            client_id: None,
            connect_timeout: None,
            user_agent: None,
            max_response_size: DEFAULT_MAX_RESPONSE_SIZE,
        }
    }

    /// The websocket client id. Prompts queued by this client carry it, so the server sends their progress to
    /// this client's [`Client::events`] socket.
    pub fn client_id(&self) -> &str {
        &self.inner.client_id
    }

    /// The server root.
    pub fn base_url(&self) -> &Url {
        &self.inner.base
    }

    // --- Prompts and queue ---

    /// Queues a workflow and returns once the server accepted it. Use [`Client::run`] to also wait for the
    /// result. Returns [`Error::PromptRejected`] if the server refused the workflow.
    pub async fn queue_prompt(
        &self,
        workflow: &Workflow,
        opts: &QueueOptions,
    ) -> Result<QueuedPrompt> {
        self.queue_prompt_as(workflow, opts, &self.inner.client_id)
            .await
    }

    pub(crate) async fn queue_prompt_as(
        &self,
        workflow: &Workflow,
        opts: &QueueOptions,
        socket_id: &str,
    ) -> Result<QueuedPrompt> {
        let mut body = Map::new();
        body.insert("prompt".into(), Value::Object(workflow.as_map().clone()));
        body.insert("client_id".into(), Value::String(socket_id.to_string()));
        if let Some(id) = opts.prompt_id.as_ref().filter(|s| !s.is_empty()) {
            body.insert("prompt_id".into(), Value::String(id.clone()));
        }
        if opts.front {
            body.insert("front".into(), Value::Bool(true));
        }
        if let Some(extra) = &opts.extra_data {
            body.insert("extra_data".into(), Value::Object(extra.clone()));
        }
        if let Some(t) = &opts.partial_execution_targets {
            body.insert("partial_execution_targets".into(), json!(t));
        }
        let v = self
            .call(
                Method::POST,
                &["prompt"],
                &[],
                Some(Value::Object(body)),
                prompt_error,
            )
            .await?;
        let o = v
            .as_object()
            .ok_or_else(|| Error::UnexpectedResponse("/prompt response is not an object".into()))?;
        let prompt_id = json::str_ok(o.get("prompt_id"))
            .ok_or_else(|| Error::UnexpectedResponse("/prompt response has no prompt_id".into()))?;
        Ok(QueuedPrompt {
            prompt_id,
            number: json::int(o.get("number")),
            node_errors: json::object(o.get("node_errors"))
                .cloned()
                .unwrap_or_default(),
        })
    }

    /// The running and pending items.
    pub async fn queue(&self) -> Result<QueueState> {
        let v = self
            .call(Method::GET, &["queue"], &[], None, http_error)
            .await?;
        QueueState::from_value(&v)
            .ok_or_else(|| Error::UnexpectedResponse("/queue response is not a JSON object".into()))
    }

    /// Removes pending prompts. Running prompts aren't touched; see [`Client::interrupt`] and
    /// [`Client::cancel_prompt`].
    pub async fn delete_from_queue(
        &self,
        prompt_ids: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> Result<()> {
        let prompt_ids = strings(prompt_ids);
        self.call(
            Method::POST,
            &["queue"],
            &[],
            Some(json!({"delete": prompt_ids})),
            http_error,
        )
        .await
        .map(drop)
    }

    /// Removes every pending prompt.
    pub async fn clear_queue(&self) -> Result<()> {
        self.call(
            Method::POST,
            &["queue"],
            &[],
            Some(json!({"clear": true})),
            http_error,
        )
        .await
        .map(drop)
    }

    /// Stops the running prompt. With a prompt id, servers from 0.3.57 on only stop it if that prompt is the
    /// one running; older servers stop whatever runs. `None` stops whatever runs.
    pub async fn interrupt(&self, prompt_id: Option<&str>) -> Result<()> {
        let body = match prompt_id {
            Some(id) => json!({"prompt_id": id}),
            None => json!({}),
        };
        self.call(Method::POST, &["interrupt"], &[], Some(body), http_error)
            .await
            .map(drop)
    }

    // --- History and outputs ---

    /// History entries, oldest first, in the order the server keeps them. `None` for `max_items` means no
    /// limit. With a limit and no offset you get the newest entries; an offset counts from the oldest entry
    /// instead (`Some(0)` is the oldest), which is how the server pages.
    pub async fn history(
        &self,
        max_items: Option<usize>,
        offset: Option<usize>,
    ) -> Result<Vec<HistoryEntry>> {
        let mut q = Vec::new();
        if let Some(n) = max_items {
            q.push(("max_items", n.to_string()));
        }
        if let Some(o) = offset {
            q.push(("offset", o.to_string()));
        }
        let data = self
            .call_bytes(Method::GET, &["history"], &q, None, http_error)
            .await?;
        let Ordered(list) = serde_json::from_slice(&data).map_err(|_| {
            Error::UnexpectedResponse("/history response is not a JSON object".into())
        })?;
        Ok(list
            .into_iter()
            .filter_map(|(id, v)| match v {
                Value::Object(raw) => Some(HistoryEntry { prompt_id: id, raw }),
                _ => None,
            })
            .collect())
    }

    /// The history entry for one prompt, or `None` if the server has none (still queued, running or
    /// unknown).
    pub async fn history_for(&self, prompt_id: &str) -> Result<Option<HistoryEntry>> {
        let v = self
            .call(Method::GET, &["history", prompt_id], &[], None, http_error)
            .await?;
        let all = v.as_object().ok_or_else(|| {
            Error::UnexpectedResponse("/history response is not a JSON object".into())
        })?;
        Ok(match all.get(prompt_id) {
            Some(Value::Object(raw)) => Some(HistoryEntry {
                prompt_id: prompt_id.to_string(),
                raw: raw.clone(),
            }),
            _ => None,
        })
    }

    /// Removes entries from history.
    pub async fn delete_history(
        &self,
        prompt_ids: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> Result<()> {
        let prompt_ids = strings(prompt_ids);
        self.call(
            Method::POST,
            &["history"],
            &[],
            Some(json!({"delete": prompt_ids})),
            http_error,
        )
        .await
        .map(drop)
    }

    /// Removes all history.
    pub async fn clear_history(&self) -> Result<()> {
        self.call(
            Method::POST,
            &["history"],
            &[],
            Some(json!({"clear": true})),
            http_error,
        )
        .await
        .map(drop)
    }

    /// Downloads a file into memory, up to [`ClientBuilder::max_response_size`]. Use [`Client::download`] for
    /// large files such as videos.
    pub async fn view(&self, file: &FileRef) -> Result<Bytes> {
        let resp = self.view_response(file).await?;
        read_capped(resp, self.inner.max_response_size).await
    }

    /// Streams a file to `out` and returns the number of bytes written. This is the way to fetch large files:
    /// nothing is held in memory and [`ClientBuilder::max_response_size`] doesn't apply.
    pub async fn download<W: AsyncWrite + Unpin + ?Sized>(
        &self,
        file: &FileRef,
        out: &mut W,
    ) -> Result<u64> {
        let mut resp = self.view_response(file).await?;
        let mut n = 0u64;
        while let Some(chunk) = resp.chunk().await? {
            out.write_all(&chunk).await?;
            n += chunk.len() as u64;
        }
        out.flush().await?;
        Ok(n)
    }

    async fn view_response(&self, file: &FileRef) -> Result<Response> {
        let q = view_query(file);
        let resp = self
            .send(|legacy| Ok(self.request(Method::GET, self.api_url(&["view"], &q, legacy)?)))
            .await?;
        if !resp.status().is_success() {
            let status = resp.status().as_u16();
            let body = read_limited(resp, MAX_ERROR_READ).await;
            return Err(http_error(status, &body));
        }
        Ok(resp)
    }

    /// The `/api/view` URL for a file (or `/view` once the client has found an old server), for handing to an
    /// image loader. It doesn't carry the headers set with [`ClientBuilder::header`].
    pub fn view_url(&self, file: &FileRef) -> Url {
        let legacy = self.inner.routes.load(Ordering::SeqCst) == ROUTES_LEGACY;
        self.api_url(&["view"], &view_query(file), legacy)
            .expect("the view path has no empty or dot segments")
    }

    // --- Uploads ---

    /// Uploads an image for a LoadImage node. Returns the name the server stored it under, which can differ
    /// from `filename` when a file with that name exists and `overwrite` is off.
    pub async fn upload_image(
        &self,
        data: impl Into<Bytes>,
        filename: &str,
        opts: &UploadOptions,
    ) -> Result<FileRef> {
        self.upload(
            &["upload", "image"],
            data.into(),
            filename,
            mime_type(filename),
            opts,
            None,
        )
        .await
    }

    /// Uploads a mask and applies it to the alpha channel of `original`, an image already on the server. If
    /// that image doesn't exist the server still answers 200 but writes nothing.
    pub async fn upload_mask(
        &self,
        data: impl Into<Bytes>,
        filename: &str,
        original: &FileRef,
        opts: &UploadOptions,
    ) -> Result<FileRef> {
        let folder = if original.folder.is_empty() {
            FOLDER_INPUT
        } else {
            original.folder.as_str()
        };
        let r =
            json!({"filename": original.filename, "subfolder": original.subfolder, "type": folder});
        self.upload(
            &["upload", "mask"],
            data.into(),
            filename,
            "image/png",
            opts,
            Some(("original_ref", r.to_string())),
        )
        .await
    }

    async fn upload(
        &self,
        path: &[&str],
        data: Bytes,
        filename: &str,
        mime: &str,
        opts: &UploadOptions,
        extra: Option<(&str, String)>,
    ) -> Result<FileRef> {
        let folder = if opts.folder.is_empty() {
            FOLDER_INPUT.to_string()
        } else {
            opts.folder.clone()
        };
        let name = header_safe(filename);
        let form = || -> Result<reqwest::multipart::Form> {
            let part = reqwest::multipart::Part::stream_with_length(
                reqwest::Body::from(data.clone()),
                data.len() as u64,
            )
            .file_name(name.clone())
            .mime_str(mime)?;
            let mut f = reqwest::multipart::Form::new()
                .percent_encode_noop()
                .part("image", part)
                .text("type", folder.clone())
                .text("subfolder", opts.subfolder.clone())
                .text("overwrite", opts.overwrite.to_string());
            if let Some((k, v)) = &extra {
                f = f.text(k.to_string(), v.clone());
            }
            Ok(f)
        };
        let resp = self
            .send(|legacy| {
                Ok(self
                    .request(Method::POST, self.api_url(path, &[], legacy)?)
                    .multipart(form()?))
            })
            .await?;
        let v = read_json(resp, http_error, self.inner.max_response_size).await?;
        json::file_ref_from(v.as_object(), &folder)
            .ok_or_else(|| Error::UnexpectedResponse("upload response has no file name".into()))
    }

    // --- Server info ---

    /// Every node class the server knows, with inputs and outputs. Large on servers with many custom nodes.
    pub async fn object_info(&self) -> Result<Map<String, Value>> {
        let v = self
            .call(Method::GET, &["object_info"], &[], None, http_error)
            .await?;
        match v {
            Value::Object(m) => Ok(m),
            _ => Err(Error::UnexpectedResponse(
                "/object_info response is not an object".into(),
            )),
        }
    }

    /// One node class, or `None` if the server doesn't have it.
    pub async fn object_info_for(&self, node_class: &str) -> Result<Option<Value>> {
        let v = self
            .call(
                Method::GET,
                &["object_info", node_class],
                &[],
                None,
                http_error,
            )
            .await?;
        match v {
            Value::Object(mut m) => Ok(m.remove(node_class)),
            _ => Err(Error::UnexpectedResponse(
                "/object_info response is not a JSON object".into(),
            )),
        }
    }

    /// Versions and devices.
    pub async fn system_stats(&self) -> Result<SystemStats> {
        let v = self
            .call(Method::GET, &["system_stats"], &[], None, http_error)
            .await?;
        v.as_object().map(SystemStats::from_object).ok_or_else(|| {
            Error::UnexpectedResponse("/system_stats response is not an object".into())
        })
    }

    /// Model folder names, such as `checkpoints` and `loras`.
    pub async fn model_folders(&self) -> Result<Vec<String>> {
        self.string_list(&["models"]).await
    }

    /// Model file names in one folder.
    pub async fn models(&self, folder: &str) -> Result<Vec<String>> {
        self.string_list(&["models", folder]).await
    }

    /// The `__metadata__` block of a `.safetensors` model file, such as the training details stored in a LoRA.
    /// `filename` may include a subfolder, like `sdxl/style.safetensors`. Values are normally strings; any
    /// other value comes back as its JSON text (`42`, `null`). The server answers 404, as [`Error::Http`], for
    /// a missing file, a name that doesn't end in `.safetensors`, or a file without metadata.
    pub async fn model_metadata(
        &self,
        folder: &str,
        filename: &str,
    ) -> Result<HashMap<String, String>> {
        let v = self
            .call(
                Method::GET,
                &["view_metadata", folder],
                &[("filename", filename.to_string())],
                None,
                http_error,
            )
            .await?;
        match v {
            Value::Object(m) => Ok(m
                .into_iter()
                .map(|(k, v)| match v {
                    Value::String(s) => (k, s),
                    other => (k, other.to_string()),
                })
                .collect()),
            _ => Err(Error::UnexpectedResponse(
                "/view_metadata response is not a JSON object".into(),
            )),
        }
    }

    /// Embedding names.
    pub async fn embeddings(&self) -> Result<Vec<String>> {
        self.string_list(&["embeddings"]).await
    }

    async fn string_list(&self, path: &[&str]) -> Result<Vec<String>> {
        let v = self.call(Method::GET, path, &[], None, http_error).await?;
        match v {
            Value::Array(_) => Ok(json::strings(Some(&v))),
            _ => Err(Error::UnexpectedResponse(format!(
                "/{} response is not a JSON array",
                path.join("/")
            ))),
        }
    }

    /// Asks the server to unload models and/or free cached memory once it's idle.
    pub async fn free(&self, unload_models: bool, free_memory: bool) -> Result<()> {
        self.call(
            Method::POST,
            &["free"],
            &[],
            Some(json!({"unload_models": unload_models, "free_memory": free_memory})),
            http_error,
        )
        .await
        .map(drop)
    }

    // --- Plumbing ---

    /// The URL of `segments` under the base path. "." and ".." segments are refused: they would climb out of a
    /// proxy prefix, and URL parsers treat even their escaped forms as dot segments.
    pub(crate) fn url(&self, segments: &[&str], query: &[(&str, String)]) -> Result<Url> {
        let mut u = self.inner.base.clone();
        let mut p = u.path().trim_end_matches('/').to_string();
        for s in segments {
            if s.is_empty() || *s == "." || *s == ".." {
                return Err(Error::InvalidArgument(format!("invalid id {s:?}")));
            }
            p.push('/');
            p.push_str(&escape_segment(s));
        }
        u.set_path(&p);
        u.set_query(None);
        if !query.is_empty() {
            u.query_pairs_mut()
                .extend_pairs(query.iter().map(|(k, v)| (*k, v.as_str())));
        }
        Ok(u)
    }

    /// The URL of a core route. ComfyUI has served every route under /api since before its first tagged
    /// release, and 0.50.0 deprecates the unprefixed copies, so the prefix is used unless the server turned out
    /// to only know the old paths.
    pub(crate) fn api_url(
        &self,
        segments: &[&str],
        query: &[(&str, String)],
        legacy: bool,
    ) -> Result<Url> {
        if legacy {
            self.url(segments, query)
        } else {
            let mut s = Vec::with_capacity(segments.len() + 1);
            s.push("api");
            s.extend_from_slice(segments);
            self.url(&s, query)
        }
    }

    pub(crate) fn request(&self, method: Method, url: Url) -> RequestBuilder {
        self.inner
            .http
            .request(method, url)
            .headers(self.inner.headers.clone())
    }

    fn json_request(&self, method: Method, url: Url, body: Option<&Bytes>) -> RequestBuilder {
        let r = self.request(method, url);
        match body {
            Some(b) => r.header(CONTENT_TYPE, "application/json").body(b.clone()),
            None => r,
        }
    }

    /// Calls a core route, /api/<path> on current servers and /<path> on old ones, and decodes the JSON answer.
    pub(crate) async fn call(
        &self,
        method: Method,
        path: &[&str],
        query: &[(&str, String)],
        body: Option<Value>,
        on_error: ErrorFn,
    ) -> Result<Value> {
        let data = self.call_bytes(method, path, query, body, on_error).await?;
        parse_json(&data)
    }

    async fn call_bytes(
        &self,
        method: Method,
        path: &[&str],
        query: &[(&str, String)],
        body: Option<Value>,
        on_error: ErrorFn,
    ) -> Result<Bytes> {
        let enc = body.map(|b| Bytes::from(b.to_string()));
        let resp = self
            .send(|legacy| {
                Ok(self.json_request(
                    method.clone(),
                    self.api_url(path, query, legacy)?,
                    enc.as_ref(),
                ))
            })
            .await?;
        read_bytes(resp, on_error, self.inner.max_response_size).await
    }

    /// Calls exactly `path`, for routes that only exist under /api (the jobs API).
    pub(crate) async fn call_exact(
        &self,
        method: Method,
        path: &[&str],
        query: &[(&str, String)],
        body: Option<Value>,
        on_error: ErrorFn,
    ) -> Result<Value> {
        let enc = body.map(|b| Bytes::from(b.to_string()));
        let resp = self
            .json_request(method, self.url(path, query)?, enc.as_ref())
            .send()
            .await?;
        let data = read_bytes(resp, on_error, self.inner.max_response_size).await?;
        parse_json(&data)
    }

    /// Sends a request to a core route; `build` makes it for the old unprefixed paths when its argument is
    /// true. A 404 from an /api path, while the client doesn't know yet which paths the server uses, makes it
    /// check with /system_stats. On a server that only answers the old paths the request is sent again without
    /// the prefix, and the answer is kept for later calls.
    pub(crate) async fn send(
        &self,
        build: impl Fn(bool) -> Result<RequestBuilder>,
    ) -> Result<Response> {
        let routes = &self.inner.routes;
        let legacy = routes.load(Ordering::SeqCst) == ROUTES_LEGACY;
        let resp = build(legacy)?.send().await?;
        if legacy {
            return Ok(resp);
        }
        if resp.status().is_success() {
            let _ = routes.compare_exchange(
                ROUTES_UNKNOWN,
                ROUTES_API,
                Ordering::SeqCst,
                Ordering::SeqCst,
            );
            return Ok(resp);
        }
        if resp.status() != StatusCode::NOT_FOUND || routes.load(Ordering::SeqCst) == ROUTES_API {
            return Ok(resp);
        }
        // Finish with this response before asking anything else.
        let headers = resp.headers().clone();
        let body = read_limited(resp, MAX_ERROR_READ).await;
        if routes.load(Ordering::SeqCst) != ROUTES_LEGACY && !self.legacy_only().await {
            let mut r = http::Response::new(body);
            *r.status_mut() = StatusCode::NOT_FOUND;
            *r.headers_mut() = headers;
            return Ok(Response::from(r));
        }
        Ok(build(true)?.send().await?)
    }

    /// Whether the server answers /system_stats but not /api/system_stats. A clear answer either way is cached;
    /// anything else (an error, a 401 from a proxy, a 200 that isn't JSON) leaves the question open.
    async fn legacy_only(&self) -> bool {
        let probe = |legacy: bool| async move {
            let Ok(u) = self.api_url(&["system_stats"], &[], legacy) else {
                return 0;
            };
            let Ok(resp) = self.request(Method::GET, u).send().await else {
                return 0;
            };
            let status = resp.status();
            let body = read_limited(resp, 1 << 20).await;
            if status.is_success()
                && !matches!(serde_json::from_slice::<Value>(&body), Ok(Value::Object(_)))
            {
                return 0; // a 200 that isn't the stats object, such as a proxy login page
            }
            status.as_u16()
        };
        let routes = &self.inner.routes;
        let code = probe(false).await;
        if (200..300).contains(&code) {
            let _ = routes.compare_exchange(
                ROUTES_UNKNOWN,
                ROUTES_API,
                Ordering::SeqCst,
                Ordering::SeqCst,
            );
            return false;
        }
        if code != 404 {
            return false;
        }
        if (200..300).contains(&probe(true).await) {
            let _ = routes.compare_exchange(
                ROUTES_UNKNOWN,
                ROUTES_LEGACY,
                Ordering::SeqCst,
                Ordering::SeqCst,
            );
            return routes.load(Ordering::SeqCst) == ROUTES_LEGACY;
        }
        false
    }
}

fn view_query(f: &FileRef) -> Vec<(&'static str, String)> {
    let folder = if f.folder.is_empty() {
        FOLDER_OUTPUT.to_string()
    } else {
        f.folder.clone()
    };
    vec![
        ("filename", f.filename.clone()),
        ("subfolder", f.subfolder.clone()),
        ("type", folder),
    ]
}

/// Reads up to `max` bytes of a body, ignoring read errors.
pub(crate) async fn read_limited(mut resp: Response, max: usize) -> Vec<u8> {
    let mut buf = Vec::new();
    while buf.len() < max {
        match resp.chunk().await {
            Ok(Some(c)) => buf.extend_from_slice(&c),
            _ => break,
        }
    }
    buf.truncate(max);
    buf
}

/// Returns a 2xx body, checked to be JSON (or empty); other statuses become errors. JSON is checked whatever
/// the Content-Type says: a proxy login page served with 200 must not read as an empty queue.
async fn read_bytes(resp: Response, on_error: ErrorFn, max: usize) -> Result<Bytes> {
    let status = resp.status();
    if !status.is_success() {
        let body = read_limited(resp, MAX_ERROR_READ).await;
        return Err(on_error(status.as_u16(), &body));
    }
    let data = read_capped(resp, max).await?;
    if !data.trim_ascii().is_empty()
        && serde_json::from_slice::<serde::de::IgnoredAny>(&data).is_err()
    {
        return Err(Error::UnexpectedResponse(
            "server sent a response that is not JSON".into(),
        ));
    }
    Ok(data)
}

/// Reads a whole body, failing once it passes `max` bytes. A Content-Length over the limit fails before
/// anything is read.
pub(crate) async fn read_capped(mut resp: Response, max: usize) -> Result<Bytes> {
    let too_large = || Error::ResponseTooLarge { limit: max };
    if resp.content_length().is_some_and(|n| n > max as u64) {
        return Err(too_large());
    }
    let mut buf = Vec::new();
    while let Some(chunk) = resp.chunk().await? {
        if buf.len() + chunk.len() > max {
            return Err(too_large());
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(Bytes::from(buf))
}

/// Collects ids given as any iterator of strings.
pub(crate) fn strings(ids: impl IntoIterator<Item = impl AsRef<str>>) -> Vec<String> {
    ids.into_iter().map(|s| s.as_ref().to_string()).collect()
}

async fn read_json(resp: Response, on_error: ErrorFn, max: usize) -> Result<Value> {
    let data = read_bytes(resp, on_error, max).await?;
    parse_json(&data)
}

fn parse_json(data: &[u8]) -> Result<Value> {
    if data.trim_ascii().is_empty() {
        return Ok(Value::Null);
    }
    serde_json::from_slice(data)
        .map_err(|_| Error::UnexpectedResponse("server sent a response that is not JSON".into()))
}

/// Drops line breaks from a multipart file name; they would end the header early. reqwest escapes quotes and
/// backslashes itself.
fn header_safe(s: &str) -> String {
    s.replace(['\r', '\n'], "")
}

fn mime_type(name: &str) -> &'static str {
    let ext = name.rsplit_once('.').map(|(_, e)| e.to_ascii_lowercase());
    match ext.as_deref() {
        Some("png") => "image/png",
        Some("jpg" | "jpeg") => "image/jpeg",
        Some("webp") => "image/webp",
        Some("gif") => "image/gif",
        _ => "application/octet-stream",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base_url_checks() {
        for (bad, _why) in [
            ("ftp://example.com", "scheme"),
            ("example.com:8188", "no scheme"),
            ("user:secret@example.com", "no scheme"),
            ("http://user:secret@example.com", "userinfo"),
            ("http://example.com/?token=secret", "query"),
            ("http://example.com/#x", "fragment"),
            ("not a url", "junk"),
        ] {
            let err = Client::new(bad).unwrap_err();
            let text = err.to_string();
            assert!(matches!(err, Error::InvalidBaseUrl(_)), "{bad}: {text}");
            assert!(
                !text.contains("secret") && !text.contains("example.com"),
                "{text}"
            );
        }
        assert!(Client::new("https://example.com/comfy/").is_ok());
    }

    #[test]
    fn urls() {
        let c = Client::new("https://example.com/comfy/").unwrap();
        assert_eq!(
            c.api_url(&["history", "a b/c"], &[], false)
                .unwrap()
                .as_str(),
            "https://example.com/comfy/api/history/a%20b%2Fc"
        );
        assert_eq!(
            c.api_url(&["view"], &[("filename", "a b&.png".into())], true)
                .unwrap()
                .as_str(),
            "https://example.com/comfy/view?filename=a+b%26.png"
        );
        assert!(c.url(&[".."], &[]).is_err());
        assert!(c.url(&["."], &[]).is_err());
        assert!(c.url(&[""], &[]).is_err());
        assert_eq!(c.url(&["..."], &[]).unwrap().path(), "/comfy/...");
        let c = Client::new("http://example.com:8188").unwrap();
        assert_eq!(
            c.view_url(&FileRef::new("x.png", "")).as_str(),
            "http://example.com:8188/api/view?filename=x.png&subfolder=&type=output"
        );
    }

    #[test]
    fn origins() {
        let u = |s: &str| Url::parse(s).unwrap();
        assert!(same_origin(
            &u("http://example.com/a"),
            &u("http://EXAMPLE.com:80/b")
        ));
        assert!(!same_origin(
            &u("http://example.com"),
            &u("https://example.com")
        ));
        assert!(!same_origin(
            &u("http://example.com"),
            &u("http://example.com:8080")
        ));
        assert!(!same_origin(
            &u("http://example.com"),
            &u("http://other.example.com")
        ));
    }

    #[test]
    fn headers_are_checked() {
        let e = Client::builder("http://example.com")
            .header("X-Token", "secret\nvalue")
            .build()
            .unwrap_err();
        assert!(!e.to_string().contains("secret"));
        assert!(
            Client::builder("http://example.com")
                .header("bad header", "x")
                .build()
                .is_err()
        );
        let c = Client::builder("http://example.com")
            .client_id("abc")
            .build()
            .unwrap();
        assert_eq!(c.client_id(), "abc");
        assert!(!format!("{c:?}").contains("example.com"));
    }

    #[test]
    fn builder_debug_hides_secrets() {
        let b = Client::builder("http://u:hunter2@example.com").header("X-Key", "hunter2");
        let text = format!("{b:?}");
        assert!(!text.contains("hunter2"), "{text}");
        assert!(!text.contains("example.com"), "{text}");
        assert!(
            text.contains("X-Key") && text.contains("<redacted>"),
            "{text}"
        );
    }

    #[test]
    fn small_helpers() {
        assert_eq!(header_safe("a\"b\\c\r\n.png"), "a\"b\\c.png");
        assert_eq!(mime_type("x.JPG"), "image/jpeg");
        assert_eq!(mime_type("x"), "application/octet-stream");
    }
}
