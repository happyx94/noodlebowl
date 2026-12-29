#![allow(dead_code)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::extract::ws::{
    Message, WebSocket, WebSocketUpgrade, rejection::WebSocketUpgradeRejection,
};
use axum::extract::{Path, Query, State};
use axum::http::{Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get, post};
use serde_json::{Value, json};
use tokio::sync::mpsc;

use noodlebowl::{Client, Workflow};

/// Serves `app` on an ephemeral port in this process and returns its base URL.
pub async fn serve(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    format!("http://{addr}")
}

pub enum Out {
    Text(String),
    Binary(Vec<u8>),
    Close,
}

/// The server side of one websocket.
#[derive(Clone)]
pub struct Sock(mpsc::UnboundedSender<Out>);

impl Sock {
    pub fn text(&self, s: impl Into<String>) {
        let _ = self.0.send(Out::Text(s.into()));
    }
    pub fn binary(&self, b: Vec<u8>) {
        let _ = self.0.send(Out::Binary(b));
    }
    pub fn close(&self) {
        let _ = self.0.send(Out::Close);
    }
}

pub type OnPrompt = Arc<dyn Fn(&Fake, &str, Option<Sock>) + Send + Sync>;

#[derive(Default)]
pub struct St {
    pub pending: Vec<String>,
    pub running: String,
    pub history: HashMap<String, Value>,
    pub sockets: HashMap<String, Sock>,
    pub deleted: Vec<String>,
    pub interrupted: Vec<String>,
    /// The next n interrupts do nothing.
    pub drop_interrupts: usize,
    pub version: String,
    pub prompts: Vec<Value>,
    pub history_fail: usize,
    pub no_ws: bool,
    pub on_prompt: Option<OnPrompt>,
    /// Turns on POST /api/jobs/{id}/cancel. Off, the route 404s like on an old server.
    pub jobs_cancel: bool,
    pub jobs_cancel_status: u16,
    /// After the first jobs cancel that answers, every later one gets a 500.
    pub fail_after_cancel: bool,
    pub cancels: Vec<String>,
    pub jobs_calls: usize,
    /// A queue delete finds the prompt already started: it moves to running instead.
    pub start_on_delete: bool,
    /// Every queue delete, interrupt and jobs cancel in order.
    pub log: Vec<String>,
}

impl St {
    fn remove_pending(&mut self, id: &str) {
        self.pending.retain(|p| p != id);
    }
}

/// A small stand-in for a ComfyUI server: queue, history and a websocket per client id.
#[derive(Clone)]
pub struct Fake {
    pub url: String,
    st: Arc<Mutex<St>>,
}

impl Fake {
    pub async fn new() -> Fake {
        Self::with(|_| {}).await
    }

    pub async fn with(setup: impl FnOnce(&mut St)) -> Fake {
        let mut st = St {
            version: "0.50.0".into(),
            ..Default::default()
        };
        setup(&mut st);
        let mut f = Fake {
            url: String::new(),
            st: Arc::new(Mutex::new(st)),
        };
        let app = Router::new()
            .route("/ws", any(ws))
            .route("/api/prompt", post(prompt))
            .route("/api/queue", get(queue_get).post(queue_post))
            .route("/api/interrupt", post(interrupt))
            .route("/api/system_stats", get(stats))
            .route("/api/jobs/{*rest}", any(cancel_job))
            .route("/api/history", get(history_all))
            .route("/api/history/{id}", get(history_one))
            .with_state(f.clone());
        f.url = serve(app).await;
        f
    }

    pub fn st(&self) -> MutexGuard<'_, St> {
        self.st.lock().unwrap()
    }

    pub fn client(&self) -> Client {
        Client::new(&self.url).unwrap()
    }

    pub fn start(&self, id: &str) {
        let mut s = self.st();
        s.remove_pending(id);
        s.running = id.to_string();
    }

    pub fn finish(&self, id: &str, entry: Value) {
        let mut s = self.st();
        s.remove_pending(id);
        if s.running == id {
            s.running.clear();
        }
        s.history.insert(id.to_string(), entry);
    }

    pub fn drop_prompt(&self, id: &str) {
        let mut s = self.st();
        s.remove_pending(id);
        if s.running == id {
            s.running.clear();
        }
    }

    pub fn on_prompt(&self, f: impl Fn(&Fake, &str, Option<Sock>) + Send + Sync + 'static) {
        self.st().on_prompt = Some(Arc::new(f));
    }
}

async fn prompt(State(f): State<Fake>, body: Bytes) -> Response {
    let Ok(v) = serde_json::from_slice::<Value>(&body) else {
        return (StatusCode::BAD_REQUEST, "bad json").into_response();
    };
    let id = v["prompt_id"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| "server-id".to_string());
    let (sock, cb) = {
        let mut s = f.st();
        s.prompts.push(v.clone());
        s.pending.push(id.clone());
        let sock = s
            .sockets
            .get(v["client_id"].as_str().unwrap_or(""))
            .cloned();
        (sock, s.on_prompt.clone())
    };
    if let Some(cb) = cb {
        let f2 = f.clone();
        let id2 = id.clone();
        tokio::task::spawn_blocking(move || cb(&f2, &id2, sock));
    }
    axum::Json(json!({"prompt_id": id, "number": 1, "node_errors": {}})).into_response()
}

fn item(id: &str) -> Value {
    json!([1, id, {}, {}, []])
}

async fn queue_get(State(f): State<Fake>) -> Response {
    let s = f.st();
    let running: Vec<Value> = if s.running.is_empty() {
        vec![]
    } else {
        vec![item(&s.running)]
    };
    let pending: Vec<Value> = s.pending.iter().map(|p| item(p)).collect();
    axum::Json(json!({"queue_running": running, "queue_pending": pending})).into_response()
}

async fn queue_post(State(f): State<Fake>, body: Bytes) -> Response {
    let v: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let mut s = f.st();
    if let Some(list) = v["delete"].as_array() {
        for id in list.iter().filter_map(Value::as_str) {
            s.deleted.push(id.to_string());
            s.log.push(format!("delete:{id}"));
            if s.start_on_delete && s.pending.iter().any(|p| p == id) {
                s.running = id.to_string();
            }
            s.remove_pending(id);
        }
    }
    if v["clear"].as_bool() == Some(true) {
        s.pending.clear();
    }
    StatusCode::OK.into_response()
}

async fn interrupt(State(f): State<Fake>, body: Bytes) -> Response {
    let v: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let id = v["prompt_id"].as_str().unwrap_or("").to_string();
    let mut s = f.st();
    s.interrupted.push(id.clone());
    s.log.push(format!("interrupt:{id}"));
    if s.drop_interrupts > 0 {
        s.drop_interrupts -= 1;
        return StatusCode::OK.into_response();
    }
    if !s.running.is_empty() && (id.is_empty() || id == s.running) {
        s.running.clear();
    }
    StatusCode::OK.into_response()
}

async fn stats(State(f): State<Fake>) -> Response {
    let v = f.st().version.clone();
    axum::Json(json!({"system": {"comfyui_version": v}, "devices": []})).into_response()
}

async fn cancel_job(State(f): State<Fake>, method: Method, Path(rest): Path<String>) -> Response {
    let mut s = f.st();
    s.jobs_calls += 1;
    let id = rest.strip_suffix("/cancel").unwrap_or("");
    if !s.jobs_cancel || method != Method::POST || id.is_empty() || id.contains('/') {
        return StatusCode::NOT_FOUND.into_response();
    }
    if s.jobs_cancel_status != 0 {
        return (
            StatusCode::from_u16(s.jobs_cancel_status).unwrap(),
            "upstream hiccup",
        )
            .into_response();
    }
    s.cancels.push(id.to_string());
    s.log.push(format!("cancel:{id}"));
    let mut cancelled = false;
    if s.pending.iter().any(|p| p == id) {
        s.remove_pending(id);
        cancelled = true;
    } else if s.running == id {
        cancelled = true;
        if s.drop_interrupts > 0 {
            s.drop_interrupts -= 1;
        } else {
            s.running.clear();
        }
    }
    if s.fail_after_cancel {
        s.jobs_cancel_status = 500;
    }
    axum::Json(json!({"cancelled": cancelled})).into_response()
}

async fn history_one(State(f): State<Fake>, Path(id): Path<String>) -> Response {
    let mut s = f.st();
    if s.history_fail > 0 {
        s.history_fail -= 1;
        return (StatusCode::SERVICE_UNAVAILABLE, "upstream hiccup").into_response();
    }
    match s.history.get(&id) {
        Some(h) => axum::Json(json!({ id: h })).into_response(),
        None => axum::Json(json!({})).into_response(),
    }
}

async fn history_all(State(f): State<Fake>) -> Response {
    let s = f.st();
    axum::Json(json!(s.history)).into_response()
}

async fn ws(
    State(f): State<Fake>,
    Query(q): Query<HashMap<String, String>>,
    up: Result<WebSocketUpgrade, WebSocketUpgradeRejection>,
) -> Response {
    let no_ws = f.st().no_ws;
    let Ok(up) = up else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if no_ws {
        return StatusCode::NOT_FOUND.into_response();
    }
    let sid = q.get("clientId").cloned().unwrap_or_default();
    up.on_upgrade(move |sock| socket(f, sid, sock))
}

async fn socket(f: Fake, sid: String, mut ws: WebSocket) {
    let (tx, mut rx) = mpsc::unbounded_channel();
    let sock = Sock(tx);
    f.st().sockets.insert(sid.clone(), sock.clone());
    sock.text(json!({"type": "status", "data": {"status": {"exec_info": {"queue_remaining": 0}}, "sid": sid}}).to_string());
    loop {
        tokio::select! {
            out = rx.recv() => match out {
                Some(Out::Text(t)) => { if ws.send(Message::Text(t.into())).await.is_err() { return } }
                Some(Out::Binary(b)) => { if ws.send(Message::Binary(b.into())).await.is_err() { return } }
                Some(Out::Close) | None => { let _ = ws.send(Message::Close(None)).await; return }
            },
            msg = ws.recv() => match msg {
                Some(Ok(Message::Close(_))) | None | Some(Err(_)) => return,
                _ => {}
            },
        }
    }
}

/// Answers the paths in `routes` (path to body) and 404s the rest, logging "METHOD path" and each body.
pub type Log = Arc<Mutex<Vec<(String, Vec<u8>)>>>;

pub struct RouteServer {
    pub url: String,
    pub log: Log,
}

impl RouteServer {
    pub async fn new(routes: &[(&str, (u16, &str))]) -> RouteServer {
        let routes: HashMap<String, (u16, String)> = routes
            .iter()
            .map(|(p, (c, b))| (p.to_string(), (*c, b.to_string())))
            .collect();
        let log: Log = Arc::default();
        let l = log.clone();
        let app = Router::new().fallback(axum::routing::any(
            move |m: Method, uri: axum::http::Uri, body: Bytes| {
                let l = l.clone();
                let routes = routes.clone();
                async move {
                    l.lock()
                        .unwrap()
                        .push((format!("{m} {}", uri.path()), body.to_vec()));
                    match routes.get(uri.path()) {
                        Some((c, b)) => {
                            (StatusCode::from_u16(*c).unwrap(), b.clone()).into_response()
                        }
                        None => StatusCode::NOT_FOUND.into_response(),
                    }
                }
            },
        ));
        RouteServer {
            url: serve(app).await,
            log,
        }
    }

    pub fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.log.lock().unwrap())
            .into_iter()
            .map(|(p, _)| p)
            .collect()
    }
}

pub fn history_json(status: &str, outputs: Value) -> Value {
    json!({
        "prompt": [],
        "outputs": outputs,
        "status": {"status_str": status, "completed": status == "success", "messages": []}
    })
}

pub fn ok_outputs() -> Value {
    json!({"9": {"images": [{"filename": "out_00001_.png", "subfolder": "", "type": "output"}]}})
}

pub fn wf(s: &str) -> Workflow {
    Workflow::parse(s).unwrap()
}

pub fn save_wf() -> Workflow {
    wf(r#"{"9": {"class_type": "SaveImage", "inputs": {}}}"#)
}

pub async fn wait_for(mut cond: impl FnMut() -> bool) {
    for _ in 0..500 {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("condition not met");
}

pub fn ev(kind: &str, data: Value) -> String {
    json!({"type": kind, "data": data}).to_string()
}
