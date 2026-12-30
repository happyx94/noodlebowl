//! Tests against a real ComfyUI server. Run with:
//!
//! ```text
//! COMFYUI_URL=http://127.0.0.1:8188 cargo test --test integration -- --test-threads=1
//! ```
//!
//! Without COMFYUI_URL they are skipped; set COMFYUI_REQUIRED=1 to fail instead. The cancel tests need
//! testdata/comfyui/noodlebowl_sleep.py copied into the server's custom_nodes folder, and the model metadata
//! test needs testdata/comfyui/noodlebowl_meta.safetensors in its models/loras folder.

mod common;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use axum::Router;
use axum::body::Bytes;
use axum::http::{HeaderMap, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use serde_json::json;

use common::serve;
use noodlebowl::{
    CancellationToken, Client, Error, Event, FOLDER_INPUT, JobPage, JobStatus, JobsQuery,
    QueueOptions, RunOptions, UploadOptions, UserFileOptions, UserFilesOptions, Workflow,
};

fn it_url() -> Option<String> {
    match std::env::var("COMFYUI_URL") {
        Ok(u) if !u.is_empty() => Some(u),
        _ => {
            if std::env::var("COMFYUI_REQUIRED").as_deref() == Ok("1") {
                panic!("COMFYUI_URL not set");
            }
            eprintln!("COMFYUI_URL not set, skipping");
            None
        }
    }
}

macro_rules! client_or_skip {
    () => {
        match it_url() {
            Some(u) => Client::new(&u).unwrap(),
            None => return,
        }
    };
}

fn uuid() -> String {
    uuid::Uuid::new_v4().to_string()
}

fn tiny_png(rgba: [u8; 4]) -> Vec<u8> {
    let mut out = Vec::new();
    {
        let mut enc = png::Encoder::new(&mut out, 8, 8);
        enc.set_color(png::ColorType::Rgba);
        enc.set_depth(png::BitDepth::Eight);
        let mut w = enc.write_header().unwrap();
        w.write_image_data(&rgba.repeat(64)).unwrap();
    }
    out
}

fn first_pixel(data: &[u8]) -> [u8; 3] {
    let mut r = png::Decoder::new(std::io::Cursor::new(data))
        .read_info()
        .unwrap();
    let mut buf = vec![0; 1 << 16];
    let info = r.next_frame(&mut buf).unwrap();
    assert_eq!(info.bit_depth, png::BitDepth::Eight);
    [buf[0], buf[1], buf[2]]
}

/// Loads an input image, inverts it and saves it. Needs no models.
fn invert_workflow(input: &str, prefix: &str) -> Workflow {
    let mut w = Workflow::parse(
        r#"{
        "1": {"class_type": "LoadImage", "inputs": {"image": ""}},
        "2": {"class_type": "ImageInvert", "inputs": {"image": ["1", 0]}},
        "3": {"class_type": "SaveImage", "inputs": {"images": ["2", 0], "filename_prefix": ""}}}"#,
    )
    .unwrap();
    w.set("1", "image", input).unwrap();
    w.set("3", "filename_prefix", prefix).unwrap();
    w
}

static SEED: AtomicU64 = AtomicU64::new(0);

/// Runs the test sleep node. Each call gets a new seed so the server never serves it from cache.
fn sleep_workflow(seconds: f64) -> Workflow {
    if SEED.load(Ordering::SeqCst) == 0 {
        let now = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap();
        SEED.store(now.as_nanos() as u64 % (1 << 30) + 1, Ordering::SeqCst);
    }
    let seed = SEED.fetch_add(1, Ordering::SeqCst);
    Workflow::from_value(json!({"1": {"class_type": "NoodlebowlSleep", "inputs": {"seconds": seconds, "seed": seed}}}))
        .unwrap()
}

async fn need_sleep_node(c: &Client) {
    let info = c.object_info_for("NoodlebowlSleep").await.unwrap();
    assert!(
        info.is_some(),
        "server has no NoodlebowlSleep node (copy testdata/comfyui into custom_nodes)"
    );
}

/// Polls `cond` every 100ms until it returns true or `d` passes.
async fn wait_until<F, Fut>(d: Duration, what: &str, mut cond: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let end = Instant::now() + d;
    loop {
        if cond().await {
            return;
        }
        assert!(Instant::now() < end, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Stops whatever is still running or queued so the next test starts on an idle server.
async fn settle(c: &Client) {
    wait_until(Duration::from_secs(30), "an idle queue", || async {
        let _ = c.clear_queue().await;
        let _ = c.interrupt(None).await;
        matches!(c.queue().await, Ok(q) if q.running.is_empty() && q.pending.is_empty())
    })
    .await;
}

async fn is_running(c: &Client, id: &str) -> bool {
    matches!(c.queue().await, Ok(q) if q.is_running(id))
}

async fn job_status_is(c: &Client, id: &str, want: JobStatus) -> bool {
    matches!(c.job(id).await, Ok(Some(j)) if j.status == want)
}

fn page_has(p: &JobPage, id: &str) -> bool {
    p.jobs.iter().any(|j| j.id == id)
}

/// Interrupts `id` from outside the run, again and again while the server lists it as running: one interrupt
/// sent right as a prompt starts can be dropped.
fn interrupt_elsewhere(c: Client, id: String) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let end = Instant::now() + Duration::from_secs(60);
        let mut seen = false;
        while Instant::now() < end {
            match c.queue().await {
                Ok(q) if q.is_running(&id) => {
                    seen = true;
                    let _ = c.interrupt(Some(id.as_str())).await;
                }
                Ok(q) if seen && !q.contains(&id) => return,
                _ => {}
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
}

async fn interrupted_in_history(c: &Client, id: &str) -> bool {
    match c.history_for(id).await {
        Ok(Some(h)) => h
            .messages()
            .iter()
            .any(|m| m.event == "execution_interrupted"),
        _ => false,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn upload_run_download() {
    let c = client_or_skip!();
    let st = c.system_stats().await.unwrap();
    assert!(!st.comfyui_version.is_empty());
    assert!(c.object_info_for("SaveImage").await.unwrap().is_some());

    let r = c
        .upload_image(
            tiny_png([255, 0, 0, 255]),
            "noodlebowl-red.png",
            &UploadOptions::new().overwrite(true),
        )
        .await
        .unwrap();
    assert_eq!(r.folder, FOLDER_INPUT);

    let seen = Arc::new(Mutex::new(Vec::new()));
    let s2 = seen.clone();
    let w = invert_workflow(&r.input_path(), &format!("noodlebowl_it_{}", &uuid()[..8]));
    let h = c
        .run(
            &w,
            RunOptions::new().on_event(move |e| {
                s2.lock().unwrap().push(e.clone());
                Ok(())
            }),
        )
        .await
        .unwrap();
    assert!(h.succeeded());
    {
        let seen = seen.lock().unwrap();
        assert!(
            seen.iter()
                .any(|e| matches!(e, Event::Executed { node_id, .. } if node_id == "3")),
            "{seen:?}"
        );
        assert!(
            seen.iter()
                .any(|e| matches!(e, Event::ExecutionSuccess { .. }))
        );
    }

    let files = h.files_of_kind("images");
    assert!(!files.is_empty(), "{:?}", h.outputs());
    let data = c.view(&files[0].file).await.unwrap();
    assert_eq!(first_pixel(&data), [0, 255, 255], "pixel not inverted");
    let mut buf = Vec::new();
    assert_eq!(
        c.download(&files[0].file, &mut buf).await.unwrap(),
        data.len() as u64
    );

    let recent = c.history(Some(5), None).await.unwrap();
    assert!(
        recent.iter().any(|e| e.prompt_id == h.prompt_id),
        "run missing from recent history"
    );
    c.queue().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn events_stream() {
    let c = client_or_skip!();
    let r = c
        .upload_image(
            tiny_png([0, 255, 0, 255]),
            "noodlebowl-green.png",
            &UploadOptions::new().overwrite(true),
        )
        .await
        .unwrap();
    let mut s = c.events().await.unwrap();
    let mut queued: Option<String> = None;
    let res = tokio::time::timeout(Duration::from_secs(120), async {
        loop {
            let e = s.next().await.unwrap().expect("socket closed");
            if matches!(e, Event::Status { .. }) && queued.is_none() {
                // A fresh prefix so the server doesn't reuse a cached result.
                let w =
                    invert_workflow(&r.input_path(), &format!("noodlebowl_ev_{}", &uuid()[..8]));
                queued = Some(
                    c.queue_prompt(&w, &QueueOptions::new())
                        .await
                        .unwrap()
                        .prompt_id,
                );
            }
            if let Event::ExecutionSuccess { prompt_id } = &e {
                if queued.is_some() && prompt_id == &queued {
                    return;
                }
            }
        }
    })
    .await;
    s.close().await;
    res.unwrap();
}

// Closing the stream while a next() was waiting on an idle socket finishes quickly, and next() after close
// reports the stream as closed.
#[tokio::test(flavor = "multi_thread")]
async fn events_close_while_waiting() {
    let c = client_or_skip!();
    let mut s = c.events().await.unwrap();
    // The server sends a status right after connecting; after that an idle socket stays quiet.
    let first = tokio::time::timeout(Duration::from_secs(10), s.next())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(first, Some(Event::Status { .. })), "{first:?}");
    let stop = CancellationToken::new();
    let stop2 = stop.clone();
    let task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = stop2.cancelled() => break,
                r = s.next() => {
                    r.unwrap().expect("socket closed");
                }
            }
        }
        // Most likely the dropped next() was waiting for an event.
        s.close().await;
        let after = s.next().await;
        s.close().await;
        after
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    stop.cancel();
    let after = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("close still blocked 5s after the cancel")
        .unwrap();
    assert!(matches!(after, Err(Error::StreamClosed)), "{after:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn bad_workflow_rejected() {
    let c = client_or_skip!();
    let w = Workflow::parse(
        r#"{"1": {"class_type": "SaveImage", "inputs": {"filename_prefix": "x"}}}"#,
    )
    .unwrap();
    let err = c.queue_prompt(&w, &QueueOptions::new()).await.unwrap_err();
    let Error::PromptRejected(p) = &err else {
        panic!("{err:?}")
    };
    assert_eq!(p.status, 400);
    assert!(p.node_errors.contains_key("1"), "{:?}", p.node_errors);
}

// Cancelling a run while its prompt runs stops the prompt on the server, not just the call.
#[tokio::test(flavor = "multi_thread")]
async fn run_cancel_interrupts_running() {
    let c = client_or_skip!();
    need_sleep_node(&c).await;
    settle(&c).await;
    let id = uuid();
    let token = CancellationToken::new();
    let t2 = token.clone();
    let at: Arc<Mutex<Option<Instant>>> = Arc::default();
    let at2 = at.clone();
    let err = c
        .run(
            &sleep_workflow(120.0),
            RunOptions::new()
                .prompt_id(&id)
                .cancel(token)
                .on_event(move |e| {
                    if matches!(e, Event::Executing { node_id: Some(n), .. } if n == "1") {
                        at2.lock().unwrap().get_or_insert_with(Instant::now);
                        t2.cancel();
                    }
                    Ok(())
                }),
        )
        .await
        .unwrap_err();
    let at = at.lock().unwrap().expect("node never started");
    assert!(matches!(err, Error::Cancelled), "{err:?}");
    assert!(
        at.elapsed() < Duration::from_secs(15),
        "took {:?} to return",
        at.elapsed()
    );
    wait_until(
        Duration::from_secs(20),
        "the prompt to leave the queue",
        || async { matches!(c.queue().await, Ok(q) if !q.contains(&id)) },
    )
    .await;
    wait_until(
        Duration::from_secs(20),
        "an interrupted history entry",
        || interrupted_in_history(&c, &id),
    )
    .await;
    settle(&c).await;
}

// A run cancelled while its prompt waits behind another one leaves the queue, and the other prompt keeps
// running.
#[tokio::test(flavor = "multi_thread")]
async fn run_cancel_while_pending() {
    let c = client_or_skip!();
    need_sleep_node(&c).await;
    settle(&c).await;
    let blocker = c
        .queue_prompt(&sleep_workflow(120.0), &QueueOptions::new())
        .await
        .unwrap()
        .prompt_id;
    wait_until(Duration::from_secs(30), "the blocker to start", || {
        is_running(&c, &blocker)
    })
    .await;
    let id = uuid();
    let token = CancellationToken::new();
    let t2 = token.clone();
    let c2 = c.clone();
    let id2 = id.clone();
    tokio::spawn(async move {
        wait_until(
            Duration::from_secs(30),
            "the prompt to be queued",
            || async { matches!(c2.queue().await, Ok(q) if q.is_pending(&id2)) },
        )
        .await;
        t2.cancel();
    });
    let err = c
        .run(
            &sleep_workflow(1.0),
            RunOptions::new().prompt_id(&id).cancel(token),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Cancelled), "{err:?}");
    // A wrong interrupt takes a moment to show.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let q = c.queue().await.unwrap();
    assert!(!q.contains(&id), "cancelled prompt still queued");
    assert!(q.is_running(&blocker), "cleanup stopped the other prompt");
    assert!(c.history_for(&blocker).await.unwrap().is_none());
    assert!(c.history_for(&id).await.unwrap().is_none());

    // Plain delete_from_queue on a pending prompt.
    let p2 = c
        .queue_prompt(&sleep_workflow(1.0), &QueueOptions::new())
        .await
        .unwrap()
        .prompt_id;
    c.delete_from_queue([p2.as_str()]).await.unwrap();
    let q = c.queue().await.unwrap();
    assert!(
        !q.contains(&p2) && q.is_running(&blocker),
        "after delete_from_queue: {q:?}"
    );

    // A targeted interrupt for a prompt that isn't running leaves the one that is alone.
    c.interrupt(Some(p2.as_str())).await.unwrap();
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(
        is_running(&c, &blocker).await,
        "targeted interrupt hit the wrong prompt"
    );
    assert!(c.history_for(&blocker).await.unwrap().is_none());
    c.interrupt(Some(blocker.as_str())).await.unwrap();
    wait_until(
        Duration::from_secs(20),
        "the blocker to be interrupted",
        || interrupted_in_history(&c, &blocker),
    )
    .await;
    settle(&c).await;
}

// An on_event error ends the run with that error and stops the prompt the same way a cancel does.
#[tokio::test(flavor = "multi_thread")]
async fn run_on_event_error_interrupts() {
    let c = client_or_skip!();
    need_sleep_node(&c).await;
    settle(&c).await;
    let id = uuid();
    let w = sleep_workflow(120.0);
    let run = c.run(
        &w,
        RunOptions::new().prompt_id(&id).on_event(|e| {
            if matches!(e, Event::Executing { node_id: Some(n), .. } if n == "1") {
                return Err("stop here".into());
            }
            Ok(())
        }),
    );
    let err = tokio::time::timeout(Duration::from_secs(120), run)
        .await
        .unwrap()
        .unwrap_err();
    let Error::Callback(cause) = &err else {
        panic!("{err:?}")
    };
    assert_eq!(cause.to_string(), "stop here");
    wait_until(
        Duration::from_secs(20),
        "the prompt to leave the queue",
        || async { matches!(c.queue().await, Ok(q) if !q.contains(&id)) },
    )
    .await;
    wait_until(
        Duration::from_secs(20),
        "an interrupted history entry",
        || interrupted_in_history(&c, &id),
    )
    .await;
    settle(&c).await;
}

/// Interrupts the run's prompt from outside and checks the run reports it. `polling` runs it behind the proxy,
/// so it has no websocket.
async fn interrupted_elsewhere(polling: bool) {
    let Some(url) = it_url() else { return };
    let base = Client::new(&url).unwrap();
    need_sleep_node(&base).await;
    settle(&base).await;
    let p = Proxy::new(&url, |_| {}).await;
    let c = if polling { p.client() } else { base.clone() };
    let id = uuid();
    let bg = interrupt_elsewhere(base.clone(), id.clone());
    let events = Arc::new(AtomicU64::new(0));
    let e2 = events.clone();
    let start = Instant::now();
    let w = sleep_workflow(120.0);
    let run = c.run(
        &w,
        RunOptions::new()
            .prompt_id(&id)
            .poll_interval(Duration::from_millis(500))
            .on_event(move |_| {
                e2.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }),
    );
    let err = tokio::time::timeout(Duration::from_secs(120), run)
        .await
        .unwrap()
        .unwrap_err();
    bg.abort();
    let Error::ExecutionInterrupted { prompt_id, .. } = &err else {
        panic!("{err:?}")
    };
    assert_eq!(prompt_id, &id);
    assert!(
        start.elapsed() < Duration::from_secs(60),
        "took {:?} to notice the interrupt",
        start.elapsed()
    );
    let events = events.load(Ordering::SeqCst);
    if polling {
        check_polled(&p, events);
    } else {
        assert!(events > 0, "no websocket events");
    }
    settle(&base).await;
}

// Someone else interrupts the prompt: the run hears it on the websocket and returns ExecutionInterrupted.
#[tokio::test(flavor = "multi_thread")]
async fn run_interrupted_elsewhere() {
    interrupted_elsewhere(false).await;
}

// Cancelling at any point, including while the queue request is in flight, doesn't leave the prompt queued or
// let it run on after the run returned.
#[tokio::test(flavor = "multi_thread")]
async fn run_cancel_any_time() {
    let c = client_or_skip!();
    need_sleep_node(&c).await;
    settle(&c).await;
    let mut delays: Vec<u64> = (0..=10).chain((15..=45).step_by(5)).collect();
    delays.extend([60, 80, 100, 150, 200, 300]);
    let mut reached = 0;
    for &ms in &delays {
        let id = uuid();
        let token = CancellationToken::new();
        let t2 = token.clone();
        let timer = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(ms)).await;
            t2.cancel();
        });
        let w = sleep_workflow(60.0);
        let run = c.run(&w, RunOptions::new().prompt_id(&id).cancel(token));
        let r = tokio::time::timeout(Duration::from_secs(60), run)
            .await
            .unwrap();
        timer.abort();
        let err = r.unwrap_err();
        assert!(matches!(err, Error::Cancelled), "delay {ms}ms: {err:?}");
        // Give a late queue request time to land, then make sure nothing of ours is left.
        tokio::time::sleep(Duration::from_secs(1)).await;
        let q = c.queue().await.unwrap();
        assert!(
            !q.contains(&id),
            "delay {ms}ms: prompt left behind in the queue"
        );
        if c.history_for(&id).await.unwrap().is_some() {
            assert!(
                interrupted_in_history(&c, &id).await,
                "delay {ms}ms: prompt finished without being interrupted"
            );
            reached += 1;
        }
    }
    eprintln!(
        "{reached} of {} cancelled runs reached the server",
        delays.len()
    );
    assert!(
        reached > 0,
        "no cancelled run reached the server, so this test checked nothing"
    );
    settle(&c).await;
}

// --- a proxy in front of the real server, for the tests that need to step into the traffic ---

#[derive(Default)]
struct ProxyState {
    /// Answer jobs cancel calls with 404, like a server older than 0.26.0.
    jobs_404: bool,
    /// Hold POST /api/prompt and cancel this token instead of forwarding it.
    hold_prompt: Option<CancellationToken>,
    /// Cancel this token at the given point around POST /api/prompt.
    cancel_at_prompt: Option<(At, CancellationToken)>,
    held: Option<(Bytes, HeaderMap)>,
    delivered: bool,
    late_status: u16,
    /// Cleanup's requests in order, plus "late prompt" where the held request landed.
    log: Vec<String>,
    ws_refused: usize,
    history_polls: usize,
}

/// Where the proxy cancels a run around its queue request.
#[derive(Clone, Copy, Debug, PartialEq)]
enum At {
    /// Before the request reaches the server.
    Before,
    /// After the server got it, with the answer lost on the way back.
    Lost,
    /// After the answer came back.
    After,
}

#[derive(Clone)]
struct Proxy {
    url: String,
    st: Arc<Mutex<ProxyState>>,
}

impl Proxy {
    async fn new(upstream: &str, setup: impl FnOnce(&mut ProxyState)) -> Proxy {
        let mut st = ProxyState::default();
        setup(&mut st);
        let st = Arc::new(Mutex::new(st));
        let http = reqwest::Client::new();
        let upstream = upstream.trim_end_matches('/').to_string();
        let s2 = st.clone();
        let app = Router::new().fallback(any(
            move |m: Method, uri: Uri, h: HeaderMap, body: Bytes| {
                let st = s2.clone();
                let http = http.clone();
                let upstream = upstream.clone();
                async move { proxy(st, http, upstream, m, uri, h, body).await }
            },
        ));
        Proxy {
            url: serve(app).await,
            st,
        }
    }

    fn client(&self) -> Client {
        Client::new(&self.url).unwrap()
    }
}

async fn forward(
    http: &reqwest::Client,
    upstream: &str,
    m: &Method,
    uri: &Uri,
    h: &HeaderMap,
    body: Bytes,
) -> Result<(u16, String, Bytes), reqwest::Error> {
    let pq = uri.path_and_query().map(|p| p.as_str()).unwrap_or("/");
    let mut req = http
        .request(m.clone(), format!("{upstream}{pq}"))
        .body(body);
    if let Some(ct) = h.get("content-type") {
        req = req.header("content-type", ct);
    }
    let resp = req.send().await?;
    let status = resp.status().as_u16();
    let ct = resp
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/octet-stream")
        .to_string();
    Ok((status, ct, resp.bytes().await?))
}

async fn proxy(
    st: Arc<Mutex<ProxyState>>,
    http: reqwest::Client,
    upstream: String,
    m: Method,
    uri: Uri,
    h: HeaderMap,
    body: Bytes,
) -> Response {
    let path = uri.path().to_string();
    if path == "/ws" {
        // The proxy doesn't pass websockets through, so runs behind it poll.
        st.lock().unwrap().ws_refused += 1;
        return StatusCode::NOT_FOUND.into_response();
    }
    if path.starts_with("/api/history/") {
        st.lock().unwrap().history_polls += 1;
    }
    if m == Method::POST && path == "/api/prompt" {
        let at = st.lock().unwrap().cancel_at_prompt.take();
        if let Some((at, token)) = at {
            let answer = match at {
                At::Before => None,
                _ => forward(&http, &upstream, &m, &uri, &h, body).await.ok(),
            };
            token.cancel();
            if let (At::After, Some((status, ct, b))) = (at, answer) {
                return (
                    StatusCode::from_u16(status).unwrap(),
                    [("content-type", ct)],
                    b,
                )
                    .into_response();
            }
            tokio::time::sleep(Duration::from_secs(300)).await;
            return StatusCode::GATEWAY_TIMEOUT.into_response();
        }
        let hold = st.lock().unwrap().hold_prompt.take();
        if let Some(token) = hold {
            st.lock().unwrap().held = Some((body, h));
            token.cancel();
            // The client gave up on this request; it never gets an answer.
            tokio::time::sleep(Duration::from_secs(300)).await;
            return StatusCode::GATEWAY_TIMEOUT.into_response();
        }
    }
    let jobs_cancel = path.starts_with("/api/jobs/") && path.ends_with("/cancel");
    if jobs_cancel && st.lock().unwrap().jobs_404 {
        return StatusCode::NOT_FOUND.into_response();
    }
    let watched = path == "/api/queue" || path == "/api/interrupt" || jobs_cancel;
    let r = forward(&http, &upstream, &m, &uri, &h, body).await;
    if watched {
        let entry = if jobs_cancel {
            "POST /api/jobs/ID/cancel".to_string()
        } else {
            format!("{m} {path}")
        };
        let first_pass_done = jobs_cancel || (m == Method::GET && path == "/api/queue");
        let held = {
            let mut s = st.lock().unwrap();
            s.log.push(entry);
            if first_pass_done && s.held.is_some() && !s.delivered {
                s.delivered = true;
                s.held.clone()
            } else {
                None
            }
        };
        if let Some((hb, hh)) = held {
            // Cleanup's first pass is done. Land the held request now, before cleanup gets this answer, so it's
            // on the server when the second pass starts.
            let uri: Uri = "/api/prompt".parse().unwrap();
            let status = match forward(&http, &upstream, &Method::POST, &uri, &hh, hb).await {
                Ok((s, _, _)) => s,
                Err(_) => 0,
            };
            let mut s = st.lock().unwrap();
            s.late_status = status;
            s.log.push("late prompt".into());
        }
    }
    match r {
        Ok((status, ct, b)) => (
            StatusCode::from_u16(status).unwrap(),
            [("content-type", ct)],
            b,
        )
            .into_response(),
        Err(_) => StatusCode::BAD_GATEWAY.into_response(),
    }
}

// A queue request that reaches the server after cleanup's first pass is still taken off the queue by the
// second pass: it never runs, no interrupt goes out, and the prompt in front of it keeps running. With the
// jobs API each pass is one cancel call; the old calls are a delete and a queue check.
async fn late_queue_request(legacy: bool, want: &[&str]) {
    let Some(url) = it_url() else { return };
    let base = Client::new(&url).unwrap();
    need_sleep_node(&base).await;
    settle(&base).await;
    let blocker = base
        .queue_prompt(&sleep_workflow(120.0), &QueueOptions::new())
        .await
        .unwrap()
        .prompt_id;
    wait_until(Duration::from_secs(30), "the blocker to start", || {
        is_running(&base, &blocker)
    })
    .await;

    let p = Proxy::new(&url, |s| s.jobs_404 = legacy).await;
    let c = p.client();
    if legacy {
        // A 404 from the jobs cancel call for a UUID switches the client to the old calls for good.
        assert!(!c.cancel_prompt(&uuid()).await.unwrap());
    }
    let token = CancellationToken::new();
    {
        let mut s = p.st.lock().unwrap();
        s.log.clear();
        s.hold_prompt = Some(token.clone());
    }
    let id = uuid();
    let err = tokio::time::timeout(
        Duration::from_secs(60),
        c.run(
            &sleep_workflow(1.0),
            RunOptions::new().prompt_id(&id).cancel(token),
        ),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert!(matches!(err, Error::Cancelled), "{err:?}");
    let (log, delivered, status) = {
        let s = p.st.lock().unwrap();
        (s.log.clone(), s.delivered, s.late_status)
    };
    assert!(
        delivered && status == 200,
        "held queue request not accepted by the server (status {status}), so this test checked nothing; log {log:?}"
    );
    // One pass, the late request, then the second pass. Nothing else, and in particular no interrupt.
    assert_eq!(log, want);

    // A wrong interrupt or a late start takes a moment to show.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let q = base.queue().await.unwrap();
    assert!(!q.contains(&id), "late prompt {id} left in the queue");
    assert!(q.is_running(&blocker), "cleanup stopped the other prompt");
    assert!(base.history_for(&blocker).await.unwrap().is_none());
    assert!(
        base.history_for(&id).await.unwrap().is_none(),
        "late prompt ran anyway"
    );
    settle(&base).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn run_late_queue_request_jobs_api() {
    late_queue_request(
        false,
        &[
            "POST /api/jobs/ID/cancel",
            "late prompt",
            "POST /api/jobs/ID/cancel",
            "GET /api/queue",
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn run_late_queue_request_old_calls() {
    late_queue_request(
        true,
        &[
            "POST /api/queue",
            "GET /api/queue",
            "late prompt",
            "POST /api/queue",
            "GET /api/queue",
        ],
    )
    .await;
}

/// Cancels a run at `at` around its queue request, including when the server got the prompt but the answer
/// never came back, and checks the prompt isn't left queued or running on.
async fn cancel_during_queue_request(at: At) {
    let Some(url) = it_url() else { return };
    let base = Client::new(&url).unwrap();
    need_sleep_node(&base).await;
    settle(&base).await;
    let token = CancellationToken::new();
    let t2 = token.clone();
    let p = Proxy::new(&url, move |s| s.cancel_at_prompt = Some((at, t2))).await;
    let id = uuid();
    let w = sleep_workflow(60.0);
    let pc = p.client();
    let run = pc.run(&w, RunOptions::new().prompt_id(&id).cancel(token));
    let err = tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .unwrap()
        .unwrap_err();
    assert!(matches!(err, Error::Cancelled), "{at:?}: {err:?}");
    assert!(
        p.st.lock().unwrap().cancel_at_prompt.is_none(),
        "the queue request never reached the proxy"
    );
    wait_until(
        Duration::from_secs(20),
        "the prompt to be gone from the queue",
        || async { matches!(base.queue().await, Ok(q) if !q.contains(&id)) },
    )
    .await;
    let h = base.history_for(&id).await.unwrap();
    if at == At::Before {
        assert!(
            h.is_none(),
            "prompt reached the server though the request was never sent"
        );
    }
    if h.is_some() {
        assert!(
            interrupted_in_history(&base, &id).await,
            "{at:?}: prompt finished without being interrupted"
        );
    }
    settle(&base).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn run_cancel_before_queue_request() {
    cancel_during_queue_request(At::Before).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn run_cancel_queue_answer_lost() {
    cancel_during_queue_request(At::Lost).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn run_cancel_after_queue_answer() {
    cancel_during_queue_request(At::After).await;
}

fn check_polled(p: &Proxy, events: u64) {
    assert!(
        p.st.lock().unwrap().ws_refused >= 1,
        "the run never tried the websocket, so this didn't test polling"
    );
    assert_eq!(events, 0, "got websocket events with the socket refused");
}

#[tokio::test(flavor = "multi_thread")]
async fn polling_run_completes() {
    let Some(url) = it_url() else { return };
    let base = Client::new(&url).unwrap();
    let r = base
        .upload_image(
            tiny_png([0, 0, 255, 255]),
            "noodlebowl-blue.png",
            &UploadOptions::new().overwrite(true),
        )
        .await
        .unwrap();
    let p = Proxy::new(&url, |_| {}).await;
    let w = invert_workflow(
        &r.input_path(),
        &format!("noodlebowl_poll_{}", &uuid()[..8]),
    );
    let h = tokio::time::timeout(
        Duration::from_secs(120),
        p.client().run(&w, RunOptions::new()),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(h.succeeded());
    {
        let s = p.st.lock().unwrap();
        assert!(
            s.ws_refused >= 1 && s.history_polls >= 1,
            "the run didn't poll"
        );
    }
    let data = base.view(&h.files_of_kind("images")[0].file).await.unwrap();
    assert_eq!(first_pixel(&data), [255, 255, 0]);
}

#[tokio::test(flavor = "multi_thread")]
async fn polling_run_cancel_interrupts_running() {
    let Some(url) = it_url() else { return };
    let base = Client::new(&url).unwrap();
    need_sleep_node(&base).await;
    settle(&base).await;
    let p = Proxy::new(&url, |_| {}).await;
    let id = uuid();
    let token = CancellationToken::new();
    let t2 = token.clone();
    let (b2, id2) = (base.clone(), id.clone());
    tokio::spawn(async move {
        wait_until(Duration::from_secs(30), "the prompt to start", || {
            is_running(&b2, &id2)
        })
        .await;
        t2.cancel();
    });
    let err = p
        .client()
        .run(
            &sleep_workflow(120.0),
            RunOptions::new().prompt_id(&id).cancel(token),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Cancelled), "{err:?}");
    wait_until(
        Duration::from_secs(20),
        "an interrupted history entry",
        || interrupted_in_history(&base, &id),
    )
    .await;
    settle(&base).await;
}

// A polling run cancelled while its prompt waits behind another one leaves the queue, and the other prompt keeps
// running.
#[tokio::test(flavor = "multi_thread")]
async fn polling_run_cancel_while_pending() {
    let Some(url) = it_url() else { return };
    let base = Client::new(&url).unwrap();
    need_sleep_node(&base).await;
    settle(&base).await;
    let p = Proxy::new(&url, |_| {}).await;
    let blocker = base
        .queue_prompt(&sleep_workflow(120.0), &QueueOptions::new())
        .await
        .unwrap()
        .prompt_id;
    wait_until(Duration::from_secs(30), "the blocker to start", || {
        is_running(&base, &blocker)
    })
    .await;
    let id = uuid();
    let token = CancellationToken::new();
    let t2 = token.clone();
    let (b2, id2) = (base.clone(), id.clone());
    tokio::spawn(async move {
        wait_until(
            Duration::from_secs(30),
            "the prompt to be queued",
            || async { matches!(b2.queue().await, Ok(q) if q.is_pending(&id2)) },
        )
        .await;
        t2.cancel();
    });
    let events = Arc::new(AtomicU64::new(0));
    let e2 = events.clone();
    let w = sleep_workflow(1.0);
    let pc = p.client();
    let run = pc.run(
        &w,
        RunOptions::new()
            .prompt_id(&id)
            .cancel(token)
            .on_event(move |_| {
                e2.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }),
    );
    let err = tokio::time::timeout(Duration::from_secs(120), run)
        .await
        .unwrap()
        .unwrap_err();
    assert!(matches!(err, Error::Cancelled), "{err:?}");
    check_polled(&p, events.load(Ordering::SeqCst));
    // A wrong interrupt takes a moment to show.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let q = base.queue().await.unwrap();
    assert!(!q.contains(&id), "cancelled prompt still queued");
    assert!(q.is_running(&blocker), "cleanup stopped the other prompt");
    assert!(base.history_for(&blocker).await.unwrap().is_none());
    assert!(
        base.history_for(&id).await.unwrap().is_none(),
        "cancelled prompt ran anyway"
    );
    settle(&base).await;
}

// Someone else interrupts the prompt: a polling run sees it in history and returns ExecutionInterrupted.
#[tokio::test(flavor = "multi_thread")]
async fn polling_run_interrupted_elsewhere() {
    interrupted_elsewhere(true).await;
}

async fn cancel_prompt_case(legacy: bool) {
    let Some(url) = it_url() else { return };
    let base = Client::new(&url).unwrap();
    need_sleep_node(&base).await;
    settle(&base).await;
    let p = Proxy::new(&url, |s| s.jobs_404 = legacy).await;
    let c = p.client();
    let running = base
        .queue_prompt(&sleep_workflow(120.0), &QueueOptions::new())
        .await
        .unwrap()
        .prompt_id;
    wait_until(Duration::from_secs(30), "the prompt to start", || {
        is_running(&base, &running)
    })
    .await;
    let pending = base
        .queue_prompt(&sleep_workflow(120.0), &QueueOptions::new())
        .await
        .unwrap()
        .prompt_id;
    assert!(c.cancel_prompt(&pending).await.unwrap());
    let q = base.queue().await.unwrap();
    assert!(!q.contains(&pending));
    assert!(
        q.is_running(&running),
        "cancelling the pending prompt stopped the running one"
    );
    assert!(c.cancel_prompt(&running).await.unwrap());
    assert!(
        !is_running(&base, &running).await,
        "cancel_prompt returned while the prompt still ran"
    );
    wait_until(
        Duration::from_secs(20),
        "an interrupted history entry",
        || interrupted_in_history(&base, &running),
    )
    .await;
    // Finished and unknown ids have nothing to cancel.
    assert!(!c.cancel_prompt(&running).await.unwrap());
    assert!(!c.cancel_prompt(&uuid()).await.unwrap());
    assert!(
        base.history_for(&pending).await.unwrap().is_none(),
        "cancelled pending prompt ran anyway"
    );

    // Right as it starts, when a single interrupt can be dropped.
    let fresh = base
        .queue_prompt(&sleep_workflow(60.0), &QueueOptions::new())
        .await
        .unwrap()
        .prompt_id;
    let end = Instant::now() + Duration::from_secs(30);
    while !is_running(&base, &fresh).await {
        assert!(Instant::now() < end, "the fresh prompt never started");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(c.cancel_prompt(&fresh).await.unwrap());
    assert!(
        !is_running(&base, &fresh).await,
        "cancel_prompt returned while the fresh prompt still ran"
    );
    wait_until(
        Duration::from_secs(20),
        "an interrupted history entry",
        || interrupted_in_history(&base, &fresh),
    )
    .await;
    let log = p.st.lock().unwrap().log.clone();
    let used_jobs = log.iter().any(|l| l == "POST /api/jobs/ID/cancel");
    let used_old = log.iter().any(|l| l == "POST /api/interrupt");
    assert_eq!((used_jobs, used_old), (!legacy, legacy), "{log:?}");
    settle(&base).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_prompt_jobs_api() {
    cancel_prompt_case(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_prompt_old_calls() {
    cancel_prompt_case(true).await;
}

// A running prompt and three pending ones: cancel the running one and two pending ones, leave the third. The
// result lists exactly the ids that were cancelled, in the order given.
async fn cancel_prompts_case(legacy: bool) {
    let Some(url) = it_url() else { return };
    let base = Client::new(&url).unwrap();
    need_sleep_node(&base).await;
    settle(&base).await;
    let p = Proxy::new(&url, |s| s.jobs_404 = legacy).await;
    let c = p.client();
    let mut ids = Vec::new();
    for secs in [120.0, 1.0, 1.0, 1.0] {
        ids.push(
            base.queue_prompt(&sleep_workflow(secs), &QueueOptions::new())
                .await
                .unwrap()
                .prompt_id,
        );
    }
    wait_until(Duration::from_secs(30), "the first prompt to start", || {
        is_running(&base, &ids[0])
    })
    .await;
    let gone = uuid();
    let got = c
        .cancel_prompts([
            ids[0].as_str(),
            ids[2].as_str(),
            gone.as_str(),
            ids[1].as_str(),
        ])
        .await
        .unwrap();
    assert_eq!(got, [ids[0].clone(), ids[2].clone(), ids[1].clone()]);
    let q = base.queue().await.unwrap();
    assert!(
        !q.contains(&ids[0]) && !q.contains(&ids[1]) && !q.contains(&ids[2]),
        "a cancelled prompt is still queued or running: {q:?}"
    );
    wait_until(
        Duration::from_secs(20),
        "an interrupted history entry",
        || interrupted_in_history(&base, &ids[0]),
    )
    .await;
    // The one left runs to the end.
    let left = ids[3].clone();
    wait_until(
        Duration::from_secs(60),
        "the remaining prompt to finish",
        || async { matches!(base.history_for(&left).await, Ok(Some(h)) if h.succeeded()) },
    )
    .await;
    assert!(base.history_for(&ids[1]).await.unwrap().is_none());
    assert!(base.history_for(&ids[2]).await.unwrap().is_none());
    // Finished and unknown ids have nothing to cancel.
    assert!(
        c.cancel_prompts([ids[0].as_str(), gone.as_str()])
            .await
            .unwrap()
            .is_empty()
    );
    let log = p.st.lock().unwrap().log.clone();
    let used_jobs = log.iter().any(|l| l == "POST /api/jobs/ID/cancel");
    let used_old = log.iter().any(|l| l == "POST /api/interrupt");
    assert_eq!((used_jobs, used_old), (!legacy, legacy), "{log:?}");
    settle(&base).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_prompts_jobs_api() {
    cancel_prompts_case(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_prompts_old_calls() {
    cancel_prompts_case(true).await;
}

// A job shows up as in progress, then completed with its outputs. A job behind it shows up as pending.
#[tokio::test(flavor = "multi_thread")]
async fn jobs_lifecycle() {
    let c = client_or_skip!();
    need_sleep_node(&c).await;
    settle(&c).await;
    let r = c
        .upload_image(
            tiny_png([0, 0, 255, 255]),
            "noodlebowl-blue.png",
            &UploadOptions::new().overwrite(true),
        )
        .await
        .unwrap();

    // The sleep job holds the queue long enough to see the second one wait behind it.
    let sleeper = c
        .queue_prompt(&sleep_workflow(12.0), &QueueOptions::new())
        .await
        .unwrap()
        .prompt_id;
    wait_until(Duration::from_secs(30), "the sleep job to run", || {
        job_status_is(&c, &sleeper, JobStatus::InProgress)
    })
    .await;
    let wf = format!("noodlebowl-it-{}", uuid());
    let mut extra = serde_json::Map::new();
    extra.insert(
        "extra_pnginfo".into(),
        json!({"workflow": {"id": wf.clone()}}),
    );
    let id = uuid();
    let w = invert_workflow(
        &r.input_path(),
        &format!("noodlebowl_jobs_{}", &uuid()[..8]),
    );
    c.queue_prompt(&w, &QueueOptions::new().prompt_id(&id).extra_data(extra))
        .await
        .unwrap();
    let j = c.job(&id).await.unwrap().expect("queued job not found");
    assert!(
        j.status == JobStatus::Pending && j.workflow_id == wf && j.created.is_some(),
        "{j:?}"
    );
    let pending = c
        .jobs(&JobsQuery::new().status(JobStatus::Pending))
        .await
        .unwrap();
    assert!(
        page_has(&pending, &id) && !page_has(&pending, &sleeper),
        "{pending:?}"
    );
    let running = c
        .jobs(&JobsQuery::new().status(JobStatus::InProgress))
        .await
        .unwrap();
    assert!(
        page_has(&running, &sleeper) && !page_has(&running, &id),
        "{running:?}"
    );

    wait_until(
        Duration::from_secs(120),
        "the saver job to complete",
        || job_status_is(&c, &id, JobStatus::Completed),
    )
    .await;
    let j = c.job(&id).await.unwrap().expect("finished job not found");
    assert!(
        j.outputs_count >= 1
            && j.preview_output.is_some()
            && j.execution_status.is_some()
            && j.workflow.is_some()
            && j.failure().is_none(),
        "{j:?}"
    );
    let created = j.created.expect("no create time");
    let started = j.started.expect("no start time");
    let ended = j.ended.expect("no end time");
    assert!(created <= started && started <= ended, "{j:?}");
    let files = j.files();
    assert!(
        files.len() == 1 && files[0].node_id == "3" && files[0].kind == "images",
        "{files:?}"
    );
    assert!(!c.view(&files[0].file).await.unwrap().is_empty());

    // Newest first by default; the sleep job was created just before the saver.
    let page = c
        .jobs(&JobsQuery::new().status(JobStatus::Completed).limit(1))
        .await
        .unwrap();
    assert!(
        page.jobs.len() == 1
            && page.jobs[0].id == id
            && page.has_more
            && page.total >= 2
            && page.limit == 1,
        "{page:?}"
    );
    let page = c
        .jobs(
            &JobsQuery::new()
                .status(JobStatus::Completed)
                .limit(1)
                .offset(1),
        )
        .await
        .unwrap();
    assert!(
        page.jobs.len() == 1 && page.jobs[0].id == sleeper && page.offset == 1,
        "{page:?}"
    );
    let by_wf = c.jobs(&JobsQuery::new().workflow_id(&wf)).await.unwrap();
    assert!(
        by_wf.total == 1 && by_wf.jobs.len() == 1 && by_wf.jobs[0].id == id,
        "{by_wf:?}"
    );
    let err = c
        .jobs(&JobsQuery::new().status(JobStatus::Other("nope".into())))
        .await
        .unwrap_err();
    assert!(
        err.status() == Some(400) && !err.is_jobs_unsupported(),
        "{err:?}"
    );
    settle(&c).await;
}

// cancel_job interrupts a running job, which then reads as cancelled. A second cancel is a no-op.
#[tokio::test(flavor = "multi_thread")]
async fn job_cancel_running() {
    let c = client_or_skip!();
    need_sleep_node(&c).await;
    settle(&c).await;
    // Wait for the node itself to run first: an interrupt sent the moment a prompt is listed as running can be
    // lost.
    let mut s = c.events().await.unwrap();
    let run = uuid();
    c.queue_prompt(&sleep_workflow(120.0), &QueueOptions::new().prompt_id(&run))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let e = s.next().await.unwrap().expect("socket closed");
            if let Event::Executing {
                prompt_id: Some(p),
                node_id: Some(n),
                ..
            } = &e
            {
                if p == &run && n == "1" {
                    return;
                }
            }
        }
    })
    .await
    .unwrap();
    s.close().await;
    let j = c.job(&run).await.unwrap().expect("running job not found");
    assert_eq!(j.status, JobStatus::InProgress);
    assert!(c.cancel_job(&run).await.unwrap());
    wait_until(Duration::from_secs(30), "a cancelled job", || {
        job_status_is(&c, &run, JobStatus::Cancelled)
    })
    .await;
    let j = c.job(&run).await.unwrap().expect("cancelled job not found");
    assert!(j.failure().is_none() && j.ended.is_some(), "{j:?}");
    let cancelled = c
        .jobs(&JobsQuery::new().status(JobStatus::Cancelled))
        .await
        .unwrap();
    assert!(page_has(&cancelled, &run), "cancelled job not listed");
    assert!(!c.cancel_job(&run).await.unwrap());
    settle(&c).await;
}

// cancel_jobs drops a pending job and stops a running one; finished and unknown ids are no-ops.
#[tokio::test(flavor = "multi_thread")]
async fn job_cancel_batch() {
    let c = client_or_skip!();
    need_sleep_node(&c).await;
    settle(&c).await;
    let done = uuid();
    c.run(&sleep_workflow(0.0), RunOptions::new().prompt_id(&done))
        .await
        .unwrap();
    let unknown = uuid();
    assert!(
        !c.cancel_jobs([done.as_str(), unknown.as_str()])
            .await
            .unwrap(),
        "finished and unknown ids"
    );

    let running = uuid();
    c.queue_prompt(
        &sleep_workflow(120.0),
        &QueueOptions::new().prompt_id(&running),
    )
    .await
    .unwrap();
    wait_until(Duration::from_secs(30), "the first job to run", || {
        job_status_is(&c, &running, JobStatus::InProgress)
    })
    .await;
    let pending = uuid();
    c.queue_prompt(
        &sleep_workflow(120.0),
        &QueueOptions::new().prompt_id(&pending),
    )
    .await
    .unwrap();
    assert!(
        c.cancel_jobs([pending.as_str(), done.as_str()])
            .await
            .unwrap()
    );
    // A dequeued job never ran, so it has no history and the server forgets it.
    assert!(
        c.job(&pending).await.unwrap().is_none(),
        "dequeued job still known"
    );
    let j = c.job(&running).await.unwrap().expect("running job gone");
    assert_eq!(
        j.status,
        JobStatus::InProgress,
        "running job hit by the batch"
    );

    // Retry while the node may not have started yet; an early interrupt can be lost.
    wait_until(Duration::from_secs(30), "a cancelled job", || async {
        let _ = c.cancel_jobs([running.as_str()]).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        job_status_is(&c, &running, JobStatus::Cancelled).await
    })
    .await;
    let err = c
        .cancel_jobs([done.as_str(), "NOT-A-UUID"])
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidArgument(_)), "{err:?}");
    settle(&c).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn job_not_found() {
    let c = client_or_skip!();
    let id = uuid();
    assert!(c.job(&id).await.unwrap().is_none());
    assert!(!c.cancel_job(&id).await.unwrap());
    assert!(!c.cancel_jobs([id.as_str()]).await.unwrap());
}

// User data files: write, refuse to overwrite, read, list, move and delete, in a folder of their own under
// workflows/ so the web app's sidebar would list them. A fresh folder each run, so leftovers from a failed run
// don't get in the way; empty folders can't be removed through the API.
#[tokio::test(flavor = "multi_thread")]
async fn user_data_files() {
    let c = client_or_skip!();
    let dir = format!("workflows/noodlebowl-it-{}", &uuid()[..8]);
    let name = format!("{dir}/my flow ü.json");
    let body = br#"{"nodes": [], "links": []}"#;
    let no = UserFileOptions::new();
    let yes = UserFileOptions::new().overwrite(true);
    let all = UserFilesOptions::new().recurse(true);

    let err = c.user_files(&dir, &all).await.unwrap_err();
    assert!(
        matches!(err, Error::UserFileNotFound(_)),
        "missing folder: {err:?}"
    );

    let f = c.write_user_file(&name, &body[..], &no).await.unwrap();
    assert_eq!(f.path, name);
    assert_eq!(f.size, body.len() as u64);
    assert!(f.modified.is_some());
    let err = c.write_user_file(&name, "{}", &no).await.unwrap_err();
    assert!(
        matches!(err, Error::UserFileExists(_)),
        "second write: {err:?}"
    );
    assert_eq!(&c.read_user_file(&name).await.unwrap()[..], &body[..]);

    let b = format!("{dir}/sub/b.json");
    c.write_user_file(&b, "{}", &no).await.unwrap();
    let f = c.write_user_file(&b, "[]", &yes).await.unwrap();
    assert_eq!(f.size, 2);
    assert_eq!(&c.read_user_file(&b).await.unwrap()[..], b"[]");

    let top = c.user_files(&dir, &UserFilesOptions::new()).await.unwrap();
    assert_eq!(top.len(), 1, "{top:?}");
    assert_eq!(top[0].path, name);
    let mut paths: Vec<String> = c
        .user_files(&dir, &all)
        .await
        .unwrap()
        .into_iter()
        .map(|f| f.path)
        .collect();
    paths.sort();
    let mut want = vec![name.clone(), b.clone()];
    want.sort();
    assert_eq!(paths, want);

    let renamed = format!("{dir}/renamed/c.json");
    let moved = c.move_user_file(&top[0].path, &renamed, &no).await.unwrap();
    assert_eq!(moved.path, renamed);
    assert_eq!(moved.size, body.len() as u64);
    let err = c.move_user_file(&b, &renamed, &no).await.unwrap_err();
    assert!(
        matches!(err, Error::UserFileExists(_)),
        "move onto a file: {err:?}"
    );
    let err = c.read_user_file(&name).await.unwrap_err();
    assert!(
        matches!(err, Error::UserFileNotFound(_)),
        "read after move: {err:?}"
    );
    assert_eq!(&c.read_user_file(&renamed).await.unwrap()[..], &body[..]);

    for p in [&renamed, &b] {
        c.delete_user_file(p).await.unwrap();
    }
    let err = c.delete_user_file(&b).await.unwrap_err();
    assert!(
        matches!(err, Error::UserFileNotFound(_)),
        "second delete: {err:?}"
    );
    assert!(c.user_files(&dir, &all).await.unwrap().is_empty());

    let err = c
        .read_user_file("../comfy.settings.json")
        .await
        .unwrap_err();
    assert_eq!(err.status(), Some(403), "outside the user folder: {err:?}");
    // A name longer than the file system allows fails with the message only in the reason phrase.
    let long = format!("{dir}/{}.json", "n".repeat(300));
    let err = c.write_user_file(&long, "{}", &no).await.unwrap_err();
    assert!(
        matches!(&err, Error::Http(h) if h.status == 400 && h.message.starts_with("HTTP 400: Invalid filename")),
        "{err:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn web_app_settings() {
    let c = client_or_skip!();
    let id = format!("Noodlebowl.Test.{}", &uuid()[..8]);
    assert_eq!(c.setting(&id).await.unwrap(), None);
    c.set_setting(&id, json!({"n": 3})).await.unwrap();
    assert_eq!(c.setting(&id).await.unwrap(), Some(json!({"n": 3})));
    let mut m = serde_json::Map::new();
    m.insert(format!("{id}.b"), json!("x"));
    c.set_settings(&m).await.unwrap();
    c.set_settings(json!({ format!("{id}.c"): 1 }))
        .await
        .unwrap();
    let all = c.settings().await.unwrap();
    assert_eq!(all.get(&format!("{id}.b")), Some(&json!("x")));
    assert!(all.contains_key(&id));
    assert_eq!(all.get(&format!("{id}.c")), Some(&json!(1)));
}

// Model metadata: reads the __metadata__ block of testdata/comfyui/noodlebowl_meta.safetensors, which CI copies
// into ComfyUI's models/loras folder, and checks that a missing file and a non-.safetensors name both get a 404.
#[tokio::test(flavor = "multi_thread")]
async fn model_metadata() {
    let c = client_or_skip!();
    let m = c
        .model_metadata("loras", "noodlebowl_meta.safetensors")
        .await
        .unwrap();
    assert_eq!(m.len(), 2, "{m:?}");
    assert_eq!(m["ss_base_model_version"], "sdxl_base_v1-0");
    assert_eq!(m["ss_output_name"], "noodlewok-fixture");
    for name in ["noodlebowl_missing.safetensors", "noodlebowl_meta.ckpt"] {
        let err = c.model_metadata("loras", name).await.unwrap_err();
        assert_eq!(err.status(), Some(404), "{name}: {err:?}");
    }
}
