mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Bytes;
use axum::http::{HeaderMap, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Redirect};
use axum::routing::any;
use serde_json::{Value, json};

use common::*;
use noodlebowl::{
    CancellationToken, Client, Error, Event, FOLDER_INPUT, FOLDER_TEMP, FileRef, RunOptions,
    UploadOptions,
};

#[tokio::test(flavor = "multi_thread")]
async fn run_over_socket() {
    let f = Fake::new().await;
    f.on_prompt(|f, id, s| {
        let s = s.unwrap();
        f.start(id);
        s.text(ev("execution_start", json!({"prompt_id": id})));
        s.text(ev("executing", json!({"node": "3", "prompt_id": id})));
        s.text(ev(
            "progress",
            json!({"value": 1, "max": 2, "node": "3", "prompt_id": "other"}),
        ));
        s.text(ev(
            "progress",
            json!({"value": 2, "max": 2, "node": "3", "prompt_id": id}),
        ));
        s.text(ev(
            "executed",
            json!({"node": "9", "prompt_id": id, "output": ok_outputs()["9"]}),
        ));
        f.finish(id, history_json("success", ok_outputs()));
        s.text(ev("execution_success", json!({"prompt_id": id})));
    });
    let c = f.client();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen2 = seen.clone();
    let h = c
        .run(
            &save_wf(),
            RunOptions::new().prompt_id("pid-1").on_event(move |e| {
                seen2.lock().unwrap().push(e.clone());
                Ok(())
            }),
        )
        .await
        .unwrap();
    assert!(h.succeeded());
    assert_eq!(h.prompt_id, "pid-1");
    let files = h.files_of_kind("images");
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].file.filename, "out_00001_.png");
    assert_eq!(files[0].node_id, "9");
    let seen = seen.lock().unwrap();
    assert!(seen.iter().all(|e| e.prompt_id() != Some("other")));
    assert!(
        seen.iter()
            .any(|e| matches!(e, Event::Progress { value: 2, .. }))
    );
    assert!(
        seen.iter()
            .any(|e| matches!(e, Event::ExecutionSuccess { .. }))
    );
    // The prompt carried the run's own socket id, not the client's.
    let cid = f.st().prompts[0]["client_id"].as_str().unwrap().to_string();
    assert!(!cid.is_empty() && cid != c.client_id());
}

#[tokio::test(flavor = "multi_thread")]
async fn run_polls_without_socket() {
    let f = Fake::with(|s| {
        s.no_ws = true;
        s.history_fail = 2; // 5xx on history is retried
    })
    .await;
    f.on_prompt(|f, id, _| {
        std::thread::sleep(Duration::from_millis(100));
        f.finish(id, history_json("success", ok_outputs()));
    });
    let h = f
        .client()
        .run(
            &save_wf(),
            RunOptions::new().poll_interval(Duration::from_millis(20)),
        )
        .await
        .unwrap();
    assert!(h.succeeded());
}

#[tokio::test(flavor = "multi_thread")]
async fn run_execution_error() {
    let f = Fake::new().await;
    f.on_prompt(|f, id, s| {
        f.start(id);
        s.unwrap().text(ev(
            "execution_error",
            json!({"prompt_id": id, "node_id": "4", "node_type": "KSampler", "exception_message": "out of memory"}),
        ));
        f.finish(id, history_json("error", json!({})));
    });
    let err = f
        .client()
        .run(&save_wf(), RunOptions::new())
        .await
        .unwrap_err();
    let Error::ExecutionFailed(ef) = err else {
        panic!("{err:?}")
    };
    assert_eq!(ef.node_id, "4");
    assert_eq!(ef.exception_message, "out of memory");
    assert!(!ef.prompt_id.is_empty());
    let s = f.st();
    assert!(s.deleted.is_empty() && s.interrupted.is_empty() && s.cancels.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn run_interrupted_from_history() {
    let f = Fake::with(|s| s.no_ws = true).await;
    f.on_prompt(|f, id, _| {
        f.finish(
            id,
            json!({"outputs": {}, "status": {"status_str": "error", "completed": false,
                "messages": [["execution_start", {}], ["execution_interrupted", {"node_id": "5"}]]}}),
        );
    });
    let err = f
        .client()
        .run(
            &save_wf(),
            RunOptions::new().poll_interval(Duration::from_millis(10)),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(&err, Error::ExecutionInterrupted { node_id: Some(n), .. } if n == "5"),
        "{err:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn run_prompt_lost_polling() {
    let f = Fake::with(|s| s.no_ws = true).await;
    f.on_prompt(|f, id, _| f.drop_prompt(id));
    let err = tokio::time::timeout(
        Duration::from_secs(10),
        f.client().run(
            &save_wf(),
            RunOptions::new().poll_interval(Duration::from_millis(5)),
        ),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert!(matches!(err, Error::PromptLost { .. }), "{err:?}");
}

// With the socket up, the periodic history check (every 10s) notices the prompt is gone.
#[tokio::test(flavor = "multi_thread")]
async fn run_prompt_lost_socket() {
    let f = Fake::new().await;
    f.on_prompt(|f, id, _| f.drop_prompt(id));
    let err = tokio::time::timeout(
        Duration::from_secs(40),
        f.client().run(
            &save_wf(),
            RunOptions::new().poll_interval(Duration::from_millis(5)),
        ),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert!(matches!(err, Error::PromptLost { .. }), "{err:?}");
}

async fn cancel_run(ours: bool) {
    let f = Fake::new().await;
    let started = Arc::new(tokio::sync::Notify::new());
    let started2 = started.clone();
    f.on_prompt(move |f, id, s| {
        if ours {
            f.start(id);
        } else {
            f.start("someone-else");
            f.st().pending.push(id.to_string());
        }
        s.unwrap()
            .text(ev("execution_start", json!({"prompt_id": id})));
        started2.notify_one();
    });
    let token = CancellationToken::new();
    let t2 = token.clone();
    tokio::spawn(async move {
        started.notified().await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        t2.cancel();
    });
    let err = f
        .client()
        .run(
            &save_wf(),
            RunOptions::new().prompt_id("mine").cancel(token),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Cancelled), "{err:?}");
    let s = f.st();
    assert_eq!(s.deleted, ["mine"]);
    if ours {
        assert_eq!(s.interrupted, ["mine"]);
    } else {
        assert!(
            s.interrupted.is_empty(),
            "interrupted someone else's prompt: {:?}",
            s.interrupted
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn run_cancel_cleans_up_ours_running() {
    cancel_run(true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn run_cancel_cleans_up_other_running() {
    cancel_run(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn run_on_event_error_stops() {
    let f = Fake::new().await;
    f.on_prompt(|f, id, s| {
        f.start(id);
        s.unwrap()
            .text(ev("execution_start", json!({"prompt_id": id})));
    });
    let err = f
        .client()
        .run(
            &save_wf(),
            RunOptions::new().on_event(|e| match e {
                Event::ExecutionStart { .. } => Err("stop".into()),
                _ => Ok(()),
            }),
        )
        .await
        .unwrap_err();
    let Error::Callback(inner) = &err else {
        panic!("{err:?}")
    };
    assert_eq!(inner.to_string(), "stop");
    assert_eq!(f.st().interrupted.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn run_dropped_future_cleans_up() {
    let f = Fake::new().await;
    f.on_prompt(|f, id, s| {
        f.start(id);
        s.unwrap()
            .text(ev("execution_start", json!({"prompt_id": id})));
    });
    let c = f.client();
    let r = tokio::time::timeout(
        Duration::from_millis(500),
        c.run(&save_wf(), RunOptions::new().prompt_id("mine")),
    )
    .await;
    assert!(r.is_err());
    let f2 = f.clone();
    wait_for(move || f2.st().interrupted == ["mine"]).await;
    assert_eq!(f.st().running, "");
}

#[tokio::test(flavor = "multi_thread")]
async fn run_rejected() {
    let app = Router::new().fallback(any(|uri: Uri| async move {
        if uri.path() == "/api/prompt" {
            (
                StatusCode::BAD_REQUEST,
                r#"{"error":{"type":"invalid_prompt","message":"bad"},"node_errors":{}}"#,
            )
                .into_response()
        } else {
            StatusCode::NOT_FOUND.into_response()
        }
    }));
    let url = serve(app).await;
    let err = Client::new(&url)
        .unwrap()
        .run(
            &save_wf(),
            RunOptions::new().poll_interval(Duration::from_millis(10)),
        )
        .await
        .unwrap_err();
    let Error::PromptRejected(p) = &err else {
        panic!("{err:?}")
    };
    assert_eq!(p.error_type, "invalid_prompt");
    assert_eq!(err.status(), Some(400));
}

#[tokio::test(flavor = "multi_thread")]
async fn run_ignores_terminal_events_without_its_prompt_id() {
    let f = Fake::new().await;
    f.on_prompt(|f, id, s| {
        let s = s.unwrap();
        f.start(id);
        s.text(ev("execution_success", json!({})));
        s.text(ev("executing", json!({"node": null})));
        s.text(ev("execution_error", json!({"node_id": "1"})));
        f.finish(id, history_json("success", ok_outputs()));
        s.text(ev("execution_success", json!({"prompt_id": id})));
    });
    let h = f.client().run(&save_wf(), RunOptions::new()).await.unwrap();
    assert!(h.succeeded());
}

#[tokio::test(flavor = "multi_thread")]
async fn run_executing_null_finishes() {
    let f = Fake::new().await;
    f.on_prompt(|f, id, s| {
        let s = s.unwrap();
        f.start(id);
        f.finish(id, history_json("success", ok_outputs()));
        s.text(ev("executing", json!({"node": null, "prompt_id": id})));
    });
    let start = Instant::now();
    let h = f.client().run(&save_wf(), RunOptions::new()).await.unwrap();
    assert!(h.succeeded());
    assert!(start.elapsed() < Duration::from_secs(5));
}

#[tokio::test(flavor = "multi_thread")]
async fn events_stream() {
    let f = Fake::new().await;
    let c = f.client();
    let mut s = c.events().await.unwrap();
    match s.next().await.unwrap().unwrap() {
        Event::Status { sid, .. } => assert_eq!(sid.as_deref(), Some(c.client_id())),
        e => panic!("{e:?}"),
    }
    let sock = f.st().sockets.get(c.client_id()).cloned().unwrap();
    sock.text(ev(
        "progress",
        json!({"value": 3, "max": 10, "node": "5", "prompt_id": "p"}),
    ));
    sock.text(ev("something_new", json!({"prompt_id": "p", "x": 1})));
    let mut bin = vec![0, 0, 0, 1, 0, 0, 0, 2];
    bin.extend_from_slice(b"JPEG");
    sock.binary(bin);
    assert!(matches!(
        s.next().await.unwrap().unwrap(),
        Event::Progress {
            value: 3,
            max: 10,
            ..
        }
    ));
    match s.next().await.unwrap().unwrap() {
        Event::Unknown {
            kind,
            prompt_id,
            data,
            ..
        } => {
            assert_eq!(kind, "something_new");
            assert_eq!(prompt_id.as_deref(), Some("p"));
            assert_eq!(data["x"], 1);
        }
        e => panic!("{e:?}"),
    }
    match s.next().await.unwrap().unwrap() {
        Event::Preview {
            mime_type, data, ..
        } => {
            assert_eq!(mime_type, "image/png");
            assert_eq!(&data[..], b"JPEG");
        }
        e => panic!("{e:?}"),
    }
    s.close().await;
    assert!(matches!(s.next().await, Err(Error::StreamClosed)));
}

#[tokio::test(flavor = "multi_thread")]
async fn events_server_close() {
    let f = Fake::new().await;
    let c = f.client();
    let mut s = c.events().await.unwrap();
    s.next().await.unwrap().unwrap();
    f.st().sockets.get(c.client_id()).unwrap().close();
    assert!(s.next().await.unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn events_unsupported() {
    let f = Fake::with(|s| s.no_ws = true).await;
    let err = f.client().events().await.unwrap_err();
    assert!(
        matches!(err, Error::WebSocketUnsupported { status: 404 }),
        "{err:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn headers_and_redirects() {
    type Seen = Arc<Mutex<Vec<(String, HeaderMap)>>>;
    let got: Seen = Arc::default();
    let g = got.clone();
    let other = serve(Router::new().fallback(any(move |h: HeaderMap| {
        let g = g.clone();
        async move {
            g.lock().unwrap().push(("other".into(), h));
            r#"{"system": {"comfyui_version": "0.50.0"}, "devices": []}"#
        }
    })))
    .await;
    let g = got.clone();
    let main = serve(Router::new().fallback(any(move |uri: Uri, h: HeaderMap| {
        let g = g.clone();
        let other = other.clone();
        async move {
            let p = uri.path();
            if p.starts_with("/cross/") {
                Redirect::to(&format!("{other}/echo")).into_response()
            } else if p.starts_with("/same/") {
                Redirect::to("/echo").into_response()
            } else {
                g.lock().unwrap().push(("main".into(), h));
                r#"{"system": {"comfyui_version": "0.50.0"}, "devices": []}"#.into_response()
            }
        }
    })))
    .await;
    let build = |base: String| {
        Client::builder(base)
            .header("X-Api-Key", "secret")
            .header("Authorization", "Bearer abc")
            .build()
            .unwrap()
    };
    // A redirect to another origin is not followed, and the error doesn't name the target.
    let err = build(format!("{main}/cross"))
        .system_stats()
        .await
        .unwrap_err();
    assert_eq!(err.status(), Some(303), "{err:?}");
    assert!(got.lock().unwrap().iter().all(|(n, _)| n != "other"));
    let st = build(format!("{main}/same")).system_stats().await.unwrap();
    assert_eq!(st.comfyui_version, "0.50.0");
    let got = got.lock().unwrap();
    let (_, h) = got.iter().find(|(n, _)| n == "main").unwrap();
    assert_eq!(h["x-api-key"], "secret");
    assert_eq!(h["authorization"], "Bearer abc");
    assert!(h["user-agent"].to_str().unwrap().starts_with("noodlebowl/"));
}

#[tokio::test(flavor = "multi_thread")]
async fn errors_never_echo_secrets() {
    for bad in [
        "http://user:hunter2@example.com",
        "ftp://example.com/hunter2",
        "http://example.com/?token=hunter2",
        "http://example.com/#hunter2",
        "hunter2",
    ] {
        let err = Client::new(bad).unwrap_err();
        assert!(matches!(err, Error::InvalidBaseUrl(_)));
        let msg = format!("{err} {err:?}");
        assert!(!msg.contains("hunter2"), "{msg}");
    }
    // A transport error doesn't carry the URL either.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let c = Client::builder(format!("http://127.0.0.1:{port}/hunter2-path"))
        .header("X-Api-Key", "hunter2-key")
        .build()
        .unwrap();
    let err = c.system_stats().await.unwrap_err();
    assert!(matches!(err, Error::Transport(_)), "{err:?}");
    let mut msg = format!("{err} {err:?}");
    let mut src = std::error::Error::source(&err);
    while let Some(s) = src {
        msg.push_str(&format!(" {s} {s:?}"));
        src = s.source();
    }
    assert!(!msg.contains("hunter2"), "{msg}");
    let dbg = format!("{c:?}");
    assert!(!dbg.contains("hunter2"), "{dbg}");
}

#[tokio::test(flavor = "multi_thread")]
async fn upload() {
    let last: Arc<Mutex<(String, Vec<u8>)>> = Arc::default();
    let l = last.clone();
    let url = serve(
        Router::new().fallback(any(move |uri: Uri, h: HeaderMap, body: Bytes| {
            let l = l.clone();
            async move {
                let ct = h["content-type"].to_str().unwrap().to_string();
                assert!(ct.starts_with("multipart/form-data; boundary="), "{ct}");
                *l.lock().unwrap() = (uri.path().to_string(), body.to_vec());
                r#"{"name": "cat (1).png", "subfolder": "pets", "type": "input"}"#
            }
        })),
    )
    .await;
    let c = Client::new(&url).unwrap();
    let r = c
        .upload_image(
            &b"PNGDATA"[..],
            "cat\"\r\nX-Evil: 1.png",
            &UploadOptions::new().subfolder("pets").overwrite(true),
        )
        .await
        .unwrap();
    assert_eq!(r.filename, "cat (1).png");
    assert_eq!(r.input_path(), "pets/cat (1).png");
    assert_eq!(r.folder, FOLDER_INPUT);
    {
        let (path, body) = &*last.lock().unwrap();
        let body = String::from_utf8_lossy(body);
        assert_eq!(path, "/api/upload/image");
        assert!(
            body.contains(r#"name="image"; filename="cat\"X-Evil: 1.png""#),
            "{body}"
        );
        assert!(!body.contains("\r\nX-Evil"), "{body}");
        assert!(
            body.contains("Content-Type: image/png\r\n\r\nPNGDATA\r\n"),
            "{body}"
        );
        assert!(
            body.contains("name=\"overwrite\"\r\n\r\ntrue\r\n"),
            "{body}"
        );
        assert!(
            body.contains("name=\"subfolder\"\r\n\r\npets\r\n"),
            "{body}"
        );
        assert!(body.contains("name=\"type\"\r\n\r\ninput\r\n"), "{body}");
    }
    c.upload_mask(
        &b"M"[..],
        "m.png",
        &FileRef::new("cat.png", ""),
        &UploadOptions::new(),
    )
    .await
    .unwrap();
    let (path, body) = &*last.lock().unwrap();
    let body = String::from_utf8_lossy(body);
    assert_eq!(path, "/api/upload/mask");
    assert!(
        body.contains(r#"{"filename":"cat.png","subfolder":"","type":"input"}"#),
        "{body}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn small_calls() {
    let last = Arc::new(Mutex::new(String::new()));
    let l = last.clone();
    const METADATA: &str = r#"{"ss_base_model_version":"sdxl_base_v1-0","ss_tag_frequency":"{\"a\":1}","custom_number":42,"nothing":null}"#;
    let url = serve(
        Router::new().fallback(any(move |method: Method, uri: Uri, body: Bytes| {
            let l = l.clone();
            async move {
                *l.lock().unwrap() = String::from_utf8_lossy(&body).to_string();
                let q = uri.query().unwrap_or("");
                match uri.path() {
                "/api/models" => r#"["checkpoints","loras"]"#.into_response(),
                "/api/models/loras" => "[]".into_response(),
                "/api/view_metadata/loras" if method != Method::GET => {
                    StatusCode::METHOD_NOT_ALLOWED.into_response()
                }
                "/api/view_metadata/loras" => {
                    let name = url::form_urlencoded::parse(q.as_bytes())
                        .find(|(k, _)| k == "filename")
                        .map(|(_, v)| v.into_owned())
                        .unwrap_or_default();
                    match name.as_str() {
                        "missing.safetensors" => {
                            (StatusCode::NOT_FOUND, "no metadata").into_response()
                        }
                        "null.safetensors" => "null".into_response(),
                        "sub/x.safetensors" => METADATA.into_response(),
                        _ => (StatusCode::BAD_REQUEST, format!("metadata filename {name:?}"))
                            .into_response(),
                    }
                }
                "/api/object_info/KSampler" => r#"{"KSampler": {"input": {}}}"#.into_response(),
                "/api/object_info/Nope" => "{}".into_response(),
                "/api/view" if q.contains("type=temp") => "file-bytes".into_response(),
                "/api/view" => (StatusCode::NOT_FOUND, "nope").into_response(),
                "/api/history" if q == "max_items=1&offset=0" => r#"{"a": {}}"#.into_response(),
                "/api/history" => {
                    r#"{"b": {"status": {"completed": true, "status_str": "success"}}, "a": {}}"#
                        .into_response()
                }
                _ => "{}".into_response(),
            }
            }
        })),
    )
    .await;
    let c = Client::new(&url).unwrap();
    assert_eq!(c.model_folders().await.unwrap(), ["checkpoints", "loras"]);
    assert!(c.models("loras").await.unwrap().is_empty());
    let m = c
        .model_metadata("loras", "sub/x.safetensors")
        .await
        .unwrap();
    assert_eq!(m.len(), 4, "{m:?}");
    assert_eq!(m["ss_base_model_version"], "sdxl_base_v1-0");
    assert_eq!(m["ss_tag_frequency"], r#"{"a":1}"#);
    assert_eq!(m["custom_number"], "42");
    assert_eq!(m["nothing"], "null");
    let err = c
        .model_metadata("loras", "missing.safetensors")
        .await
        .unwrap_err();
    assert!(
        matches!(&err, Error::Http(h) if h.status == 404),
        "metadata 404: {err:?}"
    );
    let err = c
        .model_metadata("loras", "null.safetensors")
        .await
        .unwrap_err();
    assert!(
        matches!(err, Error::UnexpectedResponse(_)),
        "metadata null: {err:?}"
    );
    assert!(c.object_info_for("KSampler").await.unwrap().is_some());
    assert!(c.object_info_for("Nope").await.unwrap().is_none());
    let temp = FileRef::new("x.png", FOLDER_TEMP);
    assert_eq!(&c.view(&temp).await.unwrap()[..], b"file-bytes");
    let mut out = Vec::new();
    assert_eq!(c.download(&temp, &mut out).await.unwrap(), 10);
    assert_eq!(out, b"file-bytes");
    // Bodies over the size limit fail; download streams and has no limit.
    let small = Client::builder(c.base_url().as_str())
        .max_response_size(4)
        .build()
        .unwrap();
    let err = small.view(&temp).await.unwrap_err();
    assert!(
        matches!(err, Error::ResponseTooLarge { limit: 4 }),
        "{err:?}"
    );
    let err = small.history(None, None).await.unwrap_err();
    assert!(matches!(err, Error::ResponseTooLarge { .. }), "{err:?}");
    let mut out = Vec::new();
    assert_eq!(small.download(&temp, &mut out).await.unwrap(), 10);
    let err = c.view(&FileRef::new("x.png", "")).await.unwrap_err();
    assert_eq!(err.status(), Some(404));
    assert!(
        c.view_url(&temp)
            .as_str()
            .ends_with("/api/view?filename=x.png&subfolder=&type=temp")
    );
    let hs = c.history(Some(5), None).await.unwrap();
    assert_eq!(hs.len(), 2);
    assert_eq!(hs[0].prompt_id, "b");
    assert!(hs[0].succeeded());
    // Offset 0 is sent: it asks for the oldest entries.
    let oldest = c.history(Some(1), Some(0)).await.unwrap();
    assert_eq!(oldest.len(), 1);
    assert_eq!(oldest[0].prompt_id, "a");
    c.free(true, false).await.unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&last.lock().unwrap()).unwrap(),
        json!({"free_memory": false, "unload_models": true})
    );
    c.delete_from_queue(Vec::<String>::new()).await.unwrap();
    assert_eq!(*last.lock().unwrap(), r#"{"delete":[]}"#);
    c.interrupt(None).await.unwrap();
    assert_eq!(*last.lock().unwrap(), "{}");
    c.interrupt(Some("p")).await.unwrap();
    assert_eq!(*last.lock().unwrap(), r#"{"prompt_id":"p"}"#);
    c.clear_queue().await.unwrap();
    assert_eq!(*last.lock().unwrap(), r#"{"clear":true}"#);
}

#[tokio::test(flavor = "multi_thread")]
async fn bad_success_bodies_are_errors() {
    let url = serve(Router::new().fallback(any(|uri: Uri| async move {
        match uri.path() {
            "/api/queue" => "<html>proxy login</html>".into_response(),
            "/api/system_stats" => "[1, 2]".into_response(),
            _ => "{}".into_response(),
        }
    })))
    .await;
    let c = Client::new(&url).unwrap();
    assert!(matches!(c.queue().await, Err(Error::UnexpectedResponse(_))));
    assert!(matches!(
        c.system_stats().await,
        Err(Error::UnexpectedResponse(_))
    ));
}

async fn dropped_interrupt(version: &str, want: usize) {
    let v = version.to_string();
    let f = Fake::with(move |s| {
        s.version = v;
        s.drop_interrupts = 1;
    })
    .await;
    f.on_prompt(|f, id, s| {
        f.start(id);
        s.unwrap()
            .text(ev("execution_start", json!({"prompt_id": id})));
    });
    let token = CancellationToken::new();
    let t2 = token.clone();
    // Cancel from on_event, so the queue request has surely finished and cleanup makes one round.
    let err = f
        .client()
        .run(
            &save_wf(),
            RunOptions::new()
                .prompt_id("mine")
                .cancel(token)
                .on_event(move |e| {
                    if matches!(e, Event::ExecutionStart { .. }) {
                        t2.cancel();
                    }
                    Ok(())
                }),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Cancelled), "{err:?}");
    let s = f.st();
    assert_eq!(s.interrupted.len(), want, "{version}: {:?}", s.interrupted);
    assert!(s.interrupted.iter().all(|i| i == "mine"));
    if want == 2 {
        assert_eq!(s.running, "");
    }
}

// Dropping the run future while its cleanup is still going doesn't stop the cleanup.
#[tokio::test(flavor = "multi_thread")]
async fn run_dropped_during_cleanup_still_cleans_up() {
    let f = Fake::with(|s| {
        s.version = "0.50.0".into();
        s.drop_interrupts = 1;
    })
    .await;
    f.on_prompt(|f, id, s| {
        f.start(id);
        s.unwrap()
            .text(ev("execution_start", json!({"prompt_id": id})));
    });
    let token = CancellationToken::new();
    let t2 = token.clone();
    let c = f.client();
    let wf = save_wf();
    let mut run = Box::pin(
        c.run(
            &wf,
            RunOptions::new()
                .prompt_id("mine")
                .cancel(token.clone())
                .on_event(move |e| {
                    if matches!(e, Event::ExecutionStart { .. }) {
                        t2.cancel();
                    }
                    Ok(())
                }),
        ),
    );
    // Run until the cancel, then a little longer: cleanup is waiting to resend the dropped interrupt.
    tokio::select! {
        _ = &mut run => panic!("run finished before it was dropped"),
        _ = async {
            token.cancelled().await;
            tokio::time::sleep(Duration::from_millis(150)).await;
        } => {}
    }
    drop(run);
    assert_eq!(f.st().interrupted.len(), 1, "cleanup had not started");
    let f2 = f.clone();
    wait_for(move || f2.st().interrupted.len() == 2).await;
    assert_eq!(f.st().running, "");
}

#[tokio::test(flavor = "multi_thread")]
async fn run_cancel_resends_dropped_interrupt() {
    dropped_interrupt("0.50.0", 2).await;
    dropped_interrupt("0.3.57", 2).await;
    dropped_interrupt("0.3.56", 1).await;
    dropped_interrupt("", 1).await;
}

// A server that stops answering during cleanup can't hold up run past the ~10s cleanup budget.
#[tokio::test(flavor = "multi_thread")]
async fn run_cleanup_stops_at_budget() {
    let token = CancellationToken::new();
    let t2 = token.clone();
    let deletes = Arc::new(AtomicUsize::new(0));
    let d = deletes.clone();
    let url = serve(
        Router::new().fallback(any(move |uri: Uri, m: axum::http::Method| {
            let t2 = t2.clone();
            let d = d.clone();
            async move {
                let p = uri.path();
                if p == "/ws" {
                    return StatusCode::NOT_FOUND.into_response();
                }
                if p == "/api/prompt" {
                    // Cancel while the queue request is out, so cleanup surely runs.
                    t2.cancel();
                }
                if m == axum::http::Method::POST
                    && (p == "/api/queue" || p == "/api/jobs/mine/cancel")
                {
                    d.fetch_add(1, Ordering::SeqCst);
                }
                tokio::time::sleep(Duration::from_secs(60)).await;
                "{}".into_response()
            }
        })),
    )
    .await;
    let start = Instant::now();
    let err = Client::new(&url)
        .unwrap()
        .run(
            &save_wf(),
            RunOptions::new().prompt_id("mine").cancel(token),
        )
        .await
        .unwrap_err();
    let took = start.elapsed();
    assert!(matches!(err, Error::Cancelled), "{err:?}");
    assert!(
        deletes.load(Ordering::SeqCst) >= 1,
        "cleanup never tried to cancel"
    );
    assert!(took >= Duration::from_secs(10), "took {took:?}");
    assert!(took < Duration::from_secs(13), "took {took:?}");
}

// A 4xx from /prompt means the request was turned away: one quick cleanup pass. A 5xx leaves it unknown, so
// cleanup waits and checks twice.
#[tokio::test(flavor = "multi_thread")]
async fn run_cleanup_after_queue_error() {
    for (status, want) in [(403u16, 1usize), (413, 1), (502, 2)] {
        let deletes = Arc::new(AtomicUsize::new(0));
        let d = deletes.clone();
        let url = serve(
            Router::new().fallback(any(move |uri: Uri, m: axum::http::Method| {
                let d = d.clone();
                async move {
                    match (m.as_str(), uri.path()) {
                        (_, "/ws") => StatusCode::NOT_FOUND.into_response(),
                        (_, "/api/prompt") => {
                            (StatusCode::from_u16(status).unwrap(), "no").into_response()
                        }
                        ("POST", "/api/queue") => {
                            d.fetch_add(1, Ordering::SeqCst);
                            "{}".into_response()
                        }
                        (_, "/api/queue") => {
                            r#"{"queue_running": [], "queue_pending": []}"#.into_response()
                        }
                        (_, p) if p.starts_with("/api/jobs/") => {
                            StatusCode::NOT_FOUND.into_response()
                        }
                        _ => "{}".into_response(),
                    }
                }
            })),
        )
        .await;
        let start = Instant::now();
        let err = Client::new(&url)
            .unwrap()
            .run(&save_wf(), RunOptions::new().prompt_id("mine"))
            .await
            .unwrap_err();
        assert_eq!(err.status(), Some(status));
        assert_eq!(deletes.load(Ordering::SeqCst), want, "status {status}");
        let took = start.elapsed();
        if want == 1 {
            assert!(took < Duration::from_millis(250), "{status} took {took:?}");
        } else {
            assert!(took >= Duration::from_millis(600), "{status} took {took:?}");
        }
    }
}
