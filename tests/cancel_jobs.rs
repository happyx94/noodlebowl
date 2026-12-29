mod common;

use std::time::UNIX_EPOCH;

use serde_json::{Value, json};

use common::*;
use noodlebowl::{
    Client, Error, FileRef, JobSort, JobStatus, JobsQuery, QueueOptions, RunOptions, UploadOptions,
};

const ID_A: &str = "0a0a0a0a-0000-4000-8000-00000000000a";
const ID_B: &str = "0b0b0b0b-0000-4000-8000-00000000000b";
const ID_R: &str = "0c0c0c0c-0000-4000-8000-00000000000c";

fn strs(v: &[&str]) -> Vec<String> {
    v.iter().map(|s| s.to_string()).collect()
}

// --- cancel_prompt ---

#[tokio::test(flavor = "multi_thread")]
async fn cancel_prompt_jobs_api_pending() {
    let f = Fake::with(|s| {
        s.jobs_cancel = true;
        s.pending = strs(&["a", "b"]);
    })
    .await;
    assert!(f.client().cancel_prompt("b").await.unwrap());
    let s = f.st();
    assert_eq!(s.pending, ["a"]);
    assert_eq!(s.cancels, ["b"]);
    assert!(s.deleted.is_empty() && s.interrupted.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_prompt_jobs_api_running_dropped() {
    let f = Fake::with(|s| {
        s.jobs_cancel = true;
        s.running = "a".into();
        s.drop_interrupts = 2;
    })
    .await;
    assert!(f.client().cancel_prompt("a").await.unwrap());
    let s = f.st();
    assert_eq!(s.running, "", "still running after cancel_prompt returned");
    assert_eq!(s.cancels.len(), 3);
    assert!(s.deleted.is_empty() && s.interrupted.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_prompt_jobs_api_unknown() {
    let f = Fake::with(|s| {
        s.jobs_cancel = true;
        s.running = "other".into();
    })
    .await;
    assert!(!f.client().cancel_prompt("gone").await.unwrap());
    let s = f.st();
    assert_eq!(s.running, "other");
    assert_eq!(s.cancels.len(), 1);
    assert!(s.deleted.is_empty() && s.interrupted.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_prompt_server_error_no_fallback() {
    let f = Fake::with(|s| {
        s.jobs_cancel = true;
        s.jobs_cancel_status = 500;
        s.running = "a".into();
    })
    .await;
    let c = f.client();
    let err = c.cancel_prompt("a").await.unwrap_err();
    assert_eq!(err.status(), Some(500));
    assert!(!err.is_jobs_unsupported());
    {
        let s = f.st();
        assert!(s.deleted.is_empty() && s.interrupted.is_empty());
    }
    // The 500 didn't change what the client knows: the next call tries the jobs API again.
    f.st().jobs_cancel_status = 0;
    assert!(c.cancel_prompt("a").await.unwrap());
    assert_eq!(f.st().jobs_calls, 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_prompt_empty_id() {
    let f = Fake::new().await;
    assert!(matches!(
        f.client().cancel_prompt("").await,
        Err(Error::InvalidArgument(_))
    ));
    assert_eq!(f.st().jobs_calls, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_prompt_old_server_pending() {
    let f = Fake::with(|s| {
        s.pending = strs(&[ID_A, ID_B]);
        s.running = "r".into();
    })
    .await;
    let c = f.client();
    assert!(c.cancel_prompt(ID_B).await.unwrap());
    {
        let s = f.st();
        assert_eq!(s.pending, [ID_A]);
        assert_eq!(s.running, "r");
        assert_eq!(s.deleted, [ID_B]);
        assert!(s.interrupted.is_empty());
        assert_eq!(s.jobs_calls, 1);
    }
    // The 404 is remembered: the next cancel goes straight to the old calls.
    assert!(c.cancel_prompt(ID_A).await.unwrap());
    assert_eq!(f.st().jobs_calls, 1);
}

// An id that isn't a UUID may not fit the route, so its 404 says nothing about the server.
#[tokio::test(flavor = "multi_thread")]
async fn cancel_prompt_non_uuid_404_not_remembered() {
    let f = Fake::with(|s| s.pending = strs(&["a/b", "c"])).await;
    let c = f.client();
    assert!(c.cancel_prompt("a/b").await.unwrap());
    assert!(c.cancel_prompt("c").await.unwrap());
    assert_eq!(f.st().jobs_calls, 2);
    assert_eq!(f.st().pending, Vec::<String>::new());
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_prompt_old_server_running_resent() {
    let f = Fake::with(|s| {
        s.running = "a".into();
        s.drop_interrupts = 1;
    })
    .await;
    assert!(f.client().cancel_prompt("a").await.unwrap());
    let s = f.st();
    assert_eq!(s.running, "");
    assert_eq!(s.interrupted, ["a", "a"]);
    assert!(s.deleted.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_prompt_server_ignoring_prompt_id_gets_one_interrupt() {
    let f = Fake::with(|s| {
        s.version = "0.3.10".into();
        s.running = "a".into();
        s.drop_interrupts = 1;
    })
    .await;
    assert!(f.client().cancel_prompt("a").await.unwrap());
    assert_eq!(f.st().interrupted.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_prompt_started_before_delete() {
    let f = Fake::with(|s| {
        s.pending = strs(&["a"]);
        s.start_on_delete = true;
    })
    .await;
    assert!(f.client().cancel_prompt("a").await.unwrap());
    let s = f.st();
    assert_eq!(s.running, "");
    assert_eq!(s.deleted, ["a"]);
    assert_eq!(s.interrupted, ["a"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_prompt_old_server_unknown() {
    let f = Fake::with(|s| s.running = "other".into()).await;
    assert!(!f.client().cancel_prompt("gone").await.unwrap());
    let s = f.st();
    assert_eq!(s.running, "other");
    assert!(s.deleted.is_empty() && s.interrupted.is_empty());
}

// Run's cleanup uses the jobs cancel call when the server has it, resent while the prompt still runs.
#[tokio::test(flavor = "multi_thread")]
async fn run_cleanup_uses_jobs_cancel() {
    const MINE: &str = "4f0e6c1a-8d2b-4c3e-9a7f-0b1c2d3e4f5a";
    let f = Fake::with(|s| {
        s.jobs_cancel = true;
        s.drop_interrupts = 1;
    })
    .await;
    let token = noodlebowl::CancellationToken::new();
    let t2 = token.clone();
    f.on_prompt(move |f, id, _| {
        f.start(id);
        t2.cancel();
    });
    let err = f
        .client()
        .run(&save_wf(), RunOptions::new().prompt_id(MINE).cancel(token))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Cancelled), "{err:?}");
    let s = f.st();
    assert_eq!(s.running, "");
    assert!(s.cancels.iter().all(|c| c == MINE), "{:?}", s.cancels);
    // One dropped cancel plus its resend, and maybe one more from a second round if the queue answer was cut
    // off by the cancel.
    assert!((2..=3).contains(&s.cancels.len()), "{:?}", s.cancels);
    assert!(s.deleted.is_empty() && s.interrupted.is_empty());
}

// --- cancel_prompts ---

#[tokio::test(flavor = "multi_thread")]
async fn cancel_prompts_jobs_api() {
    let f = Fake::with(|s| {
        s.jobs_cancel = true;
        s.pending = strs(&["a", "b", "c"]);
        s.running = "r".into();
    })
    .await;
    let got = f
        .client()
        .cancel_prompts(&["r", "c", "gone", "a", "c"])
        .await
        .unwrap();
    assert_eq!(got, ["r", "c", "a"]);
    let s = f.st();
    assert_eq!(s.pending, ["b"]);
    assert_eq!(s.running, "");
    // Pending first in run order, then the unlisted id, the running one last; c only once.
    assert_eq!(s.cancels, ["a", "c", "gone", "r"]);
    assert!(s.deleted.is_empty() && s.interrupted.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_prompts_old_server() {
    let f = Fake::with(|s| {
        s.pending = strs(&[ID_A, ID_B]);
        s.running = ID_R.into();
    })
    .await;
    let other = "0d0d0d0d-0000-4000-8000-00000000000d";
    let got = f
        .client()
        .cancel_prompts(&[ID_R, ID_B, other])
        .await
        .unwrap();
    assert_eq!(got, [ID_R, ID_B]);
    let s = f.st();
    assert_eq!(s.pending, [ID_A]);
    assert_eq!(s.running, "");
    assert_eq!(s.deleted, [ID_B]);
    assert_eq!(s.interrupted.first().map(String::as_str), Some(ID_R));
    assert_eq!(s.jobs_calls, 1);
    assert_eq!(s.log[0], format!("delete:{ID_B}"));
    assert_eq!(s.log[1], format!("interrupt:{ID_R}"));
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_prompts_stops_at_first_error() {
    let f = Fake::with(|s| {
        s.jobs_cancel = true;
        s.jobs_cancel_status = 500;
        s.pending = strs(&["a", "b"]);
    })
    .await;
    let err = f.client().cancel_prompts(&["b", "a"]).await.unwrap_err();
    let Error::CancelFailed {
        prompt_id,
        cancelled,
        source,
    } = &err
    else {
        panic!("{err:?}")
    };
    assert_eq!(prompt_id, "a");
    assert!(cancelled.is_empty());
    assert_eq!(source.status(), Some(500));
    assert_eq!(err.to_string(), "cancel a failed");
    let cause = std::error::Error::source(&err).expect("no source");
    assert!(cause.to_string().starts_with("HTTP 500"), "{cause}");
    assert_eq!(f.st().jobs_calls, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_prompts_keeps_what_was_done_before_an_error() {
    let f = Fake::with(|s| {
        s.jobs_cancel = true;
        s.pending = strs(&["a"]);
        s.fail_after_cancel = true;
    })
    .await;
    let err = f.client().cancel_prompts(&["zzz", "a"]).await.unwrap_err();
    let Error::CancelFailed {
        prompt_id,
        cancelled,
        ..
    } = &err
    else {
        panic!("{err:?}")
    };
    assert_eq!(prompt_id, "zzz");
    assert_eq!(cancelled, &["a"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_prompts_no_ids_and_empty_id() {
    let f = Fake::new().await;
    let c = f.client();
    assert!(
        c.cancel_prompts(Vec::<String>::new())
            .await
            .unwrap()
            .is_empty()
    );
    assert!(matches!(
        c.cancel_prompts(&["a", ""]).await,
        Err(Error::InvalidArgument(_))
    ));
    assert_eq!(f.st().jobs_calls, 0);
}

// --- jobs API ---

const JOB_DONE: &str = "0f1e2d3c-4b5a-4987-8a6b-5c4d3e2f1a0b";
const JOB_RUNNING: &str = "11111111-2222-4333-8444-555555555555";

fn job_done_json() -> Value {
    json!({
        "id": JOB_DONE, "status": "completed", "priority": 7, "create_time": 1766000000123u64,
        "execution_start_time": 1766000001000u64, "execution_end_time": 1766000002500u64,
        "outputs_count": 1, "previewable_outputs_count": 1,
        "preview_output": {"filename": "x_00001_.png", "subfolder": "", "type": "output", "nodeId": "9", "mediaType": "images"},
        "workflow_id": "wf-1",
        "outputs": {"9": {"images": [{"filename": "x_00001_.png", "subfolder": "", "type": "output"}]}},
        "execution_status": {"status_str": "success", "completed": true, "messages": []},
        "execution_meta": {"9": {"node_id": "9"}},
        "workflow": {"prompt": {"9": {"class_type": "SaveImage"}}, "extra_data": {}},
        "future_field": 1
    })
}

fn ms(t: std::time::SystemTime) -> u128 {
    t.duration_since(UNIX_EPOCH).unwrap().as_millis()
}

#[tokio::test(flavor = "multi_thread")]
async fn jobs_list() {
    let list = json!({"jobs": [
        {"id": JOB_RUNNING, "status": "in_progress", "priority": 8, "create_time": 1766000003000u64, "outputs_count": 0},
        {"id": JOB_DONE, "status": "failed", "priority": -2, "execution_error": {"node_id": "4", "node_type": "KSampler",
            "exception_message": "boom", "exception_type": "RuntimeError", "traceback": ["a"]}, "outputs_count": 0}
    ], "pagination": {"offset": 2, "limit": 2, "total": 9, "has_more": true}})
    .to_string();
    let s = RouteServer::new(&[("/comfy/api/jobs", (200, &list))]).await;
    let c = Client::new(&format!("{}/comfy", s.url)).unwrap();
    let page = c
        .jobs(
            &JobsQuery::new()
                .status(JobStatus::InProgress)
                .status(JobStatus::Failed)
                .workflow_id("wf 1")
                .sort_by(JobSort::Duration)
                .ascending(true)
                .limit(2)
                .offset(2),
        )
        .await
        .unwrap();
    assert_eq!(s.take(), ["GET /comfy/api/jobs"]);
    assert_eq!(
        (page.offset, page.limit, page.total, page.has_more),
        (2, 2, 9, true)
    );
    assert_eq!(page.jobs.len(), 2);
    let (run, failed) = (&page.jobs[0], &page.jobs[1]);
    assert_eq!(run.id, JOB_RUNNING);
    assert_eq!(run.status, JobStatus::InProgress);
    assert_eq!(run.priority, 8);
    assert_eq!(ms(run.created.unwrap()), 1766000003000);
    assert!(
        run.started.is_none()
            && run.failure().is_none()
            && run.outputs.is_none()
            && run.files().is_empty()
    );
    let fl = failed.failure().unwrap();
    assert_eq!(failed.priority, -2);
    assert_eq!(fl.prompt_id, JOB_DONE);
    assert_eq!(fl.node_id, "4");
    assert_eq!(fl.exception_message, "boom");
}

#[tokio::test(flavor = "multi_thread")]
async fn jobs_query_string() {
    let seen = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
    let s2 = seen.clone();
    let url = serve(axum::Router::new().fallback(axum::routing::any(
        move |uri: axum::http::Uri| {
            let s2 = s2.clone();
            async move {
                *s2.lock().unwrap() = uri.query().unwrap_or("").to_string();
                r#"{"jobs": [], "pagination": {}}"#
            }
        },
    )))
    .await;
    let c = Client::new(&url).unwrap();
    c.jobs(&JobsQuery::new()).await.unwrap();
    assert_eq!(*seen.lock().unwrap(), "");
    c.jobs(
        &JobsQuery::new()
            .status(JobStatus::Pending)
            .status(JobStatus::Cancelled)
            .workflow_id("wf 1")
            .sort_by(JobSort::Duration)
            .ascending(true)
            .limit(5)
            .offset(10),
    )
    .await
    .unwrap();
    assert_eq!(
        *seen.lock().unwrap(),
        "status=pending%2Ccancelled&workflow_id=wf+1&sort_by=execution_duration&sort_order=asc&limit=5&offset=10"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn jobs_bad_responses() {
    let s = RouteServer::new(&[
        ("/api/jobs", (200, r#"{"pagination": {}}"#)),
        ("/api/jobs/x/cancel", (200, "{}")),
        ("/api/jobs/y", (200, "[]")),
    ])
    .await;
    let c = Client::new(&s.url).unwrap();
    assert!(matches!(
        c.jobs(&JobsQuery::new()).await,
        Err(Error::UnexpectedResponse(_))
    ));
    assert!(matches!(
        c.cancel_job("x").await,
        Err(Error::UnexpectedResponse(_))
    ));
    assert!(matches!(
        c.job("y").await,
        Err(Error::UnexpectedResponse(_))
    ));
}

#[tokio::test(flavor = "multi_thread")]
async fn job_detail() {
    let done = job_done_json().to_string();
    let s = RouteServer::new(&[
        (&*format!("/api/jobs/{JOB_DONE}"), (200, &done)),
        ("/api/jobs/missing", (404, r#"{"error": "Job not found"}"#)),
    ])
    .await;
    let c = Client::new(&s.url).unwrap();
    let j = c.job(JOB_DONE).await.unwrap().unwrap();
    assert_eq!(j.status, JobStatus::Completed);
    assert_eq!(j.priority, 7);
    assert_eq!(ms(j.created.unwrap()), 1766000000123);
    assert_eq!(ms(j.started.unwrap()), 1766000001000);
    assert_eq!(ms(j.ended.unwrap()), 1766000002500);
    assert_eq!(j.workflow_id, "wf-1");
    assert_eq!(j.previewable_outputs_count, 1);
    assert_eq!(j.preview_output.as_ref().unwrap()["nodeId"], "9");
    let files = j.files();
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].file.filename, "x_00001_.png");
    assert!(j.execution_status.is_some() && j.execution_meta.is_some() && j.workflow.is_some());
    assert_eq!(j.raw["future_field"], 1);
    assert!(c.job("missing").await.unwrap().is_none());
    assert!(matches!(c.job("").await, Err(Error::InvalidArgument(_))));
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_jobs_calls() {
    let s = RouteServer::new(&[
        (
            &*format!("/api/jobs/{JOB_RUNNING}/cancel"),
            (200, r#"{"cancelled": true}"#),
        ),
        ("/api/jobs/cancel", (200, r#"{"cancelled": false}"#)),
    ])
    .await;
    let c = Client::new(&s.url).unwrap();
    assert!(c.cancel_job(JOB_RUNNING).await.unwrap());
    assert!(!c.cancel_jobs(&[JOB_RUNNING, JOB_DONE]).await.unwrap());
    let log = s.log.lock().unwrap().clone();
    assert_eq!(log[0].0, format!("POST /api/jobs/{JOB_RUNNING}/cancel"));
    assert_eq!(log[1].0, "POST /api/jobs/cancel");
    assert_eq!(
        serde_json::from_slice::<Value>(&log[1].1).unwrap(),
        json!({"job_ids": [JOB_RUNNING, JOB_DONE]})
    );
    drop(log);
    s.take();
    // Malformed ids are caught before anything is sent; no ids sends nothing.
    let err = c
        .cancel_jobs(&[JOB_RUNNING, "NOT-A-UUID"])
        .await
        .unwrap_err();
    assert!(
        matches!(&err, Error::InvalidArgument(m) if m.contains("NOT-A-UUID")),
        "{err:?}"
    );
    assert!(!c.cancel_jobs(Vec::<String>::new()).await.unwrap());
    assert!(matches!(
        c.cancel_job("").await,
        Err(Error::InvalidArgument(_))
    ));
    assert!(s.take().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn jobs_unsupported() {
    let s = RouteServer::new(&[
        ("/api/jobs", (405, "Method Not Allowed")),
        ("/api/jobs/cancel", (405, "")),
    ])
    .await;
    let c = Client::new(&s.url).unwrap();
    assert!(
        c.jobs(&JobsQuery::new())
            .await
            .unwrap_err()
            .is_jobs_unsupported()
    );
    assert!(c.job(JOB_DONE).await.unwrap_err().is_jobs_unsupported());
    assert!(
        c.cancel_job(JOB_DONE)
            .await
            .unwrap_err()
            .is_jobs_unsupported()
    );
    assert!(
        c.cancel_jobs(&[JOB_DONE])
            .await
            .unwrap_err()
            .is_jobs_unsupported()
    );
    // A proxy's JSON 404 for a single job is not "job not found".
    let p = RouteServer::new(&[(
        &*format!("/api/jobs/{JOB_DONE}"),
        (404, r#"{"error": "no route"}"#),
    )])
    .await;
    let c = Client::new(&p.url).unwrap();
    assert!(c.job(JOB_DONE).await.unwrap_err().is_jobs_unsupported());
}

// --- routes ---

const STATS: &str = r#"{"system": {"comfyui_version": "0.3.40"}, "devices": []}"#;
const EMPTY_QUEUE: &str = r#"{"queue_running": [], "queue_pending": []}"#;

#[tokio::test(flavor = "multi_thread")]
async fn routes_use_api_prefix() {
    let s = RouteServer::new(&[
        ("/comfy/api/queue", (200, EMPTY_QUEUE)),
        ("/comfy/api/system_stats", (200, STATS)),
    ])
    .await;
    let c = Client::new(&format!("{}/comfy/", s.url)).unwrap();
    c.queue().await.unwrap();
    assert_eq!(s.take(), ["GET /comfy/api/queue"]);
    assert!(
        c.view_url(&FileRef::new("a.png", ""))
            .as_str()
            .contains("/comfy/api/view?")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn routes_fall_back_on_old_server() {
    let s = RouteServer::new(&[
        ("/system_stats", (200, STATS)),
        ("/queue", (200, EMPTY_QUEUE)),
        ("/prompt", (200, r#"{"prompt_id": "p1", "number": 1}"#)),
        ("/view", (200, "PNG")),
    ])
    .await;
    let c = Client::new(&s.url).unwrap();
    let q = c
        .queue_prompt(&save_wf(), &QueueOptions::new())
        .await
        .unwrap();
    assert_eq!(q.prompt_id, "p1");
    let log = s.log.lock().unwrap().clone();
    let paths: Vec<&str> = log.iter().map(|(p, _)| p.as_str()).collect();
    assert_eq!(
        paths,
        [
            "POST /api/prompt",
            "GET /api/system_stats",
            "GET /system_stats",
            "POST /prompt"
        ]
    );
    assert!(!log[0].1.is_empty());
    assert_eq!(log[0].1, log[3].1);
    s.take();
    c.queue().await.unwrap();
    assert_eq!(
        &c.view(&FileRef::new("a.png", "")).await.unwrap()[..],
        b"PNG"
    );
    assert_eq!(s.take(), ["GET /queue", "GET /view"]);
    assert!(
        !c.view_url(&FileRef::new("a.png", ""))
            .as_str()
            .contains("/api/")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn routes_upload_falls_back_with_full_body() {
    let s = RouteServer::new(&[
        ("/system_stats", (200, STATS)),
        (
            "/upload/image",
            (
                200,
                r#"{"name": "cat.png", "subfolder": "", "type": "input"}"#,
            ),
        ),
    ])
    .await;
    let c = Client::new(&s.url).unwrap();
    let r = c
        .upload_image(&b"PNGDATA"[..], "cat.png", &UploadOptions::new())
        .await
        .unwrap();
    assert_eq!(r.filename, "cat.png");
    let log = s.log.lock().unwrap().clone();
    assert_eq!(log.last().unwrap().0, "POST /upload/image");
    assert!(String::from_utf8_lossy(&log.last().unwrap().1).contains("\r\n\r\nPNGDATA\r\n"));
}

#[tokio::test(flavor = "multi_thread")]
async fn routes_real_not_found_checks_once() {
    let s = RouteServer::new(&[("/api/system_stats", (200, STATS))]).await;
    let c = Client::new(&s.url).unwrap();
    for _ in 0..2 {
        assert_eq!(
            c.view(&FileRef::new("gone.png", ""))
                .await
                .unwrap_err()
                .status(),
            Some(404)
        );
    }
    assert_eq!(
        s.take(),
        ["GET /api/view", "GET /api/system_stats", "GET /api/view"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn routes_success_settles_without_check() {
    let s = RouteServer::new(&[("/api/system_stats", (200, STATS))]).await;
    let c = Client::new(&s.url).unwrap();
    c.system_stats().await.unwrap();
    assert!(c.models("nope").await.is_err());
    assert_eq!(s.take(), ["GET /api/system_stats", "GET /api/models/nope"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn routes_unclear_check_stays_open() {
    let s = RouteServer::new(&[
        ("/api/system_stats", (401, "")),
        ("/system_stats", (200, "<html>login</html>")),
    ])
    .await;
    let c = Client::new(&s.url).unwrap();
    for _ in 0..2 {
        assert!(c.queue().await.is_err());
    }
    assert_eq!(
        s.take(),
        [
            "GET /api/queue",
            "GET /api/system_stats",
            "GET /api/queue",
            "GET /api/system_stats"
        ]
    );
    let s2 = RouteServer::new(&[("/system_stats", (200, "<html>login</html>"))]).await;
    let c2 = Client::new(&s2.url).unwrap();
    assert!(c2.queue().await.is_err());
    assert_eq!(
        s2.take(),
        [
            "GET /api/queue",
            "GET /api/system_stats",
            "GET /system_stats"
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn routes_jobs_never_fall_back() {
    let s = RouteServer::new(&[("/system_stats", (200, STATS))]).await;
    let c = Client::new(&s.url).unwrap();
    assert!(
        c.jobs(&JobsQuery::new())
            .await
            .unwrap_err()
            .is_jobs_unsupported()
    );
    assert_eq!(s.take(), ["GET /api/jobs"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn routes_concurrent_first_calls_on_old_server() {
    let s = RouteServer::new(&[
        ("/comfy/system_stats", (200, STATS)),
        ("/comfy/queue", (200, EMPTY_QUEUE)),
    ])
    .await;
    let c = Client::new(&format!("{}/comfy", s.url)).unwrap();
    let mut tasks = Vec::new();
    for _ in 0..8 {
        let c = c.clone();
        tasks.push(tokio::spawn(async move { c.queue().await }));
    }
    for t in tasks {
        t.await.unwrap().unwrap();
    }
    c.queue().await.unwrap();
    assert_eq!(s.take().last().unwrap(), "GET /comfy/queue");
}

#[tokio::test(flavor = "multi_thread")]
async fn routes_not_found_keeps_body() {
    let s = RouteServer::new(&[
        ("/api/system_stats", (200, STATS)),
        (
            "/api/models/nope",
            (404, r#"{"error": "folder not found"}"#),
        ),
    ])
    .await;
    let c = Client::new(&s.url).unwrap();
    let Error::Http(h) = c.models("nope").await.unwrap_err() else {
        panic!()
    };
    assert!(h.body.contains("folder not found"), "{h:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn path_segments_are_escaped() {
    let s = RouteServer::new(&[("/api/system_stats", (200, STATS))]).await;
    let c = Client::new(&s.url).unwrap();
    c.system_stats().await.unwrap();
    s.take();
    let _ = c.history_for("a b/c?d").await;
    assert_eq!(s.take(), ["GET /api/history/a%20b%2Fc%3Fd"]);
    for bad in ["", ".", ".."] {
        assert!(
            matches!(c.history_for(bad).await, Err(Error::InvalidArgument(_))),
            "{bad:?}"
        );
    }
    assert!(s.take().is_empty());
}
