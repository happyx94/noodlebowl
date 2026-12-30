mod common;

use std::sync::{Arc, Mutex};

use axum::Router;
use axum::body::Bytes;
use axum::http::{HeaderMap, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use serde_json::{Value, json};

use common::serve;
use noodlebowl::{Client, Error, UserFileOptions, UserFilesOptions};

#[derive(Default, Clone)]
struct Seen {
    method: String,
    uri: String,
    content_type: String,
    body: Vec<u8>,
}

type Reply = Arc<dyn Fn(&Seen) -> Response + Send + Sync>;

async fn fake(
    reply: impl Fn(&Seen) -> Response + Send + Sync + 'static,
) -> (Client, Arc<Mutex<Vec<Seen>>>) {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let reply: Reply = Arc::new(reply);
    let s2 = seen.clone();
    let app = Router::new().fallback(any(
        move |method: Method, uri: Uri, headers: HeaderMap, body: Bytes| {
            let seen = s2.clone();
            let reply = reply.clone();
            async move {
                let s = Seen {
                    method: method.to_string(),
                    uri: uri.to_string(),
                    content_type: headers
                        .get("content-type")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_string(),
                    body: body.to_vec(),
                };
                if uri.path() == "/api/system_stats" {
                    return axum::Json(json!({"system": {}, "devices": []})).into_response();
                }
                let r = reply(&s);
                seen.lock().unwrap().push(s);
                r
            }
        },
    ));
    let url = serve(app).await;
    (Client::new(&url).unwrap(), seen)
}

fn json_reply(v: Value) -> Response {
    axum::Json(v).into_response()
}

#[tokio::test]
async fn list_paths_include_the_folder() {
    let (c, seen) = fake(|_| {
        json_reply(json!([
            {"path": "a.json", "size": 3, "modified": 1700000000123.0},
            {"path": "sub/b.json", "size": 2, "modified": 1700000000000.0, "created": 1600000000000.0}
        ]))
    })
    .await;
    let files = c
        .user_files("workflows/", &UserFilesOptions::new().recurse(true))
        .await
        .unwrap();
    let paths: Vec<&str> = files.iter().map(|f| f.path.as_str()).collect();
    assert_eq!(paths, ["workflows/a.json", "workflows/sub/b.json"]);
    assert_eq!(files[0].size, 3);
    assert!(files[0].created.is_none() && files[1].created.is_some());
    let s = seen.lock().unwrap()[0].clone();
    assert_eq!(s.method, "GET");
    assert_eq!(
        s.uri,
        "/api/userdata?dir=workflows%2F&full_info=true&recurse=true"
    );
}

#[tokio::test]
async fn list_rejects_odd_answers() {
    let (c, _) = fake(|s| {
        if s.uri.contains("dir=null") {
            json_reply(Value::Null)
        } else {
            json_reply(json!([{"size": 1}]))
        }
    })
    .await;
    let o = UserFilesOptions::new();
    assert!(matches!(
        c.user_files("null", &o).await.unwrap_err(),
        Error::UnexpectedResponse(_)
    ));
    assert!(matches!(
        c.user_files("x", &o).await.unwrap_err(),
        Error::UnexpectedResponse(_)
    ));
}

#[tokio::test]
async fn write_sends_raw_bytes_and_refuses_overwrite_by_default() {
    let (c, seen) = fake(|s| {
        if s.uri.contains("overwrite=false") {
            (StatusCode::CONFLICT, "File already exists").into_response()
        } else {
            json_reply(json!({"path": "workflows/my flow.json", "size": 2, "modified": 1.0}))
        }
    })
    .await;
    let err = c
        .write_user_file("workflows/my flow.json", "{}", &UserFileOptions::new())
        .await
        .unwrap_err();
    match &err {
        Error::UserFileExists(h) => assert_eq!(h.message, "HTTP 409: File already exists"),
        other => panic!("{other:?}"),
    }
    assert_eq!(err.status(), Some(409));
    let f = c
        .write_user_file(
            "workflows/my flow.json",
            "{}",
            &UserFileOptions::new().overwrite(true),
        )
        .await
        .unwrap();
    assert_eq!(f.path, "workflows/my flow.json");
    let seen = seen.lock().unwrap();
    assert_eq!(
        seen[0].uri,
        "/api/userdata/workflows%2Fmy%20flow.json?full_info=true&overwrite=false"
    );
    assert_eq!(
        seen[1].uri,
        "/api/userdata/workflows%2Fmy%20flow.json?full_info=true"
    );
    assert_eq!(seen[1].method, "POST");
    assert_eq!(seen[1].content_type, "application/octet-stream");
    assert_eq!(seen[1].body, b"{}");
}

#[tokio::test]
async fn move_and_delete() {
    let (c, seen) = fake(|s| match s.method.as_str() {
        "DELETE" => (StatusCode::NOT_FOUND, "").into_response(),
        _ => json_reply(json!({"path": "b/c.json", "size": 1})),
    })
    .await;
    let f = c
        .move_user_file("a.json", "b/c.json", &UserFileOptions::new())
        .await
        .unwrap();
    assert_eq!(f.path, "b/c.json");
    let err = c.delete_user_file("a.json").await.unwrap_err();
    assert!(matches!(err, Error::UserFileNotFound(_)), "{err:?}");
    let seen = seen.lock().unwrap();
    assert_eq!(
        seen[0].uri,
        "/api/userdata/a.json/move/b%2Fc.json?full_info=true&overwrite=false"
    );
    assert!(seen[0].body.is_empty());
    assert_eq!(seen[1].method, "DELETE");
}

#[tokio::test]
async fn reason_phrase_is_kept_when_the_body_is_empty() {
    let (c, _) = fake(|_| {
        let mut r = StatusCode::BAD_REQUEST.into_response();
        r.extensions_mut()
            .insert(hyper::ext::ReasonPhrase::from_static(b"Invalid filename"));
        r
    })
    .await;
    let err = c
        .write_user_file("a.json", "{}", &UserFileOptions::new())
        .await
        .unwrap_err();
    match err {
        Error::Http(h) => assert_eq!(h.message, "HTTP 400: Invalid filename"),
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn bad_paths_and_ids_are_caught_before_sending() {
    let (c, seen) = fake(|_| json_reply(json!({}))).await;
    let o = UserFileOptions::new();
    for p in ["", "/etc/passwd", ".", ".."] {
        assert!(matches!(
            c.read_user_file(p).await.unwrap_err(),
            Error::InvalidArgument(_)
        ));
        assert!(matches!(
            c.delete_user_file(p).await.unwrap_err(),
            Error::InvalidArgument(_)
        ));
        assert!(matches!(
            c.write_user_file(p, "", &o).await.unwrap_err(),
            Error::InvalidArgument(_)
        ));
        assert!(matches!(
            c.move_user_file("a", p, &o).await.unwrap_err(),
            Error::InvalidArgument(_)
        ));
        assert!(matches!(
            c.user_files(p, &UserFilesOptions::new()).await.unwrap_err(),
            Error::InvalidArgument(_)
        ));
    }
    assert!(matches!(
        c.setting("").await.unwrap_err(),
        Error::InvalidArgument(_)
    ));
    assert!(matches!(
        c.set_setting("", 1).await.unwrap_err(),
        Error::InvalidArgument(_)
    ));
    assert!(matches!(
        c.set_settings(vec![1]).await.unwrap_err(),
        Error::InvalidArgument(_)
    ));
    assert!(seen.lock().unwrap().is_empty());
}

#[tokio::test]
async fn settings_calls() {
    let (c, seen) = fake(|s| match (s.method.as_str(), s.uri.as_str()) {
        ("GET", "/api/settings") => json_reply(json!({"Comfy.ColorPalette": "dark"})),
        ("GET", "/api/settings/Unset") => json_reply(Value::Null),
        ("GET", _) => json_reply(json!({"n": 3})),
        _ => StatusCode::OK.into_response(),
    })
    .await;
    let all = c.settings().await.unwrap();
    assert_eq!(all["Comfy.ColorPalette"], "dark");
    assert_eq!(c.setting("Unset").await.unwrap(), None);
    assert_eq!(c.setting("A.B").await.unwrap(), Some(json!({"n": 3})));
    c.set_setting("A.B", vec![1, 2]).await.unwrap();
    let mut m = serde_json::Map::new();
    m.insert("X".into(), json!(true));
    c.set_settings(&m).await.unwrap();
    let seen = seen.lock().unwrap();
    assert_eq!(seen[3].uri, "/api/settings/A.B");
    assert_eq!(seen[3].body, b"[1,2]");
    assert_eq!(seen[4].uri, "/api/settings");
    assert_eq!(seen[4].body, br#"{"X":true}"#);
}
