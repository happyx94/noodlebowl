# noodlebowl

[![crates.io](https://img.shields.io/crates/v/noodlebowl.svg)](https://crates.io/crates/noodlebowl)
[![docs.rs](https://docs.rs/noodlebowl/badge.svg)](https://docs.rs/noodlebowl)
[![CI](https://github.com/happyx94/noodlebowl/actions/workflows/ci.yml/badge.svg)](https://github.com/happyx94/noodlebowl/actions/workflows/ci.yml)

Async Rust client for a self-hosted [ComfyUI](https://github.com/Comfy-Org/ComfyUI) server. Queue a workflow, follow its progress over the websocket, then download the outputs. Built on tokio and reqwest.

Unofficial. Not affiliated with or endorsed by Comfy Org. It talks to the server API that a ComfyUI install serves on port 8188.

```toml
[dependencies]
noodlebowl = "0.3"
tokio = { version = "1", features = ["fs", "macros", "rt-multi-thread"] }
```

## Run a workflow

Export the workflow from ComfyUI with **Workflow > Export (API)**. The regular save format is for the editor and the server won't run it.

```rust,no_run
use noodlebowl::{Client, Event, RunOptions, Workflow};

#[tokio::main]
async fn main() -> noodlebowl::Result<()> {
    let client = Client::new("http://gpu.example.com:8188")?;

    let mut wf: Workflow = std::fs::read_to_string("workflow_api.json")?.parse()?;
    wf.set("6", "text", "a lighthouse at dusk, oil painting")?;
    wf.set("3", "seed", 42)?;

    let opts = RunOptions::new().on_event(|e| {
        if let Event::Progress { node_id, value, max, .. } = e {
            println!("{node_id}: {value}/{max}");
        }
        Ok(())
    });
    let entry = client.run(&wf, opts).await?;

    for out in entry.files_of_kind("images") {
        // The name comes from the server, so keep only the last part.
        let Some(name) = std::path::Path::new(&out.file.filename).file_name() else { continue };
        let mut f = tokio::fs::File::create(name).await?;
        client.download(&out.file, &mut f).await?;
    }
    Ok(())
}
```

`run` opens its own websocket, queues the prompt, waits for it to finish and returns the history entry. If the socket can't connect or drops, it polls `/history` instead. The errors to match on:

- `Error::PromptRejected` when validation fails, with the per-node errors
- `Error::ExecutionFailed` when a node fails
- `Error::ExecutionInterrupted` when the prompt is interrupted
- `Error::PromptLost` if the prompt vanishes from the queue without history
- `Error::Cancelled` when the token passed with `RunOptions::cancel` fires
- `Error::Callback` when `on_event` returns an error

If the run ends early (the token fires, `on_event` returns an error, the network drops) the prompt is cancelled on the server. Dropping the future does the same in a spawned task. On ComfyUI 0.26.0 and newer that's the jobs API's cancel call, which the server checks and acts on in one step. On older servers the prompt is taken off the queue, and if it's already running it gets interrupted by its prompt id, only after checking it's the one running. Servers from 0.3.57 on also check the id on their side. Older ones don't, so there's a small window where a job that just started could be hit.

If the queue request failed or was cut off before its reply came back, the prompt may still reach the server. Cleanup checks for it twice, at about 0.3s and again at about 0.6s or later. A prompt that shows up after that can still run. A 4xx answer means the request was turned away, so cleanup makes one quick pass instead. Either way cleanup gives up after about 10s if the server stops answering. Single failed history or queue checks (a timeout, a 5xx from a proxy) are retried.

Node ids are strings from the exported file. When you don't want to hard-code them, `nodes_of_class("KSampler")` and `nodes_titled("Positive")` look them up. Titles come from `_meta.title`, so renaming a node in the editor gives it a stable handle. Numbers are kept as written, so seeds up to `u64::MAX` survive a round trip.

## Images in

```rust,ignore
let r = client.upload_image(png_bytes, "cat.png", &UploadOptions::new()).await?;
wf.set("10", "image", r.input_path())?; // a LoadImage node
```

The server can rename the upload when a file with that name exists, so use the returned ref. `input_path` includes the subfolder when there is one. `upload_mask` uploads a mask for an image already on the server; if that image doesn't exist the server still answers 200 but writes nothing.

## Events

```rust,ignore
let mut events = client.events().await?;
while let Some(e) = events.next().await? {
    match e {
        Event::Executing { node_id: Some(n), .. } => println!("running node {n}"),
        Event::Preview { mime_type, data, .. } => show_preview(&mime_type, &data),
        Event::ExecutionError(f) => println!("{f}"),
        _ => {}
    }
}
```

`next` returns `Ok(None)` when the server closed the socket. Call `close` or drop the stream to close it. The server keeps one socket per client id and a second one silently takes over, so open it once per `Client`. `run` uses a separate id and doesn't clash. The server sends prompt events to the socket whose client id queued the prompt, so prompts queued with `queue_prompt` on the same client show up there. Messages the crate doesn't model yet arrive as `Event::Unknown` with the raw data.

## Other calls

Core calls go to the `/api` paths, which every tagged ComfyUI release serves; ComfyUI 0.50.0 deprecates the unprefixed copies. On a server or proxy that only answers the old paths, the first 404 makes the client check `/system_stats` and use the old paths from then on. The websocket stays at `/ws`.

| Call | Endpoint |
| --- | --- |
| `queue_prompt` | `POST /api/prompt` |
| `queue`, `delete_from_queue`, `clear_queue` | `/api/queue` |
| `interrupt` | `POST /api/interrupt` |
| `cancel_prompt`, `cancel_prompts` | `POST /api/jobs/{id}/cancel`, or `/api/queue` and `/api/interrupt` on older servers |
| `history`, `history_for`, `delete_history`, `clear_history` | `/api/history` |
| `view`, `download`, `view_url` | `GET /api/view` |
| `upload_image`, `upload_mask` | `/api/upload/image`, `/api/upload/mask` |
| `object_info`, `object_info_for` | `/api/object_info` |
| `system_stats` | `/api/system_stats` |
| `model_folders`, `models`, `model_metadata`, `embeddings` | `/api/models`, `/api/view_metadata`, `/api/embeddings` |
| `free` | `POST /api/free` |
| `jobs`, `job`, `cancel_job`, `cancel_jobs` | `/api/jobs` |
| `user_files`, `read_user_file`, `write_user_file`, `move_user_file`, `delete_user_file` | `/api/userdata` |
| `settings`, `setting`, `set_setting`, `set_settings` | `/api/settings` |

JSON answers and `view` are read into memory up to 256 MiB; change that with `ClientBuilder::max_response_size`. `download` streams to any `AsyncWrite` and has no limit, so use it for big files.

Responses that vary a lot between servers and custom nodes (`object_info`, history `raw`, node outputs) come back as `serde_json` values.

## Cancelling a prompt

```rust,ignore
let cancelled = client.cancel_prompt(&prompt_id).await?;
```

`cancel_prompt` stops a prompt whether it's waiting or running, on any server. It uses the jobs API's cancel call where the server has it (0.26.0 on). Older servers get a queue delete plus an interrupt by id, which only stops that prompt from 0.3.57 on. A 404 or 405 from the jobs call (for a UUID prompt id) switches the client to the older calls for good. On servers that check the id, a running prompt is waited on: the call returns once the server no longer lists it as running, resending the cancel meanwhile, for up to about 5s. A finished or unknown id gives `false`, not an error. An error doesn't mean nothing was cancelled, since a later step can fail after an earlier one went through.

`cancel_prompts(&ids)` returns the ids that had something to cancel. It goes through `cancel_prompt` for each one, pending prompts first in the order they would run and a running one last, so stopping one doesn't hand the worker to another prompt from the list. It stops at the first error with `Error::CancelFailed`, which lists what it cancelled before that.

## Jobs

ComfyUI 0.6.0 added a jobs API that lists queued, running and finished prompts in one place, with filters and paging. The job id is the prompt id.

```rust,ignore
let page = client
    .jobs(&JobsQuery::new().status(JobStatus::Pending).status(JobStatus::InProgress).limit(20))
    .await?;
for j in &page.jobs {
    println!("{} {:?} {:?}", j.id, j.status, j.created);
}

if let Some(j) = client.job(&prompt_id).await? {
    println!("{:?} {} files", j.status, j.files().len());
}
```

`job` adds outputs for finished jobs, and `files` lists them like a history entry does. `cancel_job` and `cancel_jobs` interrupt a running job or take a pending one off the queue. `cancel_jobs` only takes lowercase UUIDs, like the server, and checks them before sending. The list and single-job calls need ComfyUI 0.6.0 or newer, the `cancelled` status 0.9.0 and the cancel calls 0.26.0. On an older server the calls fail with `Error::JobsUnsupported`.

## Saved workflows and other user files

ComfyUI keeps each user's files in a user data folder on the server: the workflows saved from the web app (under `workflows/`), `comfy.settings.json`, templates and so on. These calls read and write that folder, so you can back up saved workflows, push a workflow into a server's sidebar, or clean up old ones.

```rust,ignore
use noodlebowl::{Error, UserFileOptions, UserFilesOptions};

let files = match client.user_files("workflows", &UserFilesOptions::new().recurse(true)).await {
    Ok(files) => files,
    Err(Error::UserFileNotFound(_)) => Vec::new(), // nothing saved yet; the folder comes with the first save
    Err(e) => return Err(e),
};
for f in &files {
    let data = client.read_user_file(&f.path).await?; // f.path includes "workflows/"
    let dst = std::path::Path::new("backup").join(&f.path);
    std::fs::create_dir_all(dst.parent().unwrap())?;
    std::fs::write(dst, &data)?;
}

// Shows up in the web app's workflow sidebar. Fails with Error::UserFileExists if the file
// is already there; pass UserFileOptions::new().overwrite(true) to replace it.
client.write_user_file("workflows/portrait.json", raw, &UserFileOptions::new()).await?;
```

`move_user_file` renames or moves a file and `delete_user_file` removes one. Write and move create missing folders, and neither replaces an existing file unless `overwrite` is set. With `overwrite` set, moving onto an existing folder puts the file inside it; without it you get `Error::UserFileExists`. Listing or writing creates the parent folders of the path on the server even when the call fails, and listing a path that is a file gives an empty list. Paths are relative to the user folder; an empty one, `.`, `..` or one starting with `/` gives `Error::InvalidArgument`, and the server refuses paths that lead outside the folder with a 403. A missing file or folder gives `Error::UserFileNotFound`. A proxy that doesn't forward these paths also answers 404, so it ends up there too. `read_user_file` reads into memory up to `max_response_size`.

Workflows saved from the web app are in the UI format (nodes and links), not the API format that `run` takes. Use the web app's "Export (API)" for a workflow you want to run from code.

Settings are the web app's settings, keyed by id:

```rust,ignore
let palette = client.setting("Comfy.ColorPalette").await?; // None if not set
client.set_setting("Comfy.ColorPalette", "dark").await?;
```

On a server started with `--multi-user`, ComfyUI picks the user from the `Comfy-User` header, so pass it with `ClientBuilder::header("Comfy-User", id)`. Without that flag every request uses the default user. With it, an id the server doesn't know gets an error, not the default user's files.

`setting` returns `None` both for a setting that was never set and one set to null; there's no call to remove a setting. The server rewrites the whole settings file on each save without a lock, so two saves at the same time can lose one change.

A `/` inside a path is sent as `%2F`, the way the web app sends it. Avoid a `%` followed by two hex digits in file and folder names (`50%25.json`, say): ComfyUI decodes those twice. Errors keep the server's reason phrase when the body is empty, so a file name the file system refuses reads `HTTP 400: Invalid filename...`.

## Auth and proxies

ComfyUI has no auth of its own. If yours sits behind a reverse proxy that needs a header, pass it:

```rust,ignore
let client = Client::builder("https://example.com/comfy")
    .header("Authorization", format!("Bearer {token}"))
    .build()?;
```

The headers go on every request, including the websocket upgrade. A path prefix in the base URL is kept for every call. Redirects are only followed within the same scheme, host and port; a redirect anywhere else comes back as `Error::Http` with the 3xx status, so the headers never leave the origin. Base URLs with user info, a query or a fragment are refused, and no error message repeats the base URL. `view_url` is a plain URL and doesn't carry the headers.

## TLS

rustls is on by default. It uses aws-lc-rs, which builds C code, so some targets need cmake and a C toolchain. For the platform TLS stack use `default-features = false, features = ["native-tls"]`. With neither, only `http://` servers work.

## Compatibility

- Rust 1.85 or newer.
- Tested in CI against ComfyUI v0.50.0 on CPU: upload, run, websocket events, download, a rejected prompt, cancelling a run while it runs or waits in the queue, a queue request that lands after cleanup's first pass (on the jobs API and the older calls), runs without a websocket, the jobs API, `cancel_prompt` and `cancel_prompts`, and user data files and settings.

## Other languages

| Language | Library |
| --- | --- |
| Go | [noodlewok](https://github.com/happyx94/noodlewok) |
| Swift | [noodleladle](https://github.com/happyx94/noodleladle) |
| Kotlin | [noodlepot](https://github.com/happyx94/noodlepot) |

## License

Apache-2.0. ComfyUI is a trademark of Comfy Org.
