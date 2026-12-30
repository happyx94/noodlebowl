# Changelog

## 0.3.0 (2026-12-30)

- `model_metadata` reads the metadata block of a `.safetensors` model file through `/api/view_metadata`. Values that aren't strings come back as JSON text. A missing file, a name that doesn't end in `.safetensors` or a file without metadata gives a 404 `Error::Http`.
- A new integration test reads a small fixture model from `models/loras` on a real ComfyUI.

## 0.2.0 (2026-12-30)

- Saved workflows and other user data files: `user_files` lists a folder such as `workflows` (optionally with subfolders) and returns paths you can pass straight back; `read_user_file`, `write_user_file`, `move_user_file` and `delete_user_file` work on single files. Write and move don't replace an existing file unless `UserFileOptions::overwrite` is set. A missing file gives `Error::UserFileNotFound`, a refused overwrite `Error::UserFileExists`; both carry the `HttpError`. An empty path, `.`, `..` or one starting with `/` gives `Error::InvalidArgument`. Moving onto an existing folder needs `overwrite`, like moving onto a file. Errors keep the server's reason phrase (such as "Invalid filename") when the body is empty.
- Web app settings: `settings`, `setting`, `set_setting` and `set_settings`.
- Two new integration tests cover both against a real ComfyUI, including a path with a space and a non-ASCII letter, overwrites, refused overwrites, a path outside the user folder and a name the file system refuses.

## 0.1.0 (2026-12-29)

First release. A port of the Go client [noodlewok](https://github.com/happyx94/noodlewok):

- Queue prompts with your own prompt id, at the front of the queue or not, and wait for them with `Client::run`. It follows the websocket and falls back to polling `/history` when there's no socket.
- Typed websocket events, with `Event::Unknown` for anything new.
- History, outputs, `/view` downloads and image and mask uploads.
- Queue, interrupt, `object_info`, `system_stats`, models and `free`.
- The jobs API (list, single job, cancel, batch cancel).
- `cancel_prompt` and `cancel_prompts` on any server version. A run that ends early cancels its prompt the same way, within about 10s.
- Bodies read into memory are capped at 256 MiB by default (`ClientBuilder::max_response_size`); `download` streams with no cap.
- Core calls use the `/api` paths and fall back to the old unprefixed ones on servers that only have those.
