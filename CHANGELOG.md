# Changelog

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
