# Contributing

Bug reports and PRs are welcome. Small PRs on one topic are easiest to review.

- Bugs: use the bug report form. It asks for the versions we need and a small example.
- New API or a behavior change: open an issue first so we can agree on the shape.
- Add a test for what you change, and a line under `Unreleased` in `CHANGELOG.md`.

## Running the checks

Rust 1.85 is the oldest supported version. These are the checks CI runs:

```sh
cargo fmt --all --check
cargo clippy --all-targets -- -D warnings
cargo test
cargo doc --no-deps
```

The integration tests need a running ComfyUI server. The `integration` job in `.github/workflows/ci.yml` shows how CI starts one.

## Security

Please report security problems privately, as described in [SECURITY.md](SECURITY.md).
