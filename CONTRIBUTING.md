# Contributing to Xberg Temporal

Welcome! This fork is a **Rust-only, Temporal + S3/MinIO** distribution of Xberg.

## Prerequisites

- [Git](https://git-scm.com/)
- [rustup](https://rustup.rs/) with stable Rust (1.99+, Rust 2024 edition — see [rust-toolchain.toml](rust-toolchain.toml))
- Native build tools for full-feature builds (`--features all`): `cmake`, `g++`, `clang`, `pkg-config`
- For live integration testing: a running **Temporal Server** and **S3/MinIO** bucket, configured in one of:
  - [Dopbase](https://github.com/dophq/dopbase): run `dopbase connect <server URL>`, `dopbase login` and `dopbase init <project>/<environment>` once, then prefix commands with `dopbase run --`. Stored values replace exported ones unless you pass `--preserve-env <KEY>`, and a leftover `.env` still fills in missing keys.
  - `.env`: copy it from [.env.example](.env.example) and run commands without the prefix.

  `dopbase.json` and `.env` are gitignored and must never be committed.

## Workspace Structure

- `crates/xberg` — Core document extraction, OCR, layout, chunking, embeddings, redaction, REST API, MCP, and the 6 pure pipeline stages (`crates/xberg/src/core/pipeline/stages.rs`)
- `crates/xberg-temporal` — Temporal workflows, activities, worker runtime, S3/MinIO `BlobStore` & cache, lossless snapshots, and `PipelineExecutor` implementation
- `crates/xberg-cli` — `xberg` binary (`worker`, `serve`, `mcp`, `extract`, `batch`, `job`, `chunk`, `embed`, `cache`, etc.)
- `crates/xberg-{native-pdf,pdfium-render,tesseract,paddle-ocr,candle-ocr,gliner,libwpd}` — Supporting native Rust extraction/ML crates
- `docker/` & `charts/xberg/` — Container builds, `docker-compose.temporal.yml`, and Kubernetes Helm chart

## Common Commands

```bash
# Fast check / unit tests (slim pure-Rust feature profile)
cargo check -p xberg-cli --no-default-features \
  --features "formats-no-heic,analysis,api,mcp,mcp-http,core-cli,redaction"
cargo test -p xberg-temporal --lib

# Full-feature build (requires cmake, g++, clang, pkg-config)
cargo build -p xberg-cli --features all

# Live end-to-end Temporal + MinIO test suite (without Dopbase, set up .env and drop `dopbase run --`)
dopbase run -- cargo test -p xberg-temporal --test live_temporal_e2e -- --ignored --nocapture

# Formatting & lints
cargo fmt --all -- --check
cargo clippy -p xberg-temporal --all-targets

# Reclaim disk space after switching feature profiles (target/ can grow >20 GB)
cargo clean
```

## Branching & Upstream Sync Workflow

This repository uses a two-branch trunk model so we can stay cleanly aligned with upstream [xberg-io/xberg](https://github.com/xberg-io/xberg) without mixing Temporal code into upstream history:

- **`main` (read-only upstream mirror):** Tracks `upstream/main` strictly fast-forward. **Never** commit Temporal changes to `main` or open PRs targeting `main`.
- **`temporal` (primary production trunk):** The default development and release branch for Xberg Temporal. All PRs target **`temporal`**.
- **Working branches (`feat/*`, `fix/*`, `chore/*`, `docs/*`, `sync/*`):** Always branch from `temporal` and open a Pull Request back into `temporal`.

### Day-to-Day Feature / Fix Workflow
```bash
git checkout temporal
git pull origin temporal
git checkout -b feat/my-feature
# ... make changes, run tests ...
git push -u origin feat/my-feature
# Open PR targeting `temporal` (NOT `main`)
```

### Pulling & Selectively Syncing Upstream Xberg Updates
Do **not** run `git merge main` into `temporal` (polyglot bindings were stripped from `temporal`, so full merges create unnecessary delete/modify conflicts). Instead, fast-forward `main` and **precision cherry-pick** only the relevant Rust core/extractor/OCR commits:

```bash
# 1. Fast-forward `main` from upstream (once: git remote add upstream https://github.com/xberg-io/xberg.git)
git fetch upstream
git checkout main
git merge --ff-only upstream/main
git push origin main

# 2. Review new upstream Rust core commits since the last audited commit
git log --oneline <last-audited-sha>..main -- \
  crates/xberg crates/xberg-native-pdf crates/xberg-paddle-ocr crates/xberg-candle-ocr crates/xberg-tesseract

# 3. Cherry-pick selected commits onto a sync branch off `temporal`
git checkout temporal
git pull origin temporal
git checkout -b sync/upstream-YYYY-MM-DD
git cherry-pick -x <commit-sha-1> <commit-sha-2>

# 4. Verify tests, push, and open a PR targeting `temporal`
CARGO_PROFILE_DEV_DEBUG=0 cargo test -p xberg-temporal --lib
git push -u origin sync/upstream-YYYY-MM-DD
```

## Coding Standards

- `#![deny(unsafe_code)]` is enforced workspace-wide.
- Avoid `println!`/`eprintln!`/`dbg!` in library crates (use `tracing` macros).
- Keep all Temporal orchestration in `crates/xberg-temporal` and pure stage logic in `crates/xberg/src/core/pipeline/stages.rs` so upstream Xberg updates remain easy to merge.
- Never bypass `PipelineExecutor` in production (`#[cfg(not(test))]`) entrypoints.

## Commit Guidelines

Use [Conventional Commits](https://www.conventionalcommits.org/):
- `feat:` — new feature
- `fix:` — bug fix
- `docs:` — documentation changes
- `perf:` — performance improvement
- `refactor:` — code restructuring
- `test:` — tests
- `chore:` — maintenance, build, deployment configs
