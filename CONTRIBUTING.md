# Contributing to ruststream-amqp

`ruststream-amqp` is the AMQP 1.0 broker crate of RustStream. The framework's core crate lives in
[`powersemmi/ruststream`](https://github.com/powersemmi/ruststream), and each of the other broker
crates in a repository of its own. This page covers the environment, the checks a change passes
before review, and how a change is tested against a local checkout of the core.

## Repositories

This crate depends on the core through crates.io and builds on its own. To work on both, clone
them side by side in one directory:

```text
RustStream/
  ruststream/
  ruststream-amqp/
  ...           the other broker crates, when a change reaches them too
```

```bash
mkdir RustStream && cd RustStream
git clone https://github.com/powersemmi/ruststream.git
git clone https://github.com/powersemmi/ruststream-amqp.git
```

## Environment

- **Rust** through rustup. `rust-toolchain.toml` selects stable with rustfmt and clippy. The
  minimum supported version is 1.95, the `rust-version` in `Cargo.toml`:
  `rustup toolchain install 1.95` builds against it with
  `cargo +1.95 check --workspace --all-features`.
- **just**, which runs every recipe below.
- **Docker** with Compose, for the stand: ActiveMQ Artemis, which the live suite and the benchmarks
  run against, and RabbitMQ 4.1 and 4.4, which the request-reply tests run against too.
- Per task:

| Task | Tool | Install |
| --- | --- | --- |
| `just deny` | cargo-deny | `cargo install cargo-deny --locked` |
| `just typo`, `just zizmor` | uv | the uv documentation |
| `just bench` | Python 3 | the system package manager |
| `just bench-code` | valgrind | the system package manager; the recipe installs the benchmark runner itself, at the release `Cargo.lock` pins |
| the documentation site | Node.js 22 and Python 3 | `scripts/site_rustdoc.sh` (the rustdoc the API links resolve against), then `npm ci` in `website/` and `npm start` (one language) or `npm run build` (all three, strict); `npm run test` and `npm run typecheck` check the site's own code |

## Checking a change

```bash
just check          # rustfmt, clippy, cargo check with all features and with none
just test           # the in-process suite
just test-brokers   # the live suite against ActiveMQ Artemis and RabbitMQ
just ci             # check and test, plus codespell, cargo deny and zizmor
```

`just test` runs the suite in process; the live tests skip themselves there. `just test-brokers`
starts the Compose stand, runs the whole suite against it with the live tests required, and
stops the stand.

`just bench` measures what this crate and the framework's runtime cost over the raw `fe2o3-amqp`
client on the same stand and rewrites `docs/benchmarks/results.json`. It takes about a minute and
wants the machine to itself. `just bench-code` counts what a service on this crate costs per message
on its own thread, in instructions and allocations against the same stand, and rewrites the code
table of the same document; it takes about half a minute. `just bench-code --baseline=main`
compares a branch with the run `just bench-code --save-baseline=main` recorded on `main`, and a
pull request that changes the cost cites its numbers.

## Testing against a local core

A change in the core is tested here before it is released, with the `ruststream` dependency
patched to the checkout next to this one:

```bash
cargo test --workspace --all-features --config "patch.crates-io.ruststream.path='../ruststream/crates/ruststream'"
```

From the core, `just brokers amqp` runs the same command against the core's working tree.

For the live suite against the local core, start the stand, run the command `test-brokers` runs
with the core patched in, and stop the stand:

```bash
just brokers-up
AMQP_TEST_URL=amqp://artemis:artemis@127.0.0.1:5672 \
AMQP_TEST_RABBITMQ_41_URL=amqp://rabbit:rabbit@127.0.0.1:5681 \
AMQP_TEST_RABBITMQ_URL=amqp://rabbit:rabbit@127.0.0.1:5682 \
AMQP_TEST_TLS_URL=amqps://localhost:5671 \
AMQP_TEST_TLS_PLAIN_URL=amqps://artemis:artemis@localhost:5673 \
AMQP_TEST_TLS_DIR="$PWD/.stand-tls" \
RUSTSTREAM_REQUIRE_LIVE=1 \
    cargo test --workspace --all-features \
    --config "patch.crates-io.ruststream.path='../ruststream/crates/ruststream'" -- --test-threads=1
just brokers-down
```

## Pull requests

- One logical change per pull request.
- Open it as a draft. CI runs when it is marked ready for review.
- A pull request merges as one squashed commit, after the `CI result` check and one approving
  review. Commits are signed.
- Documentation changes with the code. An item's rustdoc says what it is and does. The site in
  `docs/` holds the guides, one page per component and the architecture with the benchmarks, in
  English, Russian and Chinese (`website/i18n/`), and an edit reaches all three. Its code blocks
  come from the compiled examples in `crates/ruststream-amqp/examples/`.
  `scripts/lint_doc_fences.py`, `scripts/check_doc_parity.py` and `scripts/check_doc_i18n.py`
  check the fences and the translations.
