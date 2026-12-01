.PHONY: help all fmt fmt-check check test build release demo distributed-demo conformance cli template-check lint ci clean

ARGS ?=

.DEFAULT_GOAL := help

help:
	@echo "DCO workspace commands:"
	@echo "  make fmt        Format all Rust workspace crates"
	@echo "  make fmt-check  Check formatting without modifying files"
	@echo "  make check      Run cargo check --workspace"
	@echo "  make test       Run cargo test --workspace --all-features"
	@echo "  make build      Build the workspace in debug mode"
	@echo "  make release    Build the workspace in release mode"
	@echo "  make demo       Run the DCO demonstration"
	@echo "  make distributed-demo  Run the distributed execution example"
	@echo "  make conformance       Run skill/adapter conformance tests"
	@echo "  make cli        Run dcoctl (ARGS='...')"
	@echo "  make template-check    Test the standalone skill template"
	@echo "  make lint       Run Clippy with warnings denied"
	@echo "  make ci         Run formatting, check, tests and lint"
	@echo "  make clean      Run cargo clean"

all: ci build

fmt:
	cargo fmt --all

fmt-check:
	cargo fmt --all -- --check

check:
	cargo check --workspace

test:
	cargo test --workspace --all-features

build:
	cargo build --workspace

release:
	cargo build --workspace --release

demo:
	cargo run -p dco-demo

distributed-demo:
	cargo run -p dco-demo --bin distributed

conformance:
	cargo test -p dco-conformance

cli:
	cargo run -p dco-cli -- $(ARGS)

template-check:
	cargo test --manifest-path templates/skill-rust/Cargo.toml

lint:
	cargo clippy --workspace --all-targets --all-features -- -D warnings

ci: fmt-check check test lint

clean:
	cargo clean
