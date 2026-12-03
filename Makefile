.PHONY: install test lint check

install:
	./install.sh

test:
	cargo test --locked

lint:
	cargo fmt --check
	cargo clippy --locked --all-targets -- -D warnings
	sh -n install.sh

check: lint test
