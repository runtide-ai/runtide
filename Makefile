# SPDX-License-Identifier: Apache-2.0

SHELL := /usr/bin/env bash
CARGO ?= cargo

.PHONY: help fmt fmt-check lint test doc deny coverage license env-check spec-check hygiene-check check local-ci hooks db-up db-down migrate run-server quickstart doctor smoke-default-stack smoke-acp

help:
	@echo "runtide development targets:"
	@echo "  make check      fmt-check + clippy + tests + docs + repo checks"
	@echo "  make local-ci   full local CI gate (Postgres, feature clippy, tests, coverage, Docker; see scripts/local-ci.sh)"
	@echo "  make fmt        format the workspace"
	@echo "  make lint       clippy with warnings and production complexity limits denied"
	@echo "  make test       run all tests (unit + offline contract/conformance without MA_DATABASE_URL; full with it)"
	@echo "  make doc        build docs with warnings denied"
	@echo "  make deny       cargo-deny (advisories, bans, licenses, sources)"
	@echo "  make coverage   line coverage gate (requires cargo-llvm-cov)"
	@echo "  make spec-check verify pinned OpenAPI digest, route groups, and dependency/image pins"
	@echo "  make hygiene-check run doc drift, test hygiene, dependency hygiene, and complexity ratchet gates"
	@echo "  make hooks      install .githooks as the repository hook path"
	@echo "  make db-up      start local Postgres"
	@echo "  make db-down    stop local Postgres"
	@echo "  make migrate    apply pending database migrations"
	@echo "  make run-server run the ma-server binary"
	@echo "  make quickstart start local stack (Postgres/server/worker launcher) and bootstrap it"
	@echo "  make doctor     run ma-server configuration/connectivity diagnostics"
	@echo "  make smoke-default-stack run post-deploy default-stack session acceptance smoke"
	@echo "  make smoke-acp   run post-deploy registered ACP harness acceptance smoke"

fmt:
	$(CARGO) fmt --all

fmt-check:
	$(CARGO) fmt --all -- --check

lint:
	$(CARGO) clippy --workspace --all-targets --all-features -- -D warnings
	$(CARGO) clippy --workspace --lib --bins --all-features -- -D clippy::too_many_lines -D clippy::cognitive_complexity
	$(CARGO) clippy -p ma-harness --no-default-features --all-targets -- -D warnings
	$(CARGO) clippy -p ma-harness --no-default-features --features local-runner --all-targets -- -D warnings

test:
	@if [ -n "$${MA_DATABASE_URL:-}" ]; then \
		$(CARGO) test --workspace --all-targets --all-features; \
	else \
		echo "MA_DATABASE_URL not set: running unit, contract, and sandbox conformance tests only (set MA_DATABASE_URL for the full suite)"; \
		$(CARGO) test --workspace --lib --bins --all-features; \
		$(CARGO) test -p ma-api --test contract --all-features; \
		$(CARGO) test -p ma-worker --test sandbox_conformance --all-features; \
	fi
	$(CARGO) test -p ma-harness --no-default-features
	$(CARGO) test -p ma-harness --no-default-features --features local-runner --all-targets

doc:
	RUSTDOCFLAGS="-D warnings" $(CARGO) doc --workspace --no-deps --all-features

deny:
	$(CARGO) deny check

coverage:
	@set -euo pipefail; \
	if [ -n "$${MA_DATABASE_URL:-}" ]; then \
		mkdir -p target; \
		rm -f target/coverage.json; \
		$(CARGO) llvm-cov --workspace --all-features --fail-under-lines 80 \
			--json --summary-only --output-path target/coverage.json \
			--ignore-filename-regex 'crates/.*/src/main\.rs'; \
		python3 scripts/check-coverage-thresholds.py target/coverage.json; \
	else \
		echo "MA_DATABASE_URL not set: measuring unit and sandbox conformance targets only (per-crate ratchet requires database mode)"; \
		$(CARGO) llvm-cov --workspace --lib --test sandbox_conformance --all-features \
			--fail-under-lines 80 \
			--ignore-filename-regex 'crates/.*/src/main\.rs'; \
	fi

license:
	bash scripts/check-license-headers.sh

env-check:
	bash scripts/check-env-example.sh

spec-check:
	python3 scripts/check-spec-surface.py
	python3 scripts/check-pins.py

hygiene-check:
	bash scripts/check-doc-drift.sh
	bash scripts/check-test-hygiene.sh
	python3 scripts/check-dependency-hygiene.py
	python3 scripts/check-complexity-ratchet.py

check: fmt-check lint test doc license env-check spec-check hygiene-check

local-ci:
	bash scripts/local-ci.sh $(LOCAL_CI_ARGS)

hooks:
	git config core.hooksPath .githooks

db-up:
	docker compose up -d --wait postgres

db-down:
	docker compose down --remove-orphans

migrate:
	$(CARGO) run -p ma-server -- migrate

run-server:
	$(CARGO) run -p ma-server

quickstart:
	bash scripts/quickstart.sh

doctor:
	$(CARGO) run -p ma-server -- doctor

smoke-default-stack:
	bash scripts/smoke-default-stack.sh

smoke-acp:
	bash scripts/smoke-acp.sh
