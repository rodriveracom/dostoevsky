.DEFAULT_GOAL := help
CARGO ?= cargo
PYTHON ?= python3
DESTDIR ?=
export DESTDIR
VERSION := $(shell cat VERSION)

.PHONY: help verify verify-fast release-tools-test rust-verify public-docs terms syncproof-test release-archive-test build test release release-check contracts conformance-rust
help: ## List development, release and deployment commands
	@awk 'BEGIN {FS=":.*## "} /^[a-z][a-z-]*:.*## / {printf "  %-18s %s\n", $$1, $$2}' Makefile

verify-fast: public-docs terms release-tools-test release-suite-test ## The quick lane of the zeo workflow: the public tree, retired terms, the release tools and the benchmark runner
release-tools-test: ## Test the version plan and the version stamp of the release workflow (standard library only)
	@PYTHONDONTWRITEBYTECODE=1 $(PYTHON) .github/release/test_release.py
verify: public-docs terms release-tools-test syncproof-test release-suite-test release-archive-test rust-install-test bench-serve-test rust-verify ## Run Rust and contract checks without Go
rust-verify: rust-check contracts gateway-clients ## Check Rust and externally exercised engine, server and gateway
public-docs: ## Keep the internal design directory out of the public tree
	@test ! -e docs/design && test ! -L docs/design || { \
		printf '%s\n' 'The public tree contains docs/design. Keep internal design documents in the organization repository.' >&2; \
		exit 1; \
	}
terms: ## Check retired terminology in documentation
	@PYTHONDONTWRITEBYTECODE=1 $(PYTHON) scripts/retired_terms.py
syncproof-test: ## Check the syscall trace reader
	@cd benchmarks/syncproof && PYTHONDONTWRITEBYTECODE=1 $(PYTHON) -m unittest -q test_sync_proof.py
.PHONY: release-suite-test bench-release
release-suite-test: ## Test the release benchmark runner (offline)
	@cd benchmarks/release-suite && PYTHONDONTWRITEBYTECODE=1 $(PYTHON) -m unittest -q test_release_suite.py
	@cd benchmarks/recovery && PYTHONDONTWRITEBYTECODE=1 $(PYTHON) -m unittest -q test_disconnect.py
	@cd benchmarks/memory-compare/dolphinbench && PYTHONDONTWRITEBYTECODE=1 $(PYTHON) -m unittest -q test_spend.py
bench-release: ## Run a release benchmark: SUITE=streams TAG=vX.Y.Z (benchmarks/release-suite/README.md)
	@PYTHONDONTWRITEBYTECODE=1 $(PYTHON) benchmarks/release-suite/release_suite.py --suite "$(SUITE)" --tag "$(TAG)" $(ARGS)
release-archive-test: ## Check source archive membership, determinism and refusals
	@PYTHONDONTWRITEBYTECODE=1 $(PYTHON) scripts/test_release_archive.py
build: rust-build ## Build Rust server and gateway
test: rust-check ## Run Rust workspace checks
release: rust-verify ## Build a checked source archive
	@sh scripts/release.sh "$(VERSION)"
release-check: ## Verify the source archive and build its Rust binaries
	@sh scripts/release.sh "$(VERSION)" verify

# The Rust engine (rust/README.md). Its build output goes to .dev/rust-target.
CARGO ?= cargo
PYTHON ?= python3
RUST_DRIVER = .dev/rust-target/release/dost-conform

.PHONY: rust-check rust-driver conformance-rust gateway-clients
.PHONY: rust-install rust-install-test rust-build rust-gateway
rust-build: ## Build the Rust dostoevsky command into .dev/bin
	@mkdir -p .dev/bin
	@PYTHONDONTWRITEBYTECODE=1 python3 scripts/cargo_built.py --cargo "$(CARGO)" --into .dev/bin dostoevsky

rust-gateway: rust-build ## Run the Rust gateway on loopback (needs DOSTOEVSKY_TOKEN; make one with: .dev/bin/dostoevsky-rust gateway -gen-token)
	@exec .dev/bin/dostoevsky-rust gateway

SHA256 = $$(command -v sha256sum >/dev/null && echo sha256sum || echo shasum -a 256)
# The new files are prepared in a private directory inside DESTDIR, under a lock, and only then renamed into place.
rust-install: ## Build the Rust dostoevsky command (or take BINARY=FILE) and install it into DESTDIR (macOS, Linux)
	@test -n "$$DESTDIR" || { echo "set DESTDIR to the binary installation directory" >&2; exit 2; }
	@if [ -n "$$BINARY" ]; then \
		test -f "$$BINARY" || { echo "BINARY is not a file: $$BINARY" >&2; exit 2; }; \
		test -f "$$BINARY.sha256" || { echo "no checksum file: $$BINARY.sha256" >&2; exit 2; }; \
	else \
		PYTHONDONTWRITEBYTECODE=1 python3 scripts/cargo_built.py --cargo "$(CARGO)" --into .dev/bin dostoevsky; \
	fi
	@set -e; umask 022; mkdir -p "$$DESTDIR"; d=$$(cd "$$DESTDIR" && pwd); \
	test -z "$$(find "$$d" -prune \( -perm -020 -o -perm -002 \))" || { echo "not installed: others can write to $$d" >&2; exit 2; }; \
	for f in "$$d/dostoevsky" "$$d/dostoevsky.sha256"; do \
		if [ -L "$$f" ] || { [ -e "$$f" ] && [ ! -f "$$f" ]; }; then echo "not installed: $$f is not a regular file" >&2; exit 2; fi; \
	done; \
	mkdir "$$d/.dostoevsky.lock" 2>/dev/null || { echo "not installed: cannot take $$d/.dostoevsky.lock; remove it if no install is running" >&2; exit 2; }; \
	stage=; \
	trap 'if [ -n "$$stage" ]; then rm -f "$$stage/dostoevsky" "$$stage/dostoevsky.sha256"; rmdir "$$stage"; fi; rmdir "$$d/.dostoevsky.lock"' EXIT; \
	trap 'exit 2' HUP INT TERM; \
	stage=$$(mktemp -d "$$d/.dostoevsky.XXXXXX"); \
	install -m 0755 "$${BINARY:-.dev/bin/dostoevsky-rust}" "$$stage/dostoevsky"; \
	if [ -n "$$BINARY" ]; then \
		got=$$($(SHA256) < "$$stage/dostoevsky" | cut -c1-64); want=$$(cut -c1-64 < "$$BINARY.sha256"); \
		test "$$got" = "$$want" || { echo "not installed: checksum of $$BINARY is $$got, $$BINARY.sha256 says $$want" >&2; exit 2; }; \
	fi; \
	rc=0; "$$stage/dostoevsky" mem >/dev/null 2>&1 || rc=$$?; \
	test "$$rc" = 64 || { echo "not installed: the command does not run here (exit $$rc, expected the usage exit 64)" >&2; exit 2; }; \
	(cd "$$stage" && $(SHA256) dostoevsky > dostoevsky.sha256); chmod 0644 "$$stage/dostoevsky.sha256"; \
	mv -f "$$stage/dostoevsky" "$$d/dostoevsky"; \
	mv -f "$$stage/dostoevsky.sha256" "$$d/dostoevsky.sha256"; \
	echo "Installed $$d/dostoevsky"

rust-install-test: ## Check that rust-install refuses unsafe or failed installs and keeps the old files (stand-in commands)
	@sh scripts/rust_install_test.sh

rust-check: ## Check the Rust workspace: format, lints as errors, tests
	@cd rust && "$(CARGO)" fmt --check && "$(CARGO)" clippy --all-targets -- -D warnings && "$(CARGO)" test

rust-driver:
	@cd rust && "$(CARGO)" build --release --bin dost-conform

conformance-rust: rust-driver ## Run engine conformance on the Rust engine
	@PYTHONDONTWRITEBYTECODE=1 $(PYTHON) scripts/conformance.py --engine rust=$(RUST_DRIVER)

contracts: conformance-rust rust-build ## Run wire and server contracts against Rust
	@PYTHONDONTWRITEBYTECODE=1 $(PYTHON) contracts/v1/wire/run.py --server rust=".dev/bin/dostoevsky-rust serve"
	@PYTHONDONTWRITEBYTECODE=1 $(PYTHON) contracts/v1/server/run.py --server rust=".dev/bin/dostoevsky-rust serve" --lacks rust=inherit
	@PYTHONDONTWRITEBYTECODE=1 $(PYTHON) contracts/v1/gateway/run.py --gateway rust=".dev/bin/dostoevsky-rust gateway" --lacks rust=inherit

.PHONY: python-binding-test
python-binding-test: ## Build and test the plain, seam and sdk18 Python bindings
	@PYTHONDONTWRITEBYTECODE=1 "$(PYTHON)" scripts/python_binding_test.py --cargo "$(CARGO)"

.PHONY: sdk18-test
sdk18-test: python-binding-test ## Engine tests with the compartment features, then the Python and Node compartment calls
	@cd rust && "$(CARGO)" clippy -p dostoevsky-memory --features experimental-v42,native-live,codec-probe --all-targets -- -D warnings
	@# The bundle features compile tests of their own, which nothing above builds.
	@cd rust && "$(CARGO)" clippy -p dostoevsky-memory --features bundle,experimental-v42,native-live,codec-probe --all-targets -- -D warnings
	@# The engine tests hold more files open than the 256 a macOS shell allows by default.
	@cd rust && ulimit -n 4096 && "$(CARGO)" test -p dostoevsky-memory --features experimental-v42,native-live,codec-probe --lib
	@PYTHONDONTWRITEBYTECODE=1 $(PYTHON) scripts/node_addon_built.py --cargo "$(CARGO)" --features sdk18 --into .dev/node-sdk18
	@DOSTOEVSKY_NODE_SDK18_ADDON="$(CURDIR)/.dev/node-sdk18/dostoevsky.node" node --test rust/crates/dostoevsky-node/test/sdk18.test.js

# The package of that module (install name pydostoevsky): nothing here uploads anything.
.PHONY: python-wheel python-wheel-test
python-wheel: ## Build the Python wheel into dist/python
	@PYTHONDONTWRITEBYTECODE=1 "$(PYTHON)" scripts/python_wheel.py --cargo "$(CARGO)" wheel
python-wheel-test: ## Install what python-wheel built into fresh virtual environments and run the module's tests there
	@PYTHONDONTWRITEBYTECODE=1 "$(PYTHON)" -m unittest discover -s scripts -p test_python_wheel.py
	@PYTHONDONTWRITEBYTECODE=1 "$(PYTHON)" scripts/python_wheel.py test

# The Node addon (rust/crates/dostoevsky-node/README.md), built with its test seam into .dev/node.
NODE ?= node
NODE_BINDING = rust/crates/dostoevsky-node

# The npm package of the Node addon: its library built without the test seam into .dev/node-package, then laid
# out, packed and installed from the tarball with no network. Nothing is published and no registry is asked.
.PHONY: node-package-test
NPM ?= npm
node-package-test: ## Pack the npm package of the Node addon, install the tarball offline into an empty directory and run the quickstart from it (Node 18+, npm)
	@PYTHONDONTWRITEBYTECODE=1 python3 scripts/node_addon_built.py --cargo "$(CARGO)" --into .dev/node-package
	@DOSTOEVSKY_NODE_PACKAGE_ADDON="$(CURDIR)/.dev/node-package/dostoevsky.node" DOSTOEVSKY_NODE_PACKAGE_REQUIRED=1 NPM="$(NPM)" \
		"$(NODE)" --test $(NODE_BINDING)/test/package.test.js

# The WebAssembly module (rust/crates/dostoevsky-wasm/README.md). The target is added once with
# `rustup target add wasm32-unknown-unknown`.
.PHONY: wasm-test
WASM_TARGET = wasm32-unknown-unknown
WASM_BUILT = $(CURDIR)/.dev/rust-target/$(WASM_TARGET)/release/dostoevsky_wasm.wasm
wasm-test: ## Build the WebAssembly module of the codec and the frame format, and replay the Go-written vectors through it in Node
	@cd rust && "$(CARGO)" build --release --target $(WASM_TARGET) --package dostoevsky-wasm
	@DOSTOEVSKY_WASM="$(WASM_BUILT)" "$(NODE)" --test rust/crates/dostoevsky-wasm/test/vectors.test.js rust/crates/dostoevsky-wasm/test/wrapper.test.mjs

# The npm package of the WebAssembly module: laid out, packed and installed from the tarball with no network.
# Nothing is published and no registry is asked.
.PHONY: wasm-package-test
wasm-package-test: ## Pack the npm package of the WebAssembly module, install the tarball offline into an empty directory and use it from there (Node 18+, npm)
	@cd rust && "$(CARGO)" build --release --target $(WASM_TARGET) --package dostoevsky-wasm
	@DOSTOEVSKY_WASM_PACKAGE_MODULE="$(WASM_BUILT)" DOSTOEVSKY_WASM_PACKAGE_REQUIRED=1 NPM="$(NPM)" \
		"$(NODE)" --test rust/crates/dostoevsky-wasm/test/package.test.mjs

# Both npm tarballs, packed from the libraries built here, each installed offline and used once, and written down
# in .dev/npm/out/TARBALLS.txt with their SHA-256 and every file they hold. Nothing is published, no registry is
# asked and no token is read. NPM_NAMES="--addon-name A --wasm-name B" puts those names into the tarballs' own
# manifests and leaves out their private mark; without it they carry the repository's placeholders and npm
# refuses to publish them.
.PHONY: npm-tarballs
NPM_NAMES ?=
npm-tarballs: ## Pack the two npm tarballs (Node addon, WebAssembly module) into .dev/npm/out with their checksums and contents; publishes nothing (cargo, Node 18+, npm)
	@rm -rf .dev/npm/out
	@PYTHONDONTWRITEBYTECODE=1 python3 scripts/node_addon_built.py --cargo "$(CARGO)" --into .dev/npm/addon
	@cd rust && "$(CARGO)" build --release --target $(WASM_TARGET) --package dostoevsky-wasm
	@PYTHONDONTWRITEBYTECODE=1 python3 scripts/npm_tarballs_built.py --into .dev/npm/out --npm "$(NPM)" --node "$(NODE)" \
		--addon "$$("$(NODE)" -p 'process.platform + "-" + process.arch')=.dev/npm/addon/dostoevsky.node" \
		--module "$(WASM_BUILT)" $(NPM_NAMES)

# What scripts/npm_tarballs_built.py writes down, with names and without, and each thing it refuses. make verify
# does not reach this (it needs Node and npm): the Linux gate of a change to the script runs it by name.
.PHONY: npm-tarballs-test
npm-tarballs-test: ## Test the script behind npm-tarballs: its record with names and without, and every refusal (cargo, Node 18+, npm)
	@PYTHONDONTWRITEBYTECODE=1 python3 scripts/node_addon_built.py --cargo "$(CARGO)" --into .dev/npm/addon
	@cd rust && "$(CARGO)" build --release --target $(WASM_TARGET) --package dostoevsky-wasm
	@DOSTOEVSKY_NPM_TARBALLS_ADDON="$(CURDIR)/.dev/npm/addon/dostoevsky.node" DOSTOEVSKY_NPM_TARBALLS_MODULE="$(WASM_BUILT)" \
		DOSTOEVSKY_NPM_TARBALLS_REQUIRED=1 NPM="$(NPM)" "$(NODE)" --test $(NODE_BINDING)/test/tarballs.test.js

gateway-clients: ## The clients of every language against the Rust engine's gateway: CLIENT_LANGUAGES="python java" for a subset
	@mkdir -p .dev/bin
	@PYTHONDONTWRITEBYTECODE=1 python3 scripts/cargo_built.py --cargo "$(CARGO)" --into .dev/bin dostoevsky
	@DOSTOEVSKY_TEST_GATEWAY=".dev/bin/dostoevsky-rust gateway" PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=clients/python python3 scripts/client_interop.py $(CLIENT_LANGUAGES)

# Clients in other languages (see docs/clients.md). Each target needs only its own toolchain.
JAVAC ?= javac
CLIENT_LANGUAGES ?= python

.PHONY: dev-gateway dev-client-python dev-client-javascript dev-client-typescript dev-client-java dev-client-rust dev-client-interop
dev-gateway: rust-gateway ## Run the Rust gateway on loopback

dev-client-python: ## Run the Python publisher and consumer (Python 3.10+)
	@PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=clients/python python3 examples/clients/python/worker.py

dev-client-javascript: ## Run the JavaScript publisher and consumer (Node 18+)
	@node examples/clients/javascript/worker.mjs

dev-client-typescript: ## Run the TypeScript publisher and consumer (Node 22.18+ strips types; no compiler needed)
	@node examples/clients/typescript/worker.mts

dev-client-java: ## Compile and run the Java publisher and consumer (JDK 17+)
	@mkdir -p .dev/clients/java
	@"$(JAVAC)" --release 17 -encoding UTF-8 -d .dev/clients/java clients/java/src/main/java/io/github/rodriveracom/dostoevsky/Client.java examples/clients/java/Worker.java
	@java -cp .dev/clients/java Worker

dev-client-rust: ## Build and run the Rust publisher and consumer (no crates; builds offline)
	@CARGO_TARGET_DIR="$(CURDIR)/.dev/clients/rust" cargo run --offline --quiet --manifest-path examples/clients/rust/Cargo.toml

dev-client-interop: gateway-clients ## Test clients against the Rust gateway

.PHONY: test-scripts
test-scripts: ## Test the scripts' own plumbing (the interop startup deadline, the key forms of the server comparison); stdlib Python only, no gateway needed
	@PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=clients/python python3 scripts/test_client_interop.py
	@PYTHONDONTWRITEBYTECODE=1 python3 scripts/test_server_compare_key.py
# The benchmark runs are optional and deliberately outside verify; their server driver is checked by it.
.PHONY: bench-serve-test
bench-serve-test: ## Lint and test the benchmarks' Rust server driver and worker core (offline)
	@CARGO_TARGET_DIR="$(CURDIR)/.dev/clients/serve-target" $(CARGO) clippy --offline --quiet --manifest-path benchmarks/clients/rust/Cargo.toml --all-targets -- -D warnings
	@CARGO_TARGET_DIR="$(CURDIR)/.dev/clients/serve-target" $(CARGO) test --offline --quiet --manifest-path benchmarks/clients/rust/Cargo.toml
.PHONY: bench-clients
bench-clients: ## Run language client comparisons (optional client toolchains)
	@sh benchmarks/clients/run.sh
