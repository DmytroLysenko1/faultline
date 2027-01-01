SHELL := /usr/bin/env bash
.SHELLFLAGS := -euo pipefail -c
.DEFAULT_GOAL := help

export GOTOOLCHAIN := auto
export GORACE := suppressions="$(CURDIR)/hack/race-suppressions.txt"

BIN := $(CURDIR)/bin

GOLANGCI_LINT_VERSION := v2.15.0
BUF_VERSION := v1.70.0
NILAWAY_VERSION := v0.0.0-20260710181136-2378218750e4

GOLANGCI_LINT := $(BIN)/golangci-lint-$(GOLANGCI_LINT_VERSION)
BUF := $(BIN)/buf-$(BUF_VERSION)
NILAWAY := $(BIN)/nilaway-$(NILAWAY_VERSION)

KIND_CLUSTER := faultline
KIND_CONFIG := deploy/kind/kind-config.yaml

PROTO_FILES := $(shell find api/proto -name '*.proto' 2>/dev/null)

##@ General

.PHONY: help
help: ## Show this help
	@awk 'BEGIN {FS = ":.*##"; printf "Usage: make \033[36m<target>\033[0m\n"} \
		/^[a-zA-Z0-9_-]+:.*?##/ { printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2 } \
		/^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) }' $(MAKEFILE_LIST)

##@ Tools

.PHONY: tools
tools: $(GOLANGCI_LINT) $(BUF) ## Install pinned external tools into ./bin

$(GOLANGCI_LINT):
	@mkdir -p $(BIN)
	GOBIN=$(BIN) go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)
	mv $(BIN)/golangci-lint $@

$(BUF):
	@mkdir -p $(BIN)
	GOBIN=$(BIN) go install github.com/bufbuild/buf/cmd/buf@$(BUF_VERSION)
	mv $(BIN)/buf $@

$(NILAWAY):
	@mkdir -p $(BIN)
	GOBIN=$(BIN) go install go.uber.org/nilaway/cmd/nilaway@$(NILAWAY_VERSION)
	mv $(BIN)/nilaway $@

##@ Development

.PHONY: fmt
fmt: $(GOLANGCI_LINT) ## Format Go code (gofmt + goimports)
	$(GOLANGCI_LINT) fmt

.PHONY: generate
generate: $(BUF) ## Generate protobuf/connect code and bpf2go bindings
ifneq ($(PROTO_FILES),)
	PATH="$(BIN):$$PATH" $(BUF) generate
endif
	go generate ./...

##@ Verification

.PHONY: verify
verify: verify-static verify-tests-group verify-coverage verify-probes ## Everything CI runs

GUARD_TARGETS := $(shell cat hack/tools.list)

.PHONY: verify-static
verify-static: mod-check lint thincmd-check vuln proto-lint gen-check shutdown-tests-check clock-twins-check ci-verify-check module-check $(GUARD_TARGETS) docsdrift guard-probes ## Static checks, one CI job

.PHONY: verify-tests
verify-tests: verify-tests-group verify-coverage ## Race tests and coverage thresholds on one machine

.PHONY: verify-tests-group
verify-tests-group: test-race ## Race tests of RACE_GROUP of RACE_GROUPS (all of them without RACE_GROUP), one CI matrix job per group

.PHONY: verify-probes
verify-probes: test-probes ## Heap and time probes, one CI job

.PHONY: $(GUARD_TARGETS)
$(GUARD_TARGETS): ## Guard detector over the tree with its counted allow file (hack/<tool>, design §3)
	go run ./hack/$@ -allow hack/$$(go run ./hack/$@ -allow-name) .

.PHONY: docsdrift
docsdrift: ## Fail when a doc changed since CHANGE_BASE names a path that is gone or missing
	source hack/guard-lib.sh && base=$$(change_base "$(CHANGE_BASE)" docsdrift) && go run ./hack/docsdrift -repo . -base "$$base"

.PHONY: guard-probes
guard-probes: ## Scenario probes of the guard shell scripts; go test ./hack/... runs once, under -race in test-race
	bash hack/required-tests-probes.sh
	bash hack/handover-probes.sh
	bash hack/verify-static-probes.sh
	bash hack/allowgrowth-probes.sh
	bash hack/norace-tests-probes.sh

.PHONY: allowgrowth-pr
allowgrowth-pr: ## D6: judge allow growth CHANGE_BASE..HEAD against hack/owner-decisions, then the C1 baselines
	bash hack/allowgrowth-pr.sh "$(CHANGE_BASE)" HEAD
	bash hack/c1-check.sh "$(CHANGE_BASE)" HEAD

.PHONY: handover-check
handover-check: ## Handover gate of SLICE against BASE: fresh outputs, every commit builds, checklist, required tests
	bash hack/handover-check.sh "$(SLICE)" "$(BASE)"

.PHONY: dup-sweep
dup-sweep: ## Duplicate sweep of SLICE against BASE into work/SLICE/dup-sweep.out
	bash hack/dup-sweep.sh "$(SLICE)" "$(BASE)"

.PHONY: mutate-owner
mutate-owner: ## Owner-test mutants of every placement.map owner touched since BASE, for SLICE
	bash hack/mutate-owner.sh "$(SLICE)" "$(BASE)"

.PHONY: clock-twins-check
clock-twins-check: ## Fail when a type with Now() time.Time lives outside pkg/clock and is not justified in hack/clock-twins.allow
	@hack/clock-twins-check.sh

.PHONY: module-check
module-check: ## Fail when go.mod gained a direct require since CHANGE_BASE that hack/modules.allow does not list
	./hack/module-check.sh "$(CHANGE_BASE)"

.PHONY: ci-verify-check
ci-verify-check: ## Fail when a prerequisite of verify is not run by exactly one job of ci.yml
	./hack/ci-verify-check.sh Makefile .github/workflows/ci.yml

.PHONY: shutdown-tests-check
shutdown-tests-check: ## Fail when the SHUTDOWN_TESTS, LEASE_ORDER_TESTS, SELFALERT_TESTS or SWEEP_TESTS pattern has a space or selects no test for a listed name
	$(call selects-every-name,SHUTDOWN_TESTS,$(SHUTDOWN_TESTS),$(SHUTDOWN_NAMES),$(SHUTDOWN_PACKAGES))
	$(call selects-every-name,LEASE_ORDER_TESTS,$(LEASE_ORDER_TESTS),$(LEASE_ORDER_NAMES),$(LEASE_ORDER_PACKAGES))
	$(call selects-every-name,SELFALERT_TESTS,$(SELFALERT_TESTS),$(SELFALERT_NAMES),$(SELFALERT_PACKAGES))
	$(call selects-every-name,SWEEP_TESTS,$(SWEEP_TESTS),$(SWEEP_NAMES),$(SWEEP_PACKAGES))

define selects-every-name
	@case '$(2)' in *' '*) echo "$(1) has a space: $(2)"; exit 1;; esac
	@listed="$$(go test -list '$(2)' $(4) 2>&1)" || { printf '%s\n' "$$listed"; exit 1; }; \
	for name in $(3); do \
		printf '%s\n' "$$listed" | grep -q "^$$name$$" || { echo "$(1) selects no $$name"; exit 1; }; \
	done
endef

.PHONY: thincmd-check
thincmd-check: ## Fail when cmd/faultline holds a duration constant or budget arithmetic the unit packages own, or a unit package spawns a goroutine outside its supervisor
	./hack/thincmd-check.sh

.PHONY: nilaway
nilaway: $(NILAWAY) ## Report possible nil panics (advisory, not part of verify)
	-$(NILAWAY) -include-pkgs=github.com/DmytroLysenko1/faultline ./...

.PHONY: mod-check
mod-check: ## Fail if go.mod/go.sum are not tidy
	go mod tidy -diff

.PHONY: lint
CHANGE_BASE ?= $(shell git rev-parse --quiet --verify '@{upstream}' >/dev/null 2>&1 && echo '@{upstream}')

lint: $(GOLANGCI_LINT) ## Run golangci-lint and the one-line style check on changed lines
	$(GOLANGCI_LINT) run ./...
	./hack/linestyle-check.sh "$(CHANGE_BASE)"
	@if command -v shellcheck >/dev/null; then shellcheck -x $$(git ls-files 'hack/*.sh'); else echo "lint: shellcheck not installed, skipping hack/*.sh"; fi

.PHONY: nolint-golden
nolint-golden: $(GOLANGCI_LINT) ## Regenerate the nolint corpus golden with the pinned golangci-lint
	./hack/nolint-golden.sh $(GOLANGCI_LINT) $(GOLANGCI_LINT_VERSION) hack/allowgrowth/testdata/nolint

.PHONY: test
test: ## Run unit tests
	go test -shuffle=on ./...

.PHONY: test-durations
test-durations: ## Refresh hack/test-durations.txt, the package and RACE_SHARDS test times race-shards.sh balances shards and groups by
	./hack/test-durations.sh hack/test-durations.txt $(RACE_SHARD_PACKAGES)

.PHONY: test-race
RACE_SHARDS := ./cmd/faultline:4 ./internal/infrastructure/natsjs/feed:3 ./internal/infrastructure/natsjs/checkpoint:3 ./pkg/stream:3 ./internal/domain/topology:3
RACE_SHARD_PACKAGES := $(foreach shard,$(RACE_SHARDS),$(firstword $(subst :, ,$(shard))))
RACE_GROUPS := 3
RACE_GROUP ?=
RACE_PROFILE = $(if $(RACE_GROUP),coverage-$(RACE_GROUP).out,coverage.out)

test-race: ## Run unit tests with the race detector and coverage; the slowest packages run in parallel shards (RACE_SHARDS)
	RACE_SHARDS="$(RACE_SHARDS)" RACE_GROUP="$(RACE_GROUP)" RACE_GROUPS="$(RACE_GROUPS)" ./hack/race-shards.sh $(RACE_PROFILE)

TEST_PACKAGES ?= ./cmd/faultline
TEST_SHARDS ?= 6

.PHONY: test-shards
test-shards: ## Race tests of TEST_PACKAGES only, each split into TEST_SHARDS parallel processes by recorded test times; for iterating, verify stays the gate
	@mkdir -p tmp
	RACE_SHARDS="$(foreach package,$(TEST_PACKAGES),$(package):$(TEST_SHARDS))" RACE_ONLY_SHARDS=yes ./hack/race-shards.sh tmp/test-shards.out

.PHONY: test-probes
test-probes: ## Heap, allocation and time probes: every test compiled only without -race, one run per package
	./hack/norace-tests.sh

STRESS_PACKAGES := ./internal/application/ingest/... ./internal/application/processing/... \
	./internal/infrastructure/journaltest/... ./internal/infrastructure/memgraph/... ./test/pipeline/...
STRESS_COUNT := 200
STRESS_TIMEOUT := 30m
SWEEP_STRESS_TIMEOUT := 80m
SHUTDOWN_STRESS_TIMEOUT := 25m
LEASE_ORDER_STRESS_COUNT := 5
LEASE_ORDER_STRESS_TIMEOUT := 15m
STREAM_STRESS_COUNT := 2
STREAM_STRESS_TIMEOUT := 20m
KILL_NAMES := TestAKilledProcessorRestartsToTheSameGraphAsAnUninterruptedRun TestAgeingSurvivesAKill TestAKilledIngesterLosesNoAcknowledgedRequest \
	TestALeaseLostWhileServingStopsWithoutRelease TestALeaseLostWhileAllServesStopsWithCodeOneAndLeavesTheIntrudersKey
KILL_STRESS_POINTS := 10
KILL_STRESS_TIMEOUT := 30m
SELFALERT_STRESS_COUNT := 12
SELFALERT_STRESS_TIMEOUT := 40m
CONN_FLOOD_TESTS := ^(TestAConnectionFloodDoesNotDisturbAConnectedClient|TestALegitimateClientReconnectsDuringAConnectionFlood|TestARefusedFloodStaysWithinTheConnectionsBudget|TestARefusedHTTPFloodStaysWithinTheConnectionsBudget)$$
CONN_FLOOD_TIMEOUT := 50m
empty :=
space := $(empty) $(empty)
SHUTDOWN_NAMES := TestAServedStackStopsInReverseOnASignal TestRollbackGetsTheFullBudgetAfterASignal \
	TestALateUnitFailureIsCountedOnce TestAStuckLayerStopIsAbandonedAndNamed TestASecondSignalIsLeftToTheSystem \
	TestIngesterStopOrder TestAHangingGracefulStopFallsBackToStopWithAForcedStopWarning \
	TestASecondSignalReachesTheSystemThroughTheIngesterWiring TestProcessorStopOrderAndReadiness \
	TestAPartitionServesAndReleasesItsLeaseOnSigterm \
	TestAStopClosesTheFeedDrainsThePipelineClosesTheStoreAndReleasesTheLeaseInOrder \
	TestAnAbandonedPartitionStopToleratesTheClosedConnection TestAPipelineExitWhileServingIsCodeOneAndAborting \
	TestAllRoleServesAnExportedCallAndStopsCleanly TestAllIngestStartFailureStopsBeforeTheProcessorTakesTheLease \
	TestAllAcceptsAnExportWhileTheProcessorWaitsForADeadOwnersLease \
	TestAnIngestExitWhileAllWaitsForTheLeaseStopsWithCodeOneAndLeavesTheKey \
	TestAHandlerIgnoringItsContextFailsTheOTLPStop TestAnExecutePanicFailsTheOTLPStop TestStopDrainsTheOTLPLayer
SHUTDOWN_TESTS := ^($(subst $(space),|,$(strip $(SHUTDOWN_NAMES))))$$
SHUTDOWN_PACKAGES := ./cmd/faultline/ ./internal/application/rolestack/ ./internal/interfaces/otlp/otlpunit/ \
	./internal/application/processing/ ./internal/infrastructure/partition/
LEASE_ORDER_NAMES := TestOneErrorAndOneLeaseLineInEveryOrder TestTwoExitsBeforeTheSnapshotLogOneErrorAndOneLeaseLine
LEASE_ORDER_TESTS := ^($(subst $(space),|,$(strip $(LEASE_ORDER_NAMES))))$$
LEASE_ORDER_PACKAGES := ./internal/application/rolestack/
SELFALERT_NAMES := TestADeletedStreamKeepsTheFillAlert TestAStalledDeadLetterRaisesTheLag
SELFALERT_TESTS := ^($(subst $(space),|,$(strip $(SELFALERT_NAMES))))$$
SELFALERT_PACKAGES := ./cmd/faultline/
SWEEP_NAMES := TestAnOutageIsNamedWhateverTheClocks TestLateSpansLostInAnOutageAreMarked TestAWindowCarriesExactlyThePausesItMet
SWEEP_TESTS := ^($(subst $(space),|,$(strip $(SWEEP_NAMES))))$$
SWEEP_PACKAGES := ./internal/application/processing/
KILL_TEST := ^($(subst $(space),|,$(strip $(KILL_NAMES))))$$

BENCH_DIR := tmp/bench
BENCH_BASELINE := test/bench/baseline.txt
BENCH_COUNT := 10
PROFILE_DIR := tmp/profile
PROFILE_BENCH := BenchmarkIteration50kEdges
PROFILE_PACKAGE := ./test/pipeline/

.PHONY: bench
bench: ## Benchmarks against test/bench/baseline.txt with benchstat (BENCH_COUNT=10); new run in tmp/bench/new.txt
	@mkdir -p $(BENCH_DIR)
	go test -run='^$$' -bench=. -benchmem -count=$(BENCH_COUNT) ./... > $(BENCH_DIR)/new.txt
	go tool benchstat $(BENCH_BASELINE) $(BENCH_DIR)/new.txt

.PHONY: bench-baseline
bench-baseline: bench ## Promote tmp/bench/new.txt to the baseline (only after reviewing the benchstat diff)
	@mkdir -p $(dir $(BENCH_BASELINE))
	cp $(BENCH_DIR)/new.txt $(BENCH_BASELINE)

.PHONY: profile
profile: ## CPU and allocation profile of one pipeline iteration: tmp/profile/{cpu,mem}.pprof, top 10 of each
	@mkdir -p $(PROFILE_DIR)
	go test -run='^$$' -bench='^$(PROFILE_BENCH)$$' -benchmem \
		-cpuprofile=$(PROFILE_DIR)/cpu.pprof -memprofile=$(PROFILE_DIR)/mem.pprof \
		-o $(PROFILE_DIR)/pipeline.test $(PROFILE_PACKAGE)
	go tool pprof -top -nodecount=10 $(PROFILE_DIR)/pipeline.test $(PROFILE_DIR)/cpu.pprof
	go tool pprof -top -nodecount=10 -sample_index=alloc_space $(PROFILE_DIR)/pipeline.test $(PROFILE_DIR)/mem.pprof

.PHONY: fuzz
fuzz: ## Run every Fuzz* target for FUZZTIME each (default 60s); seed corpora already run in make test
	./hack/fuzz.sh

.PHONY: test-stress
test-stress: test-stress-races test-stress-sweeps test-stress-shutdown test-stress-kills test-stress-floods test-stress-selfalert ## Every stress run (nightly CI, one job each; before a tag)

.PHONY: test-stress-floods
test-stress-floods: ## Connection floods against the OTLP ports, the heap budgets on Linux only
	TEST_CONN_FLOOD=1 go test -count=1 -timeout=$(CONN_FLOOD_TIMEOUT) -run '$(CONN_FLOOD_TESTS)' ./internal/interfaces/otlp/

.PHONY: test-stress-races
test-stress-races: ## Repeat concurrency-sensitive tests under the race detector; the sweeps have a target of their own
	go test -race -count=$(STRESS_COUNT) -timeout=$(STRESS_TIMEOUT) -skip '$(SWEEP_TESTS)' $(STRESS_PACKAGES)

.PHONY: test-stress-sweeps
test-stress-sweeps: ## Repeat the sweeps of processing, which alone take longer than all its other tests
	go test -race -count=$(STRESS_COUNT) -timeout=$(SWEEP_STRESS_TIMEOUT) -run '$(SWEEP_TESTS)' $(SWEEP_PACKAGES)

.PHONY: test-stress-shutdown
test-stress-shutdown: ## Repeat the shutdown and lease order tests and pkg/stream under the race detector
	go test -race -count=$(STRESS_COUNT) -timeout=$(SHUTDOWN_STRESS_TIMEOUT) -run '$(SHUTDOWN_TESTS)' $(SHUTDOWN_PACKAGES)
	go test -race -count=$(LEASE_ORDER_STRESS_COUNT) -timeout=$(LEASE_ORDER_STRESS_TIMEOUT) -run '$(LEASE_ORDER_TESTS)' $(LEASE_ORDER_PACKAGES)
	go test -race -count=$(STREAM_STRESS_COUNT) -timeout=$(STREAM_STRESS_TIMEOUT) ./pkg/stream/...

.PHONY: test-stress-kills
test-stress-kills: ## Kill real processes at every point and at random ones
	TEST_KILL_STRESS=1 TEST_KILL_RANDOM_POINTS=$(KILL_STRESS_POINTS) TEST_KILL_REAL_TTL=1 go test -count=1 -timeout=$(KILL_STRESS_TIMEOUT) -run '$(KILL_TEST)' ./cmd/faultline/

.PHONY: test-stress-selfalert
test-stress-selfalert: ## Repeat the self-alert tests with real roles: a deleted stream, a dead letter stream that does not answer
	TEST_KILL_STRESS=1 go test -race -count=$(SELFALERT_STRESS_COUNT) -timeout=$(SELFALERT_STRESS_TIMEOUT) -run '$(SELFALERT_TESTS)' $(SELFALERT_PACKAGES)

.PHONY: cover-check
cover-check: test-race verify-coverage ## Race tests, then the per-package coverage thresholds (NFR-MAINT-001)

COVER_PARTS ?= coverage-parts

.PHONY: cover-merge
cover-merge: ## Merge the coverage-N.out profiles of all RACE_GROUPS found under COVER_PARTS into coverage.out
	./hack/cover-merge.sh $(RACE_GROUPS) $(COVER_PARTS) coverage.out

.PHONY: verify-coverage
verify-coverage: ## Enforce per-package coverage thresholds on coverage.out (NFR-MAINT-001)
	./hack/cover-check.sh coverage.out

.PHONY: vuln
vuln: ## Scan reachable code for known vulnerabilities
	go tool govulncheck ./...

.PHONY: proto-lint
proto-lint: $(BUF) ## Lint protobuf API contract
ifneq ($(PROTO_FILES),)
	$(BUF) lint
else
	@echo "proto-lint: no .proto files yet, skipping"
endif

.PHONY: proto-breaking
proto-breaking: $(BUF) ## Check API compatibility against the last release tag (NFR-MAINT-003)
ifneq ($(PROTO_FILES),)
	@if [[ -z "$$(git tag --list 'v*')" ]]; then echo "proto-breaking: no release tag v* yet, skipping"; exit 0; fi; \
	tag="$$(git describe --tags --abbrev=0 --match 'v*')"; \
	echo "proto-breaking: against $$tag"; \
	$(BUF) breaking --against ".git#tag=$$tag"
else
	@echo "proto-breaking: no .proto files yet, skipping"
endif

.PHONY: gen-check
gen-check: generate ## Fail if generated code is stale
	@if [[ -n "$$(git status --porcelain -- internal/gen '*_bpfel.go' '*_bpfeb.go' '*_bpfel.o' '*_bpfeb.o')" ]]; then \
		echo "generated code is stale: run 'make generate' and commit"; exit 1; fi

##@ Local environment

.PHONY: kind-up
kind-up: ## Create local kind cluster (profile L)
	kind get clusters | grep -qx $(KIND_CLUSTER) || kind create cluster --name $(KIND_CLUSTER) --config $(KIND_CONFIG)
	kubectl --context kind-$(KIND_CLUSTER) get nodes -o wide

.PHONY: kind-down
kind-down: ## Delete local kind cluster
	kind delete cluster --name $(KIND_CLUSTER)

.PHONY: dev-nats
dev-nats: ## Local nats-server on 127.0.0.1 with fresh accounts, provisioned; role env files in tmp/dev (DEV_NATS_PORT=4222)
	./hack/devnats.sh

BUILD_HEAD = $(shell TZ=UTC git -c log.showSignature=false show --no-patch --date=format-local:%Y-%m-%dT%H:%M:%SZ --format='%H %cd' HEAD 2>/dev/null)
BUILD_COMMIT = $(word 1,$(BUILD_HEAD))
BUILD_COMMIT_TIME = $(word 2,$(BUILD_HEAD))
BUILD_MODIFIED = $(shell changes=$$(git status --porcelain --untracked-files=normal 2>/dev/null) && if [ -n "$$changes" ]; then echo true; else echo false; fi)
IMAGE_BUILD = docker build -f deploy/dev/Dockerfile \
	--build-arg 'BUILD_COMMIT=$(BUILD_COMMIT)' \
	--build-arg 'BUILD_COMMIT_TIME=$(BUILD_COMMIT_TIME)' \
	--build-arg 'BUILD_MODIFIED=$(BUILD_MODIFIED)'

.PHONY: image
image: ## Build the faultline server image faultline:dev
	$(IMAGE_BUILD) -t faultline:dev .

.PHONY: vuln-image
vuln-image: ## Scan the program inside the server image for known vulnerabilities, those of its Go version included
	$(IMAGE_BUILD) --output type=local,dest=tmp/image .
	go tool govulncheck -mode=binary tmp/image/faultline

.PHONY: kind-load
kind-load: ## Load faultline:dev into the demo kind cluster
	kind load docker-image faultline:dev --name faultline-demo

.PHONY: demo-1
demo-1: ## Step 1 demo: OTel Demo in kind -> faultline -> graph checked against the reference (DEMO_PORT=18080)
	DEMO_STEP=1 ./hack/demo-1.sh

.PHONY: demo-2
demo-2: ## Step 2 demo: demo-1 plus final RED on required edges and I6/I10/I11 from pipeline.stats (DEMO_PORT=18080)
	./hack/demo-2.sh

.PHONY: demo-check
demo-check: ## Re-check tmp/demo/graph.json against the reference and the faultline log (DEMO_CHECK_FLAGS=-red for step 2)
	go run ./hack/democheck -graph tmp/demo/graph.json $(DEMO_CHECK_FLAGS) < tmp/demo/faultline.log

.PHONY: demo-capture
demo-capture: ## Step 1 slice 0: record OTel Demo traces in kind (CAPTURE_DURATION=600)
	./hack/demo-capture.sh

.PHONY: demo-down
demo-down: ## Delete the demo kind cluster
	kind delete cluster --name faultline-demo

.PHONY: btf-check
btf-check: ## Check that the Linux VM kernel supports eBPF CO-RE (BTF, cgroup v2)
	./hack/check-btf.sh

.PHONY: clean
clean: ## Remove build and test artifacts
	rm -rf $(BIN) dist coverage.out coverage-*.out coverage-parts
