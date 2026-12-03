.PHONY: build build-server build-perftest test test-soak bench-baseline bench-throughput bench-durable bench-large clean bench-gate bench-baseline-refresh conformance conformance-strangeq conformance-rabbitmq

AMQP_URL ?= amqp://guest:guest@localhost:5672/

VERSION ?= 0.1.0-dev
COMMIT  ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
DATE    ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
LDFLAGS = -ldflags "-X main.version=$(VERSION) -X main.commit=$(COMMIT) -X main.date=$(DATE)"

build: build-server build-perftest

build-server:
	go build $(LDFLAGS) -o amqp-server ./cmd/amqp-server

build-perftest:
	go build -o perftest ./cmd/perftest

# The CI tiers: test is the required fast tier, test-soak the nightly full suite.
test:
	go test -race -short -count=1 -timeout 10m ./...

test-soak:
	go test -race -count=1 -timeout 45m ./...

# 1P-1C, 1KB messages, 30s: baseline latency and throughput
bench-baseline: build-perftest
	./perftest -url $(AMQP_URL) -producers 1 -consumers 1 -duration 30s -size 1024 -persistent=false

# 50P-50C saturation test: peak throughput under load
bench-throughput: build-perftest
	./perftest -url $(AMQP_URL) -producers 50 -consumers 50 -duration 60s -size 1024 -persistent=false

# Durable queue + persistent messages + publisher confirms: durability overhead
bench-durable: build-perftest
	./perftest -url $(AMQP_URL) -producers 10 -consumers 10 -duration 60s -confirm -durable

# 64KB messages: fragmentation and large-message handling overhead
bench-large: build-perftest
	./perftest -url $(AMQP_URL) -producers 1 -consumers 1 -duration 30s -size 65536 -persistent=false

clean:
	rm -f amqp-server perftest crash_test_tool
	rm -rf build bin

# ----------------------------------------------------------------------------
# RabbitMQ conformance suite.
# One set of amqp091-go assertions, behind the `conformance` build tag, runs
# against whichever broker AMQP_TARGET selects, so both are held to
# byte-identical wire expectations. `conformance` runs the embedded-StrangeQ
# side (no external broker needed; also run in CI). `conformance-rabbitmq`
# runs the same suite against a real RabbitMQ 4.x on $(AMQP_URL) to re-lock the
# expected bytes. Start one with:
#   docker run -d --rm --name sq-conformance-rmq -p 5672:5672 -p 15672:15672 \
#       rabbitmq:4-management
# and remove it (docker rm -f sq-conformance-rmq) when done. Documented
# StrangeQ-vs-RabbitMQ divergences are target-aware assertions (green on both);
# a `-v` run enumerates them via DIVERGENCE[...] / LOCK[...] log lines.
CONFORMANCE_PKGS ?= . ./server
CONFORMANCE_RUN  ?= TestConformance

conformance: conformance-strangeq

conformance-strangeq:
	go test -tags=conformance -run '$(CONFORMANCE_RUN)' $(CONFORMANCE_PKGS) -count=1 -v

conformance-rabbitmq:
	AMQP_TARGET=rabbitmq go test -tags=conformance -run '$(CONFORMANCE_RUN)' $(CONFORMANCE_PKGS) -count=1 -v -timeout 300s

# Compare a fixed number of iterations on the same host against a local
# baseline. The root benchmarks must target StrangeQ even when a caller has
# been running the RabbitMQ conformance suite.
BENCH_COUNT       ?= 10
BENCH_TIME        ?= 50000x
BENCH_TIME_SERVER ?= 1500000x
# Each cmd/amqp-server iteration is a whole cluster workload (20-30 s), so it
# runs once per sample, and fewer samples.
BENCH_COUNT_CMD   ?= 3
BENCH_OUT_DIR     := build/bench
BENCH_NEW         := $(BENCH_OUT_DIR)/new.txt
BENCH_BASELINE    ?= $(BENCH_OUT_DIR)/baseline.txt

BENCH_ROOT_REGEX   := ^BenchmarkVersus_(AutoAck|ManualAck|MultiAck1000)$$
BENCH_QUEUE_REGEX  := ^Benchmark(PublishBatchApply|PublishClaimAckNoBorrow)$$
BENCH_SERVER_REGEX := ^BenchmarkProcessCompleteMessage$$
BENCH_CMD_REGEX    := ^Benchmark(DeadLetterCopyRatio|SessionWindowConsumeSyncs)$$

# Absolute targets on the new run, whatever the baseline says: dead letters
# copy under 1% of the journal bytes, and no node syncs more than once per 16
# consumed messages.
BENCH_CEILINGS := copy-%=1,syncs/msg=0.0625

# Validate each section before appending it. go test exits successfully when
# a benchmark filter matches nothing, which would otherwise leave a gap in
# a freshly captured baseline.
define BENCH_SECTION
	@set -e; section=$$(mktemp "$(BENCH_OUT_DIR)/section.XXXXXX"); \
	trap 'rm -f "$$section"' EXIT; \
	AMQP_TARGET=strangeq go test $(1) -run='^$$' -bench='$(2)' -benchmem -benchtime=$(3) -count=$(5) > "$$section" || { cat "$$section"; exit 1; }; \
	grep -q '^Benchmark' "$$section" || { echo "No benchmark results for $(1)" >&2; exit 1; }; \
	cat "$$section" >> "$(4)"
endef

define BENCH_SUITE
$(call BENCH_SECTION,.,$(BENCH_ROOT_REGEX),$(BENCH_TIME),$(1),$(BENCH_COUNT))
$(call BENCH_SECTION,./internal/clusterqueue,$(BENCH_QUEUE_REGEX),$(BENCH_TIME),$(1),$(BENCH_COUNT))
$(call BENCH_SECTION,./server,$(BENCH_SERVER_REGEX),$(BENCH_TIME_SERVER),$(1),$(BENCH_COUNT))
$(call BENCH_SECTION,./cmd/amqp-server,$(BENCH_CMD_REGEX),1x,$(1),$(BENCH_COUNT_CMD))
endef

bench-gate:
	@test -s "$(BENCH_BASELINE)" || { echo "No baseline at $(BENCH_BASELINE). Capture one from the comparison revision with make bench-baseline-refresh." >&2; exit 1; }
	@mkdir -p "$(BENCH_OUT_DIR)"
	@rm -f "$(BENCH_NEW)"
	$(call BENCH_SUITE,$(BENCH_NEW))
	go run ./cmd/benchgate -baseline "$(BENCH_BASELINE)" -new "$(BENCH_NEW)" -ceiling '$(BENCH_CEILINGS)'

# Replace the previous baseline only after a complete capture.
bench-baseline-refresh:
	@mkdir -p "$(BENCH_OUT_DIR)" "$(dir $(BENCH_BASELINE))"
	@rm -f "$(BENCH_BASELINE).tmp"
	$(call BENCH_SUITE,$(BENCH_BASELINE).tmp)
	@mv "$(BENCH_BASELINE).tmp" "$(BENCH_BASELINE)"
