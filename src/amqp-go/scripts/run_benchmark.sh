#!/bin/bash
set -e

# Benchmark automation script for AMQP server performance testing
# Usage: ./scripts/run_benchmark.sh [version] [producers] [consumers] [duration] [prefetch] [size]
# Example: ./scripts/run_benchmark.sh v1 50 50 30s 100 1024
# duration is a whole number of seconds or minutes, such as 30s or 2m.

VERSION=${1:-test}
PRODUCERS=${2:-50}
CONSUMERS=${3:-50}
DURATION=${4:-30s}
PREFETCH=${5:-100}
SIZE=${6:-1024}

DURATION_NUM=${DURATION%[sm]}
case "$DURATION_NUM" in
    "" | *[!0-9]*) DURATION_NUM="" ;;
esac
case "$DURATION" in
    *m) DURATION_SECS=$((DURATION_NUM * 60)) ;;
    *s) DURATION_SECS=$DURATION_NUM ;;
esac
if [ -z "$DURATION_NUM" ] || [ -z "${DURATION_SECS:-}" ]; then
    echo "ERROR: duration must look like 30s or 2m, got '$DURATION'"
    exit 1
fi
# perftest drains the backlog for up to 30 s after the publish window, so allow
# that plus startup before giving up on it.
PERFTEST_TIMEOUT=$((DURATION_SECS + 60))

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
RESULTS_DIR="/tmp/benchmark_results"
PROFILE_DIR="$RESULTS_DIR/$VERSION"

echo "=================================================="
echo "AMQP Server Benchmark - Version: $VERSION"
echo "=================================================="
echo "Producers: $PRODUCERS"
echo "Consumers: $CONSUMERS"
echo "Duration: $DURATION"
echo "Prefetch: $PREFETCH"
echo "Size: $SIZE bytes"
echo ""

# Step 1: Cleanup. Kill only processes recorded by a previous run of this
# script, never other brokers or perftest processes on this machine.
echo "[1/7] Cleaning up existing processes..."
for pf in "$RESULTS_DIR/benchmark-server.pid" "$RESULTS_DIR/benchmark-perftest.pid"; do
    if [ -f "$pf" ]; then
        OLD_PID=$(cat "$pf")
        if [ -n "$OLD_PID" ] && kill -0 "$OLD_PID" 2>/dev/null; then
            kill -9 "$OLD_PID" 2>/dev/null || true
        fi
        rm -f "$pf"
    fi
done
sleep 1

# Step 2: Create results directory and build
echo "[2/7] Creating results directory and building binaries..."
mkdir -p "$PROFILE_DIR"
STORAGE_PATH=$(mktemp -d "${TMPDIR:-/tmp}/amqp-storage-$VERSION.XXXXXX")
cd "$PROJECT_DIR"
go build -o amqp-server ./cmd/amqp-server
if [ $? -ne 0 ]; then
    echo "ERROR: Server build failed"
    exit 1
fi
go build -o "$PROFILE_DIR/perftest" ./cmd/perftest
if [ $? -ne 0 ]; then
    echo "ERROR: perftest build failed"
    exit 1
fi

echo "Results directory: $PROFILE_DIR"

# Step 3: Generate config file and start server
echo "[3/7] Generating config and starting server..."
cat > "$PROFILE_DIR/benchmark-config.yaml" <<EOF
network:
  address: 127.0.0.1:5672
  port: 5672
  maxconnections: 1000
  heartbeatintervalms: 60000
  tcpkeepalive: true
  tcpkeepaliveintervalms: 30000
storage:
  path: $STORAGE_PATH
  durability: barrier
server:
  loglevel: info
  maxchannelsperconnection: 2047
  maxframesize: 131072
  maxmessagesize: 16777216
  cleanupintervalms: 300000
engine:
  maxqueuebacklog: 52428
  walbatchsize: 1000
  walbatchtimeoutms: 10
  walfilesize: 536870912
  walchannelbuffer: 10000
  segmentsize: 1073741824
  segmentcheckpointintervalms: 300000
  compactionthreshold: 0.5
  compactionintervalms: 1800000
  consumerselecttimeoutms: 1
  consumermaxbatchsize: 100
  walcleanupcheckintervalms: 1000
EOF

./amqp-server --config "$PROFILE_DIR/benchmark-config.yaml" --enable-telemetry --enable-pprof --telemetry-port 9419 > "$PROFILE_DIR/server.log" 2>&1 &
SERVER_PID=$!
echo "$SERVER_PID" > "$RESULTS_DIR/benchmark-server.pid"
echo "Server PID: $SERVER_PID"
sleep 2

# Verify server is running
if ! kill -0 $SERVER_PID 2>/dev/null; then
    echo "ERROR: Server failed to start"
    cat "$PROFILE_DIR/server.log"
    rm -rf "$STORAGE_PATH"
    exit 1
fi

# Step 4: Start CPU profiling (in background)
echo "[4/7] Starting CPU profiling (${DURATION})..."
curl -s -o "$PROFILE_DIR/cpu.prof" "http://localhost:9419/debug/pprof/profile?seconds=$DURATION_SECS" &
CURL_PID=$!

# Give profiling a moment to start
sleep 1

# Step 5: Run benchmark
echo "[5/7] Running benchmark..."
cd "$PROJECT_DIR"
"$PROFILE_DIR/perftest" \
    -producers $PRODUCERS \
    -consumers $CONSUMERS \
    -duration $DURATION \
    -size $SIZE \
    -prefetch $PREFETCH \
    2>&1 | tee "$PROFILE_DIR/benchmark.txt" &

PERFTEST_PID=$!
echo "$PERFTEST_PID" > "$RESULTS_DIR/benchmark-perftest.pid"
echo "Perftest PID: $PERFTEST_PID"

# Wait for perftest to complete, up to PERFTEST_TIMEOUT seconds
WAIT_COUNT=0
while kill -0 $PERFTEST_PID 2>/dev/null && [ $WAIT_COUNT -lt $PERFTEST_TIMEOUT ]; do
    sleep 1
    WAIT_COUNT=$((WAIT_COUNT + 1))
done

# Force kill if still running (only the process this script started)
if kill -0 $PERFTEST_PID 2>/dev/null; then
    echo "Perftest exceeded ${PERFTEST_TIMEOUT}s timeout, force killing..."
    kill -9 $PERFTEST_PID 2>/dev/null || true
    BENCHMARK_EXIT_CODE=124
else
    wait $PERFTEST_PID
    BENCHMARK_EXIT_CODE=$?
fi
rm -f "$RESULTS_DIR/benchmark-perftest.pid"

# Step 6: Capture all profiles
echo "[6/7] Capturing all profiles from telemetry endpoint..."
wait $CURL_PID  # Wait for CPU profiling to finish
curl -s -o "$PROFILE_DIR/heap.prof" "http://localhost:9419/debug/pprof/heap"
curl -s -o "$PROFILE_DIR/allocs.prof" "http://localhost:9419/debug/pprof/allocs"
curl -s -o "$PROFILE_DIR/mutex.prof" "http://localhost:9419/debug/pprof/mutex"
curl -s -o "$PROFILE_DIR/block.prof" "http://localhost:9419/debug/pprof/block"
curl -s -o "$PROFILE_DIR/goroutine.prof" "http://localhost:9419/debug/pprof/goroutine"
curl -s -o "$PROFILE_DIR/threadcreate.prof" "http://localhost:9419/debug/pprof/threadcreate"

# Step 7: Cleanup and results
echo "[7/7] Cleaning up..."
kill $SERVER_PID 2>/dev/null || true
sleep 1
if ! kill -0 $SERVER_PID 2>/dev/null; then
    rm -f "$RESULTS_DIR/benchmark-server.pid"
    rm -rf "$STORAGE_PATH"
fi

echo ""
echo "=================================================="
echo "BENCHMARK COMPLETE - Version: $VERSION"
echo "=================================================="

# Extract and display results
if [ $BENCHMARK_EXIT_CODE -eq 0 ]; then
    echo ""
    grep -A 10 "=== SUMMARY" "$PROFILE_DIR/benchmark.txt" || echo "No results found"
else
    echo "ERROR: Benchmark failed with exit code $BENCHMARK_EXIT_CODE"
    echo "Check logs at: $PROFILE_DIR/server.log"
fi

echo ""
echo "Results saved to: $PROFILE_DIR"
echo "  - benchmark.txt (full output)"
echo "  - server.log (server logs)"
echo "  - cpu.prof (CPU profile)"
echo "  - heap.prof (heap profile)"
echo "  - allocs.prof (allocations profile)"
echo "  - mutex.prof (mutex contention profile)"
echo "  - block.prof (blocking profile)"
echo "  - goroutine.prof (goroutine profile)"
echo "  - threadcreate.prof (thread creation profile)"
echo ""
echo "Analyze with:"
echo "  go tool pprof -top -cum $PROFILE_DIR/cpu.prof"
echo "  go tool pprof -top -sample_index=alloc_space $PROFILE_DIR/allocs.prof"
echo "  go tool pprof -top $PROFILE_DIR/mutex.prof"
echo "  go tool pprof -top $PROFILE_DIR/block.prof"
echo "  go tool pprof -top $PROFILE_DIR/goroutine.prof"
echo ""

exit $BENCHMARK_EXIT_CODE
