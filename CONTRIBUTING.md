# Contributing

## Getting Started

1. Fork the repository on GitHub
2. Clone your fork:
   ```bash
   git clone https://github.com/YOUR-USERNAME/strangeq.git
   cd strangeq
   ```
3. Add upstream remote:
   ```bash
   git remote add upstream https://github.com/maxpert/strangeq.git
   ```

## Development Setup

### Prerequisites
- Go 1.27.4 or later
- Git

### Build

Run development commands from the Go module directory. The build command below
starts at the repository root. Stay in `src/amqp-go` for the remaining Go commands.

```bash
cd src/amqp-go
go build ./cmd/amqp-server
```

### Run Tests

Start with the packages you change. CI runs every package except the multi-node
cluster suites (`internal/cluster`, `internal/clusterqueue`, `internal/clusterraft`
and `cmd/amqp-server`) on pushes and pull requests targeting `main` or `develop`.
The cluster suites run nightly, on release tags and on demand in the Cluster Tests
workflow. Run them locally when you change cluster code.

```bash
# The packages your change touches, with the race detector
go test -race ./server/ ./broker/

# One test while iterating
go test -race -run TestName ./server/

# Coverage for a changed package
go test -coverprofile=coverage.out ./server/
go tool cover -html=coverage.out

# Benchmarks in a package
go test -run '^$' -bench=. -benchmem ./internal/clusterqueue/
```

[Build and Test](.github/workflows/build.yml) runs `go test -race ./...`
with a 10-minute timeout, embedded AMQP conformance and Python tests. It also checks
formatting, vet, new lint findings, generated MessagePack code, version stamps,
systemd startup, shell syntax and the Docker build.

From the Go module directory, run `make bench-baseline-refresh` at the comparison
revision, then run `make bench-gate` at the candidate revision on the same machine.
Use the same Makefile in both checkouts so the benchmark selection matches. The
default baseline is local at `build/bench/baseline.txt`. Set `BENCH_BASELINE` to
share a file between checkouts. The gate checks latency and allocation regressions
for a fixed set of AMQP and queue-state benchmarks.

## Making Changes

1. Create a feature branch:
   ```bash
   git checkout -b feature/your-feature-name
   ```

2. Make your changes. Write tests for new functionality. Follow existing code style.

3. Check the packages you changed:
   ```bash
   gofmt -l .
   go vet ./server/...
   go test -race ./server/...
   ```

4. Commit (see format below).

## Testing

New features need tests. Bug fixes need a regression test that fails without the
fix. Tests must be deterministic. Use table-driven tests where they fit, testify for
assertions, and `t.Cleanup` or `defer` to release resources.

## Submitting Changes

1. Push to your fork:
   ```bash
   git push origin feature/your-feature-name
   ```

2. Create a Pull Request on GitHub. Link related issues.

3. Address review feedback. Push updates to the same branch.

## Code Style

Run `gofmt` before committing and follow standard Go conventions. Keep functions
small. Return errors instead of panicking, and wrap them with context:
`fmt.Errorf("operation failed: %w", err)`.

## Commit Messages

```
<type>(<scope>): <subject>

<body>
```

Types: `feat`, `fix`, `docs`, `test`, `perf`, `refactor`, `style`, `chore`

Example:
```
feat(protocol): add exchange-to-exchange binding

Implements Exchange.Bind and Exchange.Unbind per AMQP 0.9.1 spec.

Closes #123
```

## AMQP Compliance

When you work on protocol behavior:

- Reference the AMQP 0.9.1 spec in code comments where it helps.
- From `src/amqp-go`, run `make conformance-strangeq`. It runs the conformance
  suite (build tag `conformance`) against an in-process broker. The CI test job
  doesn't run it, so run it yourself.
- Run `make conformance-rabbitmq` to run the same suite against a RabbitMQ at
  `AMQP_URL` (default `amqp://guest:guest@localhost:5672/`), for example
  `docker run -d --rm --name sq-conformance-rmq -p 5672:5672 rabbitmq:4-management`.
- Add conformance tests for new protocol features.
- The separate [low-level interoperability tests](src/amqp-go/docs/rabbitmq-tests.md)
  use their own `RABBITMQ_*` settings, which don't configure the conformance suite.

## License

By contributing, you agree that your contributions will be licensed under the MIT License.
