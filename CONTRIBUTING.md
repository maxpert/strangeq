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
- Go 1.27.3 or later
- Git

### Build

Run development commands from the Go module directory. The build command below
starts at the repository root. Stay in `src/amqp-go` for the remaining Go commands.

```bash
cd src/amqp-go
go build ./cmd/amqp-server
```

### Run Tests

Test the packages you change, not the whole module. The full suite takes a long
time and CI runs it on every push and pull request anyway.

```bash
# The packages your change touches, with the race detector
go test -race ./server/ ./broker/

# One test while iterating
go test -race -run TestName ./server/

# Coverage for a changed package
go test -coverprofile=coverage.out ./server/
go tool cover -html=coverage.out

# Benchmarks in a package
go test -run '^$' -bench=. -benchmem ./storage/
```

CI (`.github/workflows/build.yml`) runs `go test -race ./...` with a 25-minute
timeout, `gofmt`, `go vet`, a version-stamp check, the systemd smoke test and a
shell syntax check.

`make bench-gate` compares a fixed set of hot-path benchmarks against
`testdata/bench-baseline.txt` and fails on a mean regression over 2%. The baseline
only compares on the same CPU it was captured on. Use
`make bench-baseline-refresh` on your own machine first, with your change
stashed, then run the gate with it applied. The refresh rewrites
`testdata/bench-baseline.txt` with your machine's numbers, so don't commit it.
Restore it with `git checkout testdata/bench-baseline.txt` when you're done.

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
