# GitHub Actions workflows

| Workflow | Triggers | Checks or outputs |
|---|---|---|
| [Build and Test](build.yml) | Pushes and pull requests to `main` or `develop` | Go race tests and coverage, embedded conformance, Python tests, lint and generated code, binary and version verification, systemd smoke test, shell syntax and Docker build |
| [Release Build](release.yml) | `v*` tag pushes or manual dispatch | macOS (`amd64`, `arm64`) and Linux (`amd64`, `arm64`, `386`) archives and SHA-256 checksums |
| [CodeQL](codeql.yml) | Pushes and pull requests to `main`, plus Mondays at 00:00 UTC | Go security and quality analysis |

Tag pushes upload assets to the GitHub release, creating the release if needed.
Manual dispatch accepts a version label and builds downloadable workflow
artifacts.

[Dependabot](../dependabot.yml) checks Go modules and GitHub Actions weekly on
Mondays. It is configured separately from the workflows.

## Local checks

CI runs the whole race-enabled suite. Locally, test the packages your change
touches instead. From the repository root:

```sh
cd src/amqp-go
go build ./...
go vet ./server/...          # the packages you changed
go test -race ./server/...   # the packages you changed
```

See [Contributing](../../CONTRIBUTING.md) for formatting and development setup.
The workflows pin Go 1.27.4, the same version as `src/amqp-go/go.mod`.

## Troubleshooting

For build failures, inspect the failing job's log and reproduce its command from
`src/amqp-go`. The full race-enabled suite has a 25-minute timeout in CI, so
reproduce only the failing package or test (`go test -race -run TestName ./pkg/`).

For missing release assets, confirm the run used a `v*` tag push, then inspect
both the build jobs and the Create Release Assets job in
Actions. A manual run leaves its packages under the run's artifacts.
