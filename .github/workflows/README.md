# GitHub Actions workflows

| Workflow | Triggers | Checks or outputs |
|---|---|---|
| [Build and Test](build.yml) | Pushes and pull requests to `main` or `develop` | Go race tests (`-short` tier) and coverage, embedded conformance, Python tests, lint and generated code, binary and version verification, systemd smoke test, shell syntax and Docker build |
| [Soak](soak.yml) | Daily at 03:00 UTC or manual dispatch | The full race suite without `-short`; a failed scheduled run opens an issue |
| [Release Build](release.yml) | `v*` tag pushes or manual dispatch | macOS (`amd64`, `arm64`) and Linux (`amd64`, `arm64`, `386`) archives and SHA-256 checksums |
| [CodeQL](codeql.yml) | Pushes and pull requests to `main`, plus Mondays at 00:00 UTC | Go security and quality analysis |

Tag pushes upload assets to the GitHub release, creating the release if needed.
Manual dispatch accepts a version label and builds downloadable workflow
artifacts.

[Dependabot](../dependabot.yml) checks Go modules and GitHub Actions weekly on
Mondays. It is configured separately from the workflows.

## Local checks

CI runs the whole race-enabled suite with `-short` on every push; the Soak
workflow runs it without `-short`. Locally, test the packages your change
touches instead. From the repository root:

```sh
cd src/amqp-go
go build ./...
go vet ./server/...              # the packages you changed
scripts/sqtest ./server/         # the packages you changed, -race -short, sharded
```

`scripts/sqtest` (zsh, macOS `lockf`, coreutils `timeout`) runs each package
whole in parallel shards and fails unless every listed test reported a result.
`scripts/sqtest -full` is the soak tier.

See [Contributing](../../CONTRIBUTING.md) for formatting and development setup.
The workflows pin Go 1.27.4, the same version as `src/amqp-go/go.mod`.

## Troubleshooting

For build failures, inspect the failing job's log and reproduce its command from
`src/amqp-go`. The race-enabled `-short` suite has a 10-minute timeout in CI and
the soak suite 45 minutes, so reproduce only the failing package or test
(`go test -race -run TestName ./pkg/`, adding `-short` for a Build and Test failure).

For missing release assets, confirm the run used a `v*` tag push, then inspect
both the build jobs and the Create Release Assets job in
Actions. A manual run leaves its packages under the run's artifacts.
