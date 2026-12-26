# Contributing to BrokerKit

## Start here

BrokerKit is a broker-agnostic event-driven messaging SDK. Read [README.md](README.md), then [ARCHITECTURE.md](ARCHITECTURE.md), and finally [the source-reading guide](docs/development/source-reading-guide.md).

## Before you open a pull request

Run this minimum local gate set before you open a pull request:

```sh
make build
make format-check
make lint
make vulncheck
make verify-self-contained
make check-doc-source-links
make check-observer-events
make check-api-diff
make otlp-boundary
make test-fast
```

CI runs the same gates and the broker-backed suites on every pull request; running them locally first keeps the review loop short. CI also rejects a new `// TENTATIVE` comment in Go code that has no issue number or link on the same line. See [Testing strategy](docs/development/testing.md) for broker-backed runs and port variables.

`make lint` includes `go vet` and the import boundaries. Unit tests run on fake time and never sleep: [Fake time](docs/development/testing.md#fake-time) says which tool to use.

## Public API changes

Read [API compatibility](docs/development/api-compatibility.md) before changing a public API. Run `make check-api-diff`; record compatible additions with `make record-api-diff-baseline` and copy the changes it prints into the commit message. A breaking change needs explicit approval recorded in the commit that makes it.

## Changelog

User-visible changes add a bullet under an `## [Unreleased]` section at the top of [CHANGELOG.md](CHANGELOG.md), creating the section if it is absent, in Keep a Changelog form.

## Commits

Make one logical change per commit. Write the subject in [Conventional Commits](https://www.conventionalcommits.org/) form, `<type>(<scope>): <what changed>`, in lowercase and without a trailing period. Add `!` after the scope for a breaking API change.
