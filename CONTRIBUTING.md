# Contributing to Hopwake

Thank you for helping. Bug reports, questions, guides that were unclear, and pull requests are all welcome.

## Before you start

- **Found a bug?** Open an issue with the bug form: what you ran, what you expected, what Hopwake said instead. A rules file and the device's verdict sentence help most.
- **Want to change something larger** (a new source kind, a change to the hook contract, a new page)? Open an issue first, so we can agree on the shape before you write the code.
- **A security problem?** Do not open an issue: see [SECURITY.md](SECURITY.md).

Everyone taking part follows the [code of conduct](CODE_OF_CONDUCT.md).

## Find your way around

- [docs/code-map.md](docs/code-map.md): what lives where.
- [docs/architecture.md](docs/architecture.md): how taps, hooks, the store and the journey service fit together.
- [docs/hooks.md](docs/hooks.md): the contract every hook follows, in every language.
- The [guides](docs/guides/README.md): each runs a scenario end to end, and is the quickest way to see a change working.

## Run every check

One command runs every check before a change lands, the same checks CI runs on your pull request:

```bash
scripts/ci.sh            # everything: Go format, modules, vet, tests (also with -race), the journey
                         # service's queries on a throwaway ClickHouse, the guides against their
                         # captured values, the page's script, shell syntax, Compose files, and
                         # every hook in every language
scripts/ci.sh --quick    # the same with only the Go hook and no database tests, about 25 seconds
scripts/ci.sh --images   # also builds the Docker images
scripts/ci.sh --install-hook   # run --quick before every push from this clone
```

Each check writes its output to `bin/ci/`; the summary names the failed ones and their logs. The full run needs Docker and the hooks' toolchains: Go (the version in `go.mod`), Java 17+ with Maven, Python 3, .NET 10, Rust, Node 22+ and a C compiler. `--quick` needs only Go.

To see a change in a running pipeline, start a scenario as its guide says. To refresh a guide's captured values and screenshots after a change that alters what Hopwake says, run `scripts/guide-capture.sh <scenario>` and review the diff.

## Pull requests

- Keep a pull request to one change, small enough to review in one sitting; split larger work.
- Add or update tests with the change. Journey-service changes that touch a query belong in `cmd/journey/db_test.go`, which runs against a real ClickHouse.
- A change to how journey IDs are derived, or to the hook contract, needs every hook updated: regenerate the shared vectors with `go test ./pkg/hook -run TestVectors -update` and make `scripts/check-hooks.sh` pass.
- Update the docs and, if Hopwake now says something different, the guides. Diagrams are drawn by `python3 scripts/diagrams.py`; change them there, not in the SVG files.
- Add a line to `CHANGELOG.md` under *Unreleased*.
- Write commit messages that say what changed and why, in plain sentences.

A maintainer reviews every pull request. We may ask for changes; that is part of getting it right, not a judgement on you.

## Writing style

Docs and messages use short sentences, plain words and real values. A sentence Hopwake shows a person names the device, the place and, where it knows, the reason.

## License

By contributing, you agree that your contributions are licensed under the [Apache License 2.0](LICENSE), as the rest of the project.
