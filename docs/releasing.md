# Releasing Hopwake

Hopwake is published all at once (ADR 0038): the images, the Helm chart, the install bundle, the hooks and the repository itself, on one day, after every queued change has landed on `main`. `scripts/publish-day.sh` does the checking and the publishing steps; this page is the checklist around it.

## Before the day

- [ ] Every queued change has landed on `main`, and `main` matches `origin/main`.
- [ ] `scripts/publish-day.sh check <version>` passes, with nothing left to decide. It is read-only and checks:
  - the working tree is clean and `scripts/ci.sh` passes, guides included;
  - no blocked word, key or token in the tree or anywhere in `main`'s history;
  - no earlier name of a reference scenario in the tree, and how many lines of history still carry one;
  - which commit author addresses will become public;
  - the community files are present;
  - the images build, the bundle packs, and the chart lints and packs;
  - the version's tag is new and the changelog has a section for it.
- [ ] The changelog's *Unreleased* section is renamed to the version, with the date.
- [ ] The chart's `version` and `appVersion` match the release.
- [ ] The history to publish is chosen (below).

## History

The tree is what readers see first, but a public repository shows its whole history. `check` counts the lines of history that still carry an earlier scenario name, and lists the author addresses. Choose one:

1. **Publish `main` as it is.** Every commit stays, with its author address and its old names. This is the default of `publish`.
2. **Publish one snapshot commit.** The public repository starts from a single commit of `main`'s tree; the full history stays in a private repository. Do this before `publish`, in a fresh clone:

   ```bash
   git switch --orphan public && git checkout main -- . && git commit -m "Hopwake <version>"
   ```

   Then create the public repository from that branch, and point `HOPWAKE_REPO` at it.

## The day

```bash
scripts/publish-day.sh publish <version>
```

It runs `check` again, then asks before each step that leaves the machine, and stops at the first one declined or failed:

1. Build the images for amd64 and arm64 and push them to `ghcr.io/<owner>` (`HOPWAKE_IMAGES`).
2. Push the Helm chart to `oci://ghcr.io/<owner>/charts`.
3. Tag `v<version>` on `main` and push the tag.
4. Make the repository public.
5. Turn on private vulnerability reporting, which `SECURITY.md` points to.
6. Create the GitHub release with the install bundle attached and the changelog section as notes.

## The hooks

Each registry needs its own account and its own packaging, so the hooks are published by hand, after the release. Not all of them are ready for that yet:

| Hook | Registry | Ready | What is left |
| --- | --- | --- | --- |
| Go | none | yes | Go modules are fetched from the repository by its tag. |
| Python | PyPI | almost | `pyproject.toml` is complete; `cd pkg/hook/python && uv build && uv publish`. |
| .NET | NuGet | almost | `dotnet pack pkg/hook/dotnet -c Release`, then `dotnet nuget push` to nuget.org. |
| Rust | crates.io | no | `Cargo.toml` says `publish = false`; add a license and repository, then `cargo publish`. |
| Java and the Spring Boot starter | Maven Central | no | The POM needs a release profile (sources, javadoc, signing) and a version other than `0.1.0-SNAPSHOT`. |
| Node, C | none yet | as source | `hopwake-hook.ts` and `hopwake_mark.{c,h}` are copied into a project; each README says how. |

## After

- [ ] The README's quickstart works from a fresh clone of the public repository.
- [ ] The install bundle from the release starts with the published images.
- [ ] `helm install` from the OCI chart starts.
- [ ] A test security report reaches the owner through private reporting.
