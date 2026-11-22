# Releasing Hopwake

Hopwake is published all at once: the images, the Helm chart, the install bundle, the hooks and the repository itself, on one day, after every queued change has landed on `main`. `scripts/publish-day.sh` does the checking and the publishing steps; this page is the checklist around it.

## Before the day

- [ ] Every queued change has landed on `main`, and `main` matches `origin/main`.
- [ ] `scripts/publish-day.sh check <version>` passes, with nothing left to decide. It is read-only and checks:
  - the working tree is clean and `scripts/ci.sh` passes, guides included;
  - no blocked word, key or token in the tree or anywhere in `main`'s history;
  - no file over 5 MB anywhere in `main`'s history, such as a built binary;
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

Each registry needs its own account, so the hooks are published by hand, after the release. Each is packaged and checked; set the version to the release's first.

| Hook | Registry | Command |
| --- | --- | --- |
| Go | none | Go modules are fetched from the repository by its tag. |
| Python | PyPI, `hopwake-hook` | `cd pkg/hook/python && uv build && uv publish` |
| .NET | NuGet, `Hopwake.Hook` | `dotnet pack pkg/hook/dotnet/src/Hopwake.Hook -c Release`, then `dotnet nuget push` to nuget.org |
| Rust | crates.io, `hopwake-hook` | `cd pkg/hook/rust && cargo publish` |
| Java and the Spring Boot starter | Maven Central, `dev.hopwake:hopwake-hook` and `dev.hopwake:hopwake-spring-boot-starter` | `mvn -f pkg/hook/java/pom.xml versions:set -DnewVersion=<version>`, then `mvn -f pkg/hook/java/pom.xml -P release deploy` (signs with your GPG key, sends through the Central Portal) |
| Node, C | none | Copied into a project as source (`hopwake-hook.ts`, `hopwake_mark.{c,h}`); each README says how. |

**Maven Central's namespace.** `dev.hopwake` is proven by the domain `hopwake.dev`: register the namespace in the Central Portal, which gives a verification key, and add it as a TXT record on `hopwake.dev`. The `central` server in `~/.m2/settings.xml` holds the Portal's user token.

## After

- [ ] The README's quickstart works from a fresh clone of the public repository.
- [ ] The install bundle from the release starts with the published images.
- [ ] `helm install` from the OCI chart starts.
- [ ] A test security report reaches the owner through private reporting.
