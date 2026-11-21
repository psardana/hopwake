# Security policy

## Reporting a vulnerability

Please do **not** open a public issue for a security problem.

Report it privately through GitHub: on the repository's **Security** tab, choose **Report a vulnerability**. Only the maintainers see the report.

Tell us what you found, how to reproduce it, and what an attacker could do with it. We reply within 14 days, keep you informed while we fix it, and credit you in the release notes unless you would rather not be named.

## What is in scope

Hopwake reads other systems' data and holds credentials for them, so these matter most:

- the tap, the hooks and the journey service: anything that lets a caller read another project's data, change a watch or a mapping without the role for it, or bypass sign-in;
- payload redaction: a field on the project's `redact` list that leaves a service or the tap unredacted;
- credentials: a token, password or key exposed in logs, errors, the page or a hop event;
- the deployment files under `deploy/`: a default that opens a port or a store to the internet.

The test users, tokens and keys in `deploy/access.dev.yaml` and the local sign-in provider are for one machine and are public by design; using them anywhere else is not a vulnerability in Hopwake, but please tell us if the docs make that unclear.

## Supported versions

Hopwake has no releases yet. Fixes go into the main branch.
