# Security Policy

## Project status & supported versions

Archite is currently in early, experimental development with no stable releases yet. Do not run it in production or with sensitive team workflows.

## Reporting a security issue

Please **do not** report security vulnerabilities through public GitHub issues, discussions, or pull requests.

Instead, report them privately using GitHub's **Private Vulnerability Reporting**:

1. Open the **Security** tab of this repository.
2. Click **Report a vulnerability** (or go directly to [new private security advisory](https://github.com/archite-os/archite/security/advisories/new)).

To help triage and reproduce the issue quickly, please include as much of the following as possible:

- **Type of issue** (e.g., socket permission bypass, command injection, path traversal, secret leakage, sandbox escape)
- **Full paths of the affected source file(s)**
- **Location of the affected code** (branch, tag, full SHA-256 commit hash, or direct URL)
- **Special configuration** required to reproduce the issue (OS, kernel/sandbox setup, Go version, flags)
- **Step-by-step instructions** to reproduce the issue
- **Proof-of-concept or exploit code** (if possible)
- **Impact of the issue**, including how an attacker might exploit it

## What to expect

- **Response & triage:** Archite is a personal experimental project, so reports are handled on a **best-effort** basis with no formal SLA. I will acknowledge reports as soon as possible.
- **Coordinated disclosure:** Please allow reasonable time to investigate and ship a fix before disclosing the vulnerability publicly.
- **No bug bounty:** There is currently no paid bug bounty program.

## Scope

- **In scope:** Archite's daemon, local Unix domain socket permissions and `flock` locking, gRPC surface, credential/telemetry handling, and (as implemented) sandbox, git worktree, and proxy/egress boundaries.
- **Out of scope:** Vulnerabilities inside third-party coding CLIs or external model providers themselves—please report those upstream to their respective maintainers.

## Preferred languages

Reports are preferred in **English**.
