# Archite

This project is an server first multi-agent workspace, which orchestrates existing coding CLIs as reviewable task graphs.

Archite is not another LLM wrapper or a drop-in replacement for the tools you already have, it's a daemon that sits underneath them.
It allows you to break your work down into visual DAGs, isolate steps in its own sandbox and have the control of what actually gets merged.

> [!WARNING]
Experimental software — do not use in production or with real teams.**
Archite is an active engineering lab, with multiple experiments going on.
Nothing in here should be trusted for any real team workflows until the MVP is complete,
and its metrics are properly measured and aggregated.


## Why this exists

I started Archite because I wanted to take some great features from the various coding harnesses out there and blend them with a few of my own. It's also a way for me to get my hands dirty and really get to grips with agent orchestration and memory systems.

The vision is a visual, deterministic workspace where AI does the heavy lifting and engineers stay in control. 

Prompts become inspectable DAGs on a node canvas that you can modify, then AI agents are routed via a self-adjusting skill taxonomy. But assuming agents will eventually hallucinate or hit a prompt injection, every agent runs inside an OS-level sandbox, backed by a fresh hot/cold memory layer anchored to the actual codebase.

Putting it all in one server means that the system continuously learns from how the dev team works across projects.

## Road to MVP

The repo is currently at early dev stage.

### Building for MVP
- [ ] **DAG engine** — split prompts into inspectable, pauseable task graphs
- [ ] **CLI adapter layer** — orchestrate existing coding CLIs and custom providers
- [ ] **Sandboxed worktrees** — OS-level isolation + per-node git worktrees behind a proxy/egress boundary
- [ ] **Structured memory (hot / cold path)** — deterministic context retrieval anchored to the actual codebase, with async background consolidation
- [ ] **Run logger & baseline metrics** — record runs, costs, pass rates, and manual rewrites to evaluate whether the experiments actually hold up
- [ ] **Node-canvas UI** — local Wails + Svelte workspace to inspect and steer graphs

*Explicitly post-MVP:* multi-user remote mode, auto-discovered skill taxonomies, shadow run routing campaigns and self-healing meta-agents.

## Repository layout

```text
archite/
├── pkg/protocol/   # .proto definitions, buf config, and generated Go/gRPC stubs
├── server/         # Go daemon (cmd/server) and internal packages (app, config, obs, adapters/grpc)
├── justfile        # Local build, lint, codegen, and test automation
└── go.work         # Go workspace wiring modules together
```

## Quick start

**Requirements:** Go (to match go.work), just and **Git 2.41+** (this repository uses Git's sha256 object format).

```sh
just verify      # run linters, checks, and test suites
just dev-server  # start the daemon over a local Unix socket
```

---

[Contributing](./CONTRIBUTING.md) · [License](./LICENSE)
