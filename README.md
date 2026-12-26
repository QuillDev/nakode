# Nakode

A provider-neutral agent server and terminal workspace for running, steering, and orchestrating coding agents. Nakode owns the workspace runtime and session state on the server, while the included TUI (or any client built on the SDK) plugs in as a thin frontend.

*Experimental and under active development.*

## Why Nakode

- **Provider-neutral.** Run sessions across providers like Claude and Codex under one consistent interface, quota view, and tool layer.
- **Sessions that outlive your terminal.** Canonical session state stays on the server, so you can detach, reconnect, or drive the same session from multiple clients without losing context.
- **Built for multi-agent orchestration.** Delegate work to child sessions, pass images cleanly across turns, and steer running agents mid-flight.
- **Replaceable frontends.** Use the built-in TUI or build your own UI on top of the generated API and SDK.

## Install

On macOS with Homebrew:

```sh
brew install quilldev/tap/nakode
```

Or install from a local checkout:

```sh
./install.sh
```

## Docs

Detailed architecture and feature specs live in `docs/`:

- [Frontend development & SDK](docs/frontend-development.md)
- [SDK architecture](docs/sdk-architecture.md)
- [TUI evaluation harness](docs/tui-evaluation.md)
- [Application-owned AI execution](docs/application-owned-ai-execution.md)
- [Session status inventory](docs/session-status.md)
- [Browse all docs](docs/)
