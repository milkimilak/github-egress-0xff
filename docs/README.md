# Documentation

This directory is the main reference for `github-egress` and `egressd`.

- [Architecture](architecture.md): components, lifecycle, runner selection, TCP
  and UDP data paths.
- [Configuration](configuration.md): YAML fields, defaults, and common
  deployment profiles.
- [Operations](operations.md): build, run, observe, administer, and troubleshoot.
- [Protocol](protocol.md): tunnel frame format, handshake, heartbeat, TCP stream
  frames, and UDP association frames.
- [GitHub Actions](github-actions.md): workflow dispatch, repository preflight,
  runner identity, and rate-limit behavior.
- [Security](security.md): listener exposure, token model, destination policy,
  DNS handling, logging, and backpressure.
- [Testing](testing.md): automated tests, smoke scenarios, and CI commands.
- [Limitations](limitations.md): unsupported features and operational
  assumptions.

The root [README](../README.md) gives a shorter product overview and a local
quick-start.
