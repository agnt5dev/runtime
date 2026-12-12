# Changelog

What changed in each release of the AGNT5 runtime. Versions follow
[Semantic Versioning](https://semver.org); before 1.0, a minor release can
change behavior or configuration, and its entry says how to upgrade.

## Unreleased

### Added

- The engine has `ChangeInstanceState`, `ReadInstanceState`,
  `KeepInstanceStateReads` and `InstanceStateHistory`, for an agent
  instance's durable state. Like agent instances, this runtime doesn't have
  them: they answer `UNIMPLEMENTED`, and the PostgreSQL and SQLite stores
  refuse state data.

- `EngineService` has `SetInstanceCron`, `CancelInstanceCron` and
  `ListInstanceCrons`, for crons on agent instances. This runtime doesn't have
  agent instances, so it answers them `UNIMPLEMENTED`.

- The `Run` message has `held_ms`: how long workers have held the run under a
  lease, added up across its attempts, retries and resumes. Time a run spends
  waiting for a worker or for a signal doesn't count.

### Changed

- The public `Append` refuses `cron.set`, `cron.cancel` and `cron.held`
  records, and `timer.*` records whose `timer_key` starts with `cron:` or whose
  `timer_id` is a cron occurrence's (`cron-` and 32 hex digits). The runtime
  writes these itself.

- A coordinator connected to the control plane reports an organization’s
  persistent-worker limit refusal during worker registration.

- Agents declared `per="user"`, which keep one instance per user of an app,
  need agent instances, which this runtime doesn't have. A worker serving one
  is refused when it registers (`FAILED_PRECONDITION`, naming the agent)
  instead of its calls running as plain runs, and the PostgreSQL and SQLite
  stores refuse instance data.


- A worker serving an agent declared `per="resource"` is refused when it
  registers too, as one declared `per="user"` is: both need agent instances.

## 0.1.0 - 2026-11-15

The first release.

### Added

- A single-process runtime for AGNT5 workers. It runs functions, workflows and
  agents durably: each step is recorded in a journal, a crashed worker's runs
  move to a healthy worker, and a sleep or a pause for a person's answer
  survives a restart.
- Storage on PostgreSQL, a local SQLite file, or Turso.
- `agnt5-runtime --version`, and the version in the startup log.
- The `ghcr.io/agnt5dev/agnt5-runtime` container image, published for each
  release.

### Known issues

- A run resumed from a durable timer stays leased to the worker that suspended
  it. If that worker crashes, a healthy worker takes the run only after the
  lease expires, about 60 seconds later.
