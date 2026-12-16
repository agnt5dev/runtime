# Changelog

What changed in each release of the AGNT5 runtime. Versions follow
[Semantic Versioning](https://semver.org); before 1.0, a minor release can
change behavior or configuration, and its entry says how to upgrade.

## Unreleased

### Added

- `PollJobResponse` has `revoked_runs`, and workers can advertise the
  `lease_revocations_v1` protocol capability: a runtime that offers it names
  the runs whose leases it revoked, such as cancelled runs, on a worker's
  next poll response. This runtime doesn't offer it: `revoked_runs` stays
  empty, and a worker learns of a cancelled run at its next lease renewal,
  as before.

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

- Two latency histograms, both measured from record timestamps, since the
  journal keeps no commit time:
  - `agnt5.runtime.processor.commit_to_apply.duration_ms{role, partition_id}`:
    from a record's commit to the processor committing its projection, 0.1 ms
    to 60 s. It covers the records the runtime stamps itself as it appends
    them (`run.assigned`, `run.resumed`, `signal.received`, `timer.fired`),
    timed from that stamp, and lease-fenced worker records, timed from the
    service's receipt; others have no sample. This runtime has no followers,
    so `role` is always `leader`.
  - `agnt5.runtime.run.resume.event_to_assignment.duration_ms{cause}`: from
    the timer or signal that woke a suspended run to the `run.assigned` that
    handed it to a worker, 0.1 ms to 10 minutes. `cause` is `timer`, `signal`,
    `child` or `other`; a resume nothing woke first (an approval answer, a
    manual resume) is timed from itself as `other`.

- `GetRun` takes `unapplied_event_types` and can answer the run's records of
  those types that its projection hasn't applied yet, in `unapplied_records`,
  with `unapplied_included` set. This runtime's stores don't record how far
  the projection got, so it leaves `unapplied_included` false, and a caller
  reads the run's history as before.

### Changed

- A runtime event subscription may select up to 11 event types, up from 10.

- The dispatch-stage latency histograms, such as
  `agnt5.runtime.pull.queue_to_assignment.duration_ms`, have buckets at 1, 2,
  5, 10, 20, 50 and 100 ms, where they used to start at 100 ms. They keep
  their names, labels and top buckets, and export 7 more bucket series each.

- The public `Append` refuses `instance.dead_letter_ops_expired` and
  `instance.messages_swept` records. The runtime writes these itself.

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

### Fixed

- Lower CPU use under load when `OTEL_EXPORTER_OTLP_ENDPOINT` is set. The
  runtime no longer creates the debug- and trace-level spans of its gRPC and
  HTTP/2 libraries, which nothing recorded.

- Lower CPU use while a dispatch backlog drains. The runtime used to decode
  every queued run on a page each time it looked at the page, even runs whose
  component already had as many dispatches in flight as it may. It now
  remembers what it needs from a run it has read once, and reads the rest of
  the run only to dispatch it. Dispatch order and per-component limits are
  unchanged.

- A pull worker no longer loses the jobs it is running when its session token
  expires. The worker registers a new session and carries on with those jobs
  under it; the runtime used to refuse its completions, renewals, durable steps
  and entity-state writes as stale, so each run waited for its lease to expire.
  A strictly newer session of the same worker, for the same project and
  deployment, now holds the leases granted to that worker's older session. An
  older session, another worker, another lease, a revoked session, and leases
  granted before this release are still refused. Refused worker writes are now
  logged at warn, at most once a second per reason and project, and
  `agnt5.runtime.engine.pull_session.lease_check{outcome, reason}` counts
  checks presented under a session other than the granted one.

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
