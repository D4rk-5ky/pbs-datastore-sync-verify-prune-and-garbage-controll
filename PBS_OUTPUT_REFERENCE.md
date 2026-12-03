# PBS terminal-output research and parser scope

Research date: 2026-11-23. Official Proxmox project sources and PBS documentation were consulted online. Formats below describe the retrieved source; parser support is best-effort across PBS versions. No live PBS host was available to validate this project's exact installed release, remote/push mode or concurrent-worker formatting. This document is implementation evidence, not a guarantee of telemetry that PBS does not emit.

## Execution and capture

The manager's [run-job and GC entry points](https://github.com/proxmox/proxmox-backup/blob/master/src/bin/proxmox-backup-manager.rs) pass normal text-mode results to the client's task-log display. [Task-log handling](https://github.com/proxmox/proxmox-backup/blob/master/pbs-client/src/task_log.rs) polls/prints lines and checks the worker outcome. The app keeps its existing commands and text output. It observes both existing pipes, with no extra task launches, API polling, flags or changes to retention/execution safety.

## Sync

[Pull implementation](https://github.com/proxmox/proxmox-backup/blob/master/src/server/pull.rs) logs archive boundaries, transfer summaries after an archive's chunk work, and StoreProgress counters. It does not provide a continuous byte counter inside that archive in the retrieved implementation. Only archive summary bytes are accumulated; final aggregate summaries are ignored to avoid double counting. Download/upload summary patterns with compatible syntax are accepted, but unsupported push/version-specific formats stay unknown.

[StoreProgress formatting](https://github.com/proxmox/proxmox-backup/blob/master/pbs-datastore/src/store_progress.rs) distinguishes groups, snapshots, and snapshots within the current group. Its percentage interpolates snapshots across groups, not transferred bytes. Namespace enumeration can restart. [Current sync documentation](https://pbs.proxmox.com/docs/managing-remotes.html) also describes push mode and concurrent groups with prefixed/buffered log lines. Timestamp and bracketed group prefixes are supported; other output forms are shown as latest text without guessed counters. Parallel groups may interleave current-item context.

## Verify

[Verification implementation](https://github.com/proxmox/proxmox-backup/blob/master/src/backup/verify.rs) logs group/snapshot progress and per-index read/decoded byte totals with corresponding speeds. The parser tracks read bytes and decoded/logical bytes separately. It uses the first (read) speed; it does not call this network throughput. The printed values are rounded MiB, and archive summaries may be sparse. Snapshots excluded by PBS's verification filter still participate in enumerated progress.

## Prune

[Prune-job implementation](https://github.com/proxmox/proxmox-backup/blob/master/src/server/prune_job.rs) iterates groups and logs each snapshot decision; [decision labels](https://github.com/proxmox/proxmox-backup/blob/master/pbs-datastore/src/prune.rs) distinguish normal keep, partial keep, protected and remove. No up-front total, bytes processed or MB/s counter is emitted in that loop. The parser reports observed decisions with an unknown denominator. Decisions precede removal attempts, so remove counts do not certify successful deletion.

## Garbage collection

[Datastore mark/GC implementation](https://github.com/proxmox/proxmox-backup/blob/master/pbs-datastore/src/datastore.rs) logs two phases, mark percentages/index-file counts and final removal/usage totals. [Chunk-store sweep implementation](https://github.com/proxmox/proxmox-backup/blob/master/pbs-datastore/src/chunk_store.rs) logs sweep percentages and observed chunk counts; its scan traverses chunk prefixes. A chunk-count denominator must not be inferred from this percent. Legacy percentage/chunk-count and removed-byte summaries are also recognized from [PBS's documented GC example](https://github.com/proxmox/proxmox-backup/blob/master/docs/backup-client.rst). No reliable live GC/prune byte rate is derived from totals printed at the end.

## Home Assistant and the supplied template

The supplied MQTT archive is a design/reference input, not instructions to replace this app's config, completion messages or safety behavior. The PBS card adapts its discovery/manufacturer selection and run-ID-aware heartbeat/result fallback. The app reuses its own MQTT publisher, authentication/TLS config and completion paths rather than introducing another broker schema. See [MQTT discovery](https://www.home-assistant.io/integrations/mqtt/#mqtt-discovery) and [MQTT sensor configuration](https://www.home-assistant.io/integrations/sensor.mqtt/) for retained discovery, attributes and sensor expiration.

Source-derived fixture tests cover recognized patterns, unknown formats, rates, job selection and failure isolation. They are synthetic examples matching retrieved source formats, not captured production logs. Runtime/stress tests on the user's PBS and Home Assistant remain necessary to establish exact compatibility.
