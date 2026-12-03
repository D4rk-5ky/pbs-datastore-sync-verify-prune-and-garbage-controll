# Verification — 0.0.9

## Scope and provenance

The immediate baseline is the verified 0.0.8 release ZIP from this chat. The original supplied 0.0.7 source ZIP is also used as a path-preservation baseline. All 21 immediate-baseline paths and all 19 original source paths are retained. The input MQTT archive was read in full as a design/reference input; its app-specific integration prose was not treated as user authorization to replace this app's configuration or final-event behavior.

Official PBS source and current PBS/Home Assistant documentation were researched online; links and format limitations are in PBS_OUTPUT_REFERENCE.md. The implementation observes existing command output rather than changing PBS command arguments, introducing extra task launches or guessing job completion from text. Existing command order, failure-stop semantics, retention safeguards, logging and final notification rules are retained. The existing MQTT publisher now supports optional live batches on one connection; ordinary final-event calls remain single publications.

## Checks before packaging

- **54/54 offline unit/integration tests pass**, including all 33 inherited tests and 21 new tests. No external maintenance, mail delivery or broker publishing is performed.
- Python **3.14.4**: all **11 Python files compile** in memory without bytecode and parse with Python 3.9 grammar. This is not a full Python 3.9–3.13 runtime matrix.
- Both TOML files exactly match the complete default schema: **46 settings**. All settings are documented in README.md. Live defaults to disabled; dry-run defaults and notification opt-ins remain safe.
- Code-map name coverage for all **125 manually defined application/test functions and classes**, with descriptions reviewed against source. Existing and new command/HA block behavior is documented.
- Launcher `--help`/`--version` remain information-only and report 0.0.9. The internal MQTT worker help/version are also checked without reading stdin or sending.
- The supplied disclaimer block is preserved verbatim. Original license, dependencies and logging/mail modules are preserved.
- Source-derived parser fixtures exercise decimal/binary units, timestamp/bracketed-prefix normalization, scoped group/snapshot variants, sparse archive summaries, separate verify read/logical bytes, no aggregate double counting, interval/short-window sampling, prune decisions and GC phases/prefix-scan counters. Unknown formats stay unknown and available as latest output.
- Reporting tests cover enabled-job totals and active ordinal, disabled/failed/skipped jobs, immutable snapshots, concurrent readers, background terminal publication, retention/discovery, preflight, dry-run isolation, interruption, observer failure, original final-failure events and independent delivery outcomes.
- Worker tests mock the MQTT client/process contracts: one connection per batch, QoS/retention/TLS/CA forwarding, stdin-only credentials and a hard timeout. A harmless local child verifies real stdout/stderr observer capture.
- `live-preview-card.yaml` parses as YAML. Its Jinja renders with strict undefined-variable checking and Home Assistant helper stubs for running, empty-progress, completed-result and lost-newer-heartbeat states. The job table and separate interval/PBS rate labels are inspected in the rendered text. This does not validate the actual Home Assistant frontend/integration.

## Archive verification

RELEASE_MANIFEST.json records current file sizes/SHA-256 and comparisons with both baseline archives. The old manifests are retained in provenance/. Its own digest is excluded to avoid recursion and is covered by the ZIP checksum. The external version-specific verification report records final ZIP CRC/unique-safe-path/exact-membership/hash checks, baseline-path preservation, cache-free contents, fresh extraction, compilation, help/version and all 54 tests from that extraction.

## Limits / target-system checks

No live PBS host/datastore was available. Exact installed PBS command support, task completion, namespace/push/concurrent-worker formatting and output latency remain unverified. Some versions/formats will show unknown progress; original output remains logged. The researched byte output is archive-summary data, not continuous inside-archive telemetry. No live byte speed is available for prune/GC from supported output.

This environment denies socket creation, including loopback; a local broker attempt failed with PermissionError before binding. Broker connections/acknowledgments and end-to-end discovery/state delivery were therefore not tested with real sockets. No real Home Assistant, MQTT authentication/TLS endpoint, sendmail/Postfix delivery, Paho version matrix or Python runtime matrix was exercised. Tests use mocks, source-derived synthetic output and harmless child executables.

Power loss, forced termination, disk-full behavior, very large output, multi-process scheduling/overlap and prolonged publisher failure were not stress-tested. Live transport is optional/best-effort; hard termination can leave an unknown outcome. A live warning never changes the existing PBS/final-notification exit result. No overlap lock, rollback or independent PBS task polling was added.
