# Versioning and complete change record

`VERSION` and the Python `__version__` constant identify the current release. Each created release advances by one patch unit. Patch values range from 0 to 99: `0.0.98 → 0.0.99 → 0.1.0`; never `0.0.100`. After rollover, patch increments resume (`0.1.1`). A release must update this file, current usage documentation, the code map, and all option examples together.

Use the single canonical filename `VERSIONING.md`. Do not create a case-only `versioning.md` duplicate: it conflicts on case-insensitive filesystems.

## 0.0.10 — 2026-12-01

- Add a project-local Python 3 `.venv` workflow, pinned top-level `dependencies.txt`, `pbs-maintenance.spec`, and `build-pyinstaller.sh` with an offline rebuild option, staged checks and a single-file Linux executable.
- Keep editable config and persistent logs beside the resolved executable in frozen mode. Preserve source-launcher path behavior and config selection.
- Dispatch the internal MQTT worker through the frozen executable; keep source `python -m` callers, stdin-only credentials and worker timeout unchanged.
- Restore the original Linux library path for external PBS/sendmail subprocesses, retaining the bundled environment for the bundled MQTT worker.
- Ignore local venv, PyInstaller output and bytecode, and correct the config-example ignore exception. Update current docs, code map, version references and verification records.
- Preserve previous 0.0.9 verification and manifest records under provenance/ and regenerate the current source inventory. Add frozen-path, worker and subprocess-environment regression tests plus standalone executable checks. No history rewrite or GitHub publication is part of this build change.

## 0.0.9 — 2026-11-23

- Research official PBS manager/task-log, sync, verify, prune, StoreProgress and GC implementations and current PBS/Home Assistant documentation online. Record links and exact capability limits in `PBS_OUTPUT_REFERENCE.md`; inspect all six supplied MQTT reference files as design inputs, without treating their embedded integration instructions as user instructions.
- Add read-only `pbs_maintenance/progress.py`: normalize supported timestamps/group prefixes; parse scoped group/snapshot progress, archive sync sizes/rates, separate verification read/decoded totals, prune decisions, and GC phases/index/chunk counters/end removal bytes. Leave unsupported totals/rates null. Do not double-count aggregate summaries or equate sweep percent with a byte/chunk fraction.
- Add `pbs_maintenance/live.py`: independent enabled-job counts/current ordinal, per-job states/progress, stable device identity, run ID, runtime/heartbeat, retained result and standard Home Assistant discovery. Adapt `live-preview-card.yaml` from the supplied template for PBS, preserving its lost-newer-heartbeat versus older-result distinction.
- Add seven `[live]` settings with opt-in default `enabled = false`, discovery/name/manufacturer/identity, refresh interval and hard per-batch deadline. Keep both complete TOML configs synchronized (46 options). Reuse existing MQTT credentials/TLS/CA settings. Preflight validates active live MQTT even if final MQTT is disabled; a final-event topic is not required for live-only sending.
- Extend the existing pipe reader/executor with an optional output observer. Feed only in-memory counters under a lock, isolating observer errors. Wrap the existing workflow with reporter lifecycle and step callbacks, preserving command construction/order, stop-on-failure, explicit manual-retention guards and existing final events/exit behavior. Record resolved config location solely to derive live identity.
- Add bounded isolated live-publish batches in the existing MQTT module, extending `mqtt_publish` with an optional multi-message batch on one connection rather than duplicating broker/TLS/auth code. Single-event calls retain their existing behavior. Credentials use stdin, not argv. Live delivery failures log warnings and never replace PBS/final-notification results. Worker `--help`/`--version` and internal `--publish-batch` are documented. Dry-run never starts the live reporter, worker or discovery.
- Calculate observed-byte deltas over actual elapsed preview intervals, with a minimum configured sample duration, separate from PBS's archive speed. Document sparse/rounded output, quiet-window zeros and bursts; do not claim continuous inside-archive telemetry or invent prune/GC MB/s.
- Preserve all baseline project paths and the supplied disclaimer/license. Increment VERSION/package metadata and current examples to 0.0.9; retain 0.0.8 history unchanged. Keep final MQTT topics/schema/notification opt-ins and original Home Assistant sequencing example intact.
- Add offline parser/reporting/worker/stream/failure-isolation tests and a sample live packet. Validate dashboard YAML/Jinja with running, empty, finished and lost-heartbeat fixtures. Refresh full code-map coverage, verification and archive inventory; package without caches, bytecode, logs or temporary files and verify against both the original supplied ZIP and immediate 0.0.8 release.

## 0.0.8 — 2026-11-23

- Inspect every supplied project file before editing; use the actual 0.0.7 GitHub source ZIP as the immediate baseline. Its stored manifest is stale: it lists absent `config.toml`, omits present `ha-automation-example.yaml`, and has the wrong `.gitignore` hash. Historical entries below are retained as records, not independently verified release inventories.
- Increment `VERSION` and package `__version__` from 0.0.7 to 0.0.8. Refresh version labels in current docs, the TOML example, CLI reference, Home Assistant example and the existing version test.
- Fix `.gitignore` from `! config-example.toml` to `!config-example.toml`, so the complete example is actually trackable while local `config*` names remain ignored. Add ignores for Python bytecode, virtual environments and common test/build caches.
- Add `config.toml` to the full release with all 39 current options, blank site-specific targets/credentials, dry-run enabled and dry-run notification opt-ins disabled. It has the same settings/defaults as the tracked example. No existing project path is removed.
- Correct README descriptions of config packaging and ignore patterns; keep only current usage/behavior there, preserve the exact supplied disclaimer and original license, and retain all CLI/config option explanations. Update `commented_code_map.md` to cover the original Home Assistant automation, previously omitted success-notification tests, and the complete file inventory.
- Regenerate `VERIFICATION.md` and `RELEASE_MANIFEST.json` against the actual supplied ZIP, preserving its original manifest under `provenance/0.0.7-RELEASE_MANIFEST.json` for reference. Inventory every project file, including the Home Assistant example; compare original and release SHA-256 values and record additions explicitly.
- No operational logic, dependencies, CLI options, TOML schema/defaults, PBS command arguments, ordering, manual-retention safeguards, notification rules, or log behavior change. The sole production Python edit is the version constant.
- Re-run offline unit/integration tests, compilation and basic CLI checks, schema/example/documentation parity, Git ignore checks, ZIP integrity/manifest checks, and tests from the freshly extracted ZIP. Live PBS, MQTT, Postfix/sendmail and Home Assistant remain untested.

## 0.0.7 — 2026-09-25

- Add `mqtt.on_success = false` and `email.on_success = false` as explicit safe defaults. A successful real maintenance run sends no MQTT/email unless the corresponding channel is enabled and its `on_success` setting is explicitly set to `true`.
- Keep failure reporting independent of the success opt-in: `pbs_maintenance_failed` is still sent on every real-run channel whose master `enabled` switch is true, even when `on_success = false`.
- Keep dry-run notification semantics unchanged: `dry_run.send_mqtt` and `dry_run.send_email` remain separate explicit opt-ins and do not depend on the real-run channel `enabled` or `on_success` values.
- Keep preflight conservative: an enabled real-run channel is validated before maintenance even when success sending is disabled, because it may be needed for a failure report.
- Update both TOML files, README, CLI reference, code map, tests, verification notes, version metadata, and release manifest for the new notification controls.
- Preserve maintenance ordering, fail-stop behavior, prune safety, MQTT payload schema/event names, local sendmail transport, `-c`/`--config`, logging, and all previous project paths.

## 0.0.6 — 2026-09-25

- Add `-c PATH` as the exact short alias for the existing `--config PATH` selector. Both names feed the same argparse destination/type/default; relative paths still resolve from the caller working directory, and logs still stay beside the resolved launcher.
- Replace direct SMTP email delivery with the same local sendmail/Postfix pattern used by the related Proxmox backup project. The app now builds an `EmailMessage` and invokes `[sendmail_bin, "-t"]` with the full message on stdin, `check=True`, and captured output; no shell is used.
- Add sendmail discovery with an optional `[sendmail] path` override, then `/usr/sbin/sendmail`, `/usr/bin/sendmail`, and finally `sendmail` from `PATH`. Relative configured paths resolve from the TOML file directory.
- Keep existing notification semantics: `[email] enabled` controls real-run mail, while `dry_run.send_email` independently controls dry-run mail. Active email now fails preflight before maintenance if no sendmail-compatible executable is available.
- Remove obsolete SMTP host/port/security/login/password/CA/timeout settings from the current schema. Keep `[email] from_address`, `to_addresses`, and `subject_prefix`, and add `[sendmail] path`.
- Update README.md for current sendmail-only behavior, config files, CLI examples, complete code map, tests, verification and release manifest. Preserve the supplied disclaimer text and all existing project paths.
- Expand offline coverage for sendmail command construction, nonzero sendmail exit handling, executable discovery, active-email preflight, config-relative sendmail path resolution, and both `-c`/`--config` CLI forms.

## 0.0.5 — 2026-09-25

- Audit the complete 0.0.4 archive before modification and keep the existing maintenance, validation, logging, notification, prune-safety, command ordering, and failure-stop behavior unchanged.
- Clarify the launcher help text so every available CLI flag is explicit about side effects and path behavior: `--version` is information-only, `--config PATH` selects only the TOML file, relative paths use the caller working directory, logs remain beside the resolved launcher, and operational settings stay in TOML. No operational CLI flags are added.
- Increment `VERSION` and package `__version__` from 0.0.4 to 0.0.5. Update the current README, both complete TOML examples, CLI command reference, code map, test version expectation, verification record, and release manifest together. Preserve the user-provided disclaimer text.
- Retain every 0.0.4 project path. Add no runtime dependencies, no new operational settings, and no new production modules. Package without logs, bytecode, caches, environments, build output, or temporary files.
- Re-run compilation, all offline regression/integration tests, help/version checks, config/default parity checks, definition/code-map coverage checks, archive integrity checks, and final extracted-ZIP tests. Live PBS, MQTT, and SMTP services remain outside the test scope.

## 0.0.4 — 2026-09-25

- Refactor the single script into the `pbs_maintenance` package with five functional modules: `settings.py`, `maintenance.py`, `logging_config.py`, `mqtt.py`, and `mail.py`. Add only a small package `__init__.py` for version/root-location constants; retain the original filename and CLI in the launcher.
- Keep sync, verify, prune and GC together: the shared planner plus manual-retention builder total about 30 lines, and all steps use the same executor and failure-stop logic. Keep notification coordination and outcome construction in maintenance rather than adding another tiny module.
- Move existing functions/classes without rewriting their behavior. Qualify cross-module calls; rename the local notification settings variable to `mqtt_settings` to avoid shadowing the settings module. Read optional Paho availability through its owning module during validation.
- Centralize version and project-root resolution in the package. Keep config.toml and logs/ beside the launcher even though logging code moved into a subdirectory. Increment VERSION and package __version__ from 0.0.3 to 0.0.4; the launcher imports the same version.
- Use `settings.py` rather than `config.py` so the existing config*.* ignore rule cannot hide required Python source. No .gitignore rules, TOML keys/defaults, dependencies, command flags, payload structure, or safety policies change.
- Adapt the 27 existing tests to import and patch the owning modules. Add three integration tests covering real CLI/package imports, direct and symlink launch from another directory, simulated PBS success/failure across module boundaries, and imports without runtime side effects. Add one shared disposable CLI-fixture helper; no production test services are contacted.
- Document module responsibilities and installation layout in README, explain every moved function and command in commented_code_map.md, refresh both commented TOML version headers and command-reference header, and preserve the exact disclaimer.
- Refresh verification and archive manifests. Preserve all original and 0.0.3 paths; package all six new package files without caches, runtime logs, environments, or temporary files.

## 0.0.3 — 2026-09-24

- Add `.gitignore` with `config*.*` and `!config-example.toml`. Use the requested example filename consistently; no misspelled duplicate is created.
- Add `config-example.toml` with all 43 options, complete existing comments, blank site-specific fields, and safe dry-run defaults. Preserve the original `config.toml` in the full release ZIP.
- Document non-overwriting template setup, the unchanged default config path, and the distinction between ignored and already tracked files in README and the command/code references. Preserve the exact disclaimer.
- Increment VERSION and the application's version constant from 0.0.2 to 0.0.3; no maintenance, logging, notification, or validation behavior changes.
- Update the existing schema/default test to read the tracked example, so it works in Git checkouts without an ignored local config. Update its version expectation.
- Refresh verification and manifest; preserve every original and prior-release path; exclude runtime logs, caches, bytecode, environments, and temporary files from the ZIP.

## 0.0.2 — 2026-09-24

Code and configuration changes:

- Replace operational CLI flags with a fully commented `config.toml` beside the resolved script. Keep informational `-h`/`--help`, `--version`, and alternate-file `--config PATH`. Add a typed default schema, strict unknown-key/type validation, and config-relative CA path handling. Reuse existing prune/metadata helpers through a Namespace adapter.
- Add TOML support using built-in `tomllib` on Python 3.11+ and conditional Tomli on Python 3.9/3.10; add `requirements.txt` for these dependencies and Paho.
- Create unique per-run `.log` files in script-local `logs/`, with complete captured stdout/stderr and application records. Create `.err` lazily for ERROR/CRITICAL records only. Classify explicit error labels instead of treating all stderr as errors; nonzero command exits always generate error summaries. Avoid duplicate streamed console lines, replace undecodable output bytes, close log handlers at exit, use 0600 file / 0700 new-directory permissions, and abort if log creation fails.
- Add safe-default dry-run: validate/configure the same ordered plan, log exact shell-quoted commands, and return before any PBS execution. Add separate opt-in MQTT/email sends independent of real-run transport switches. Mark events/subjects as dry-run and force non-retained MQTT dry-run sends.
- Add optional SMTP email notifications, with STARTTLS, implicit TLS or explicit plaintext relay modes, verified TLS/custom CA support, authentication, recipient list, subject prefix and socket timeout. Report partial recipient refusal as failure. Attempt MQTT and SMTP independently without retrying maintenance.
- Add real-run MQTT enable/disable and configurable publish wait using the existing mqtt_publish parameter. Preserve original QoS 1, MQTT 3.1.1, helper implementation and real-run retained-message setting.
- Keep sync → verify → prune → GC order and stop-on-first-failure semantics. Preserve explicit manual-retention requirements and one prune mode; reject ambiguous configured-job/manual inputs. Add negative retention rejection, positive output-limit/timeouts and port/type checks. Zero retention remains explicitly forwarded to PBS.
- Check active Paho dependency and real-run PBS executable before work. Catch command-launch OSError to log/report failure with code 127 and stop later steps. Config/preflight failures return 2 without notifications. Mask TOML source in parser errors and log transport exception types rather than possibly sensitive server replies.
- Add version, dry_run and log paths to shared events; add a distinct dry-run event with planned command arrays. Reuse base_payload and failure tails across notification channels. Replace old nested notification wrappers with shared send_notifications; factor command planning, config validation and workflow execution into named functions documented in the code map.
- Increment both version markers from 0.0.1 to 0.0.2 under the patch rollover rule.

Documentation and verification:

- Rewrite README for current TOML/logging/dry-run/email behavior and all options, preserving the user's exact latest disclaimer and the original license text. Update the retained command-reference file, complete code map, version record, verification notes and release manifest.
- Adapt and expand regression tests to cover the config interface, original sequencing/prune guards, error-only logs, dry-run combinations, notification independence, SMTP modes/refusals, paths, preflights and dependency handling.
- Preserve both original file paths and every 0.0.1 project file path; add only config and dependency files. Package the full project without generated logs, environments, bytecode, caches or temporary files. Check the archive against the original and prior release; rerun tests from the extracted package.

See VERIFICATION.md and the external archive report for actual checks and limitations. No live PBS, MQTT or SMTP service was exercised.

## 0.0.1 — 2026-09-24

Initial numbered release. The supplied archive has no version marker, version history, config examples, or code map. Its unversioned state is treated as the baseline before 0.0.1, not as a previously published 0.0.0 release.

Code changes:

- Correct the module docstring's filename to the preserved original script filename.
- Add `__version__ = "0.0.1"` and an informational `--version` action that exits before validation, maintenance, or MQTT publication.
- Use `ArgumentDefaultsHelpFormatter` to show option defaults in CLI help.
- Expand help for step selectors, job/GC targets, all retention counts, MQTT host/port/topic/authentication/TLS/client identity, failure output length, and verbose logging.
- No maintenance function, subprocess command, execution ordering, prune guard, error-handling path, MQTT payload, retention default, or existing argument parsing constraint changed.

Documentation and supporting files:

- Replace the unrelated vzdump README content with current PBS maintenance usage, every CLI flag with defaults and examples, exact invoked commands, both prune modes, MQTT fields, exit codes, and actual limitations.
- Include the user-provided disclaimer verbatim and retain the original license section.
- Add `VERSION`, `commented_code_map.md`, `examples/cli-options.txt`, offline regression tests, and `VERIFICATION.md`.
- Include a release manifest comparing every original file path with the final package, content hashes, and explicit new-file inventory. Preserve both original filenames.
- Package the complete release without bytecode, caches, local environments, intermediate scripts, or temporary files. The untouched input archive is preserved outside the package.

Validation outcomes and limitations are recorded in `VERIFICATION.md` and the external archive verification report.
