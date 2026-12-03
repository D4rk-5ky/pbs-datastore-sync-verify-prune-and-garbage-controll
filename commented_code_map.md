# Commented code map — 0.0.9

This map explains every manually defined application/test function and class, plus every external command the project can invoke. The application keeps the original launcher and shared functional modules inside `pbs_maintenance/`.

## Supporting files

`VERSION` is the plain-text release marker. `requirements.txt` declares Paho MQTT and conditional Tomli. `.gitignore` keeps local `config*` names, logs, bytecode, environments and common caches/build output out of Git, while `!config-example.toml` keeps the full commented template trackable. Release ZIP membership is checked separately from Git ignore rules, so the safe `config.toml` is included. No original file is removed.

## Layout and dependency choices

- `pbs-datastore-sync-verify,prune-gc.py` is the only user-facing Python entry point. It parses `-c`/`--config`, help and version, then delegates to package code.
- `pbs_maintenance/__init__.py` contains only `__version__` and `SCRIPT_DIR`, keeping config/log paths anchored beside the launcher.
- `settings.py` owns TOML defaults, strict loading, path resolution, validation and notification-channel selection. It checks Paho availability through `mqtt.py` and local sendmail availability through `mail.py` without running maintenance.
- `maintenance.py` owns the common sync → verify → prune → GC plan, one command executor, event construction and notification coordination.
- `mail.py` implements only local sendmail/Postfix delivery. It does not implement direct SMTP.
- `mqtt.py` implements MQTT publication. `logging_config.py` implements console/full/error logging.
- Importing modules has no runtime side effects: no config load, log creation, child process, PBS work or network connection.

## Application definitions

### `pbs-datastore-sync-verify,prune-gc.py`

| Definition | What it does and why |
| --- | --- |
| `main` | Create the parser, expose `-c` and `--config` as equivalent names for the same `Path` option, expose side-effect-free help/version, create script-local logging, load/validate TOML, enable console debug when configured, require `proxmox-backup-manager` only for real runs, call `maintenance.run_workflow`, and always close handlers. Startup/preflight failures return 2. |

### `pbs_maintenance/__init__.py`

No functions/classes. `__version__` is the package release marker. `SCRIPT_DIR` resolves to the project root so default config and logs remain beside the launcher.

### `pbs_maintenance/logging_config.py`

| Definition | What it does and why |
| --- | --- |
| `ConsoleFilter` | Filter type used to avoid duplicate terminal copies of command-output lines that the pipe readers already print live. |
| `ConsoleFilter.filter` | Reject records marked `command_output` from the console handler while still allowing file handlers to receive them. |
| `PrivateFileHandler` | File-handler subclass used for private per-run logs. |
| `PrivateFileHandler._open` | Open/create log files with mode `0600`; lazy error-file opening means a successful run does not leave an empty `.err`. |
| `is_error_line` | Classify only explicit error prefixes such as `Error:`, `TASK ERROR`, `FATAL`, `CRITICAL`, `FAILED`, `[ERROR]`, `[FATAL]`, `[CRITICAL]`, optionally after an ISO-style timestamp. Ordinary stderr/progress is not automatically treated as an error. |
| `close_logger` | Flush, close and remove handlers so repeated tests/runs do not leak descriptors or duplicate handlers. |
| `build_logger` | Create `logs/` with private permissions, create unique full/error paths, attach console/full/error handlers, and expose `log_file`/`err_file` on the logger for event payloads. |

### `pbs_maintenance/mail.py`

| Definition | What it does and why |
| --- | --- |
| `find_sendmail` | Honor an explicit configured executable first. With no override, check `/usr/sbin/sendmail`, `/usr/bin/sendmail`, then `sendmail` in `PATH`. Return only an executable file/path or `None`. This matches the local sendmail/Postfix pattern used by the related Proxmox backup project. |
| `email_send` | Build an `EmailMessage` containing the JSON outcome payload, add `SUCCESS`, `FAILED` or `DRY RUN` to the configured subject prefix, locate sendmail, and run `[sendmail_bin, "-t"]` with the full RFC message bytes on stdin, `check=True`, and captured output. No shell and no direct SMTP are used. A nonzero sendmail exit is raised as a notification failure; successful handoff is logged. |

### `pbs_maintenance/maintenance.py`

| Definition | What it does and why |
| --- | --- |
| `CmdResult` | Dataclass holding argv, return code, stdout and stderr for every PBS step. |
| `tail_text` | Strip surrounding whitespace and retain at most the final configured number of characters for failure notification fields. |
| `_reader_thread` | Drain one child stdout/stderr pipe, capture each line, print it live to the matching terminal stream, classify explicit errors for logging, and close the stream. Optionally pass the same line to the live observer, catching its errors so capture/execution continues. |
| `run_cmd_stream` | Launch an argument array without a shell, drain stdout/stderr concurrently to avoid pipe deadlocks, wait for completion, join reader threads, log success/failure and return `CmdResult`. Optional `on_line` is shared with both readers; it never replaces stdout/stderr logging. |
| `utc_now_iso` | Produce timezone-aware UTC ISO timestamps for outcome events. |
| `_manual_prune_keep_dict` | Convert the five manual retention arguments into the event payload structure. |
| `base_payload` | Build common host/time/step/job/prune/GC metadata. Disabled targets are represented as `None`; `steps` describes selected steps rather than completed steps. |
| `_build_manual_prune_argv` | Build `proxmox-backup-manager prune run DATASTORE` and append only explicitly supplied retention switches. Zero remains an explicit supplied value. |
| `build_commands` | Build one ordered plan for sync → verify → prune → GC. Dry-run and real execution use the same plan so preview cannot drift from actual command construction. |
| `run_workflow` | Own the opt-in live reporter lifecycle around `_run_workflow`, record step outcomes/interruption, and return/rethrow the original workflow result. Reporting errors cannot alter PBS control flow. |
| `send_notifications` | Resolve event-specific channels, then independently attempt MQTT and email. Dry-run uses its explicit opt-ins; real failures use the channel master `enabled` switches; real success additionally requires each channel's `on_success = true`. MQTT dry-run is never retained. Email delegates to `mail.email_send(email, sendmail, payload, logger)`. A failure in one channel does not suppress the other; the combined result controls the process exit code. |
| `_run_workflow` | Build the plan/payload, perform dry-run logging without PBS execution, or run enabled PBS commands in fixed order. Stop after the first command/launch failure, report that failure, otherwise report success. Notification failure returns 1 without rerunning maintenance. |

### `pbs_maintenance/mqtt.py`

| Definition | What it does and why |
| --- | --- |
| `mqtt_publish` | Publish JSON with Paho MQTT 3.1.1/QoS 1, optional auth/TLS/custom CA/insecure test mode, wait for publish acknowledgement, then stop/disconnect cleanly. Internal live batches use one connection for multiple messages; existing single-event calls still publish one item with the same behavior. |
| `mqtt_publish.on_publish` | Mark the publish as acknowledged and log the message ID; reset acknowledgment state before each item in an internal batch. |
| `mqtt_publish.on_disconnect` | Log disconnect information while tolerating callback-signature variation. |

### `pbs_maintenance/settings.py`

| Definition | What it does and why |
| --- | --- |
| `load_config` | Load TOML through `tomllib`/Tomli, reject unknown sections/keys and wrong types, merge documented defaults, resolve `mqtt.cafile` and `sendmail.path` relative to the TOML directory, and avoid echoing malformed TOML source that could contain credentials. |
| `config_to_args` | Adapt TOML values to the existing `argparse.Namespace` shape reused by prune/payload helpers, avoiding duplicate maintenance logic. |
| `_any_keep_set` | Enforce that manual prune has at least one explicitly supplied retention value; `0` counts as supplied. |
| `notification_channels` | Select transport activity by run/event. Dry-run uses independent `dry_run.send_mqtt`/`dry_run.send_email`; validation and real failures use `mqtt.enabled`/`email.enabled`; real success requires both the master `enabled` switch and the corresponding `on_success` switch. This keeps failures active when success notifications are disabled. |
| `validate_config` | Validate live ranges/identity/labels and active live MQTT dependency/connection settings even when final MQTT is disabled; keep dry-run free of live requirements. Fail closed on no selected steps, missing job/datastore targets, invalid/ambiguous prune settings, invalid MQTT ranges/topics/auth/CA/dependency, invalid email addresses/subject headers, or missing active sendmail executable. Silent dry-run does not require MQTT or sendmail. |

## External commands and guards

| Command | Purpose / guard |
| --- | --- |
| `proxmox-backup-manager sync-job run ID` | First enabled maintenance step; `ID = jobs.sync_job`. |
| `proxmox-backup-manager verify-job run ID` | Second enabled maintenance step; `ID = jobs.verify_job`. |
| `proxmox-backup-manager prune-job run ID` | Job-based prune branch when `prune.mode = "job"`. |
| `proxmox-backup-manager prune run DATASTORE` | Manual prune branch when `prune.mode = "manual"`. |
| `--keep-last N`, `--keep-daily N`, `--keep-weekly N`, `--keep-monthly N`, `--keep-yearly N` | PBS arguments appended only for manually supplied retention values; these are not Python CLI options. |
| `proxmox-backup-manager garbage-collection start DATASTORE` | Final enabled maintenance step; target is `jobs.gc_datastore`. |
| `SENDMAIL_PATH -t` | Email delivery only. Message bytes are supplied on stdin; no shell or SMTP connection is created by the script. Active email preflight requires a usable executable first. |

Both dry-run and real work use `build_commands`; only real work enters `run_cmd_stream`. Any nonzero PBS command stops later maintenance steps. The project still has no rollback, overlap lock, PBS subprocess timeout or separate PBS-task polling.

## Test definitions — `tests/test_maintenance.py`

| Definition | What it verifies / why |
| --- | --- |
| `write_toml` | Serialize the simple test config dictionaries without adding a runtime TOML-writer dependency. |
| `MaintenanceTests` | Container for isolated offline unit/integration tests. |
| `MaintenanceTests.setUp` | Create a private temp project/config/log area and valid baseline config for each test. |
| `MaintenanceTests.run_app` | Exercise real config loading/validation/logging/workflow while mocking only external PBS/MQTT/sendmail effects. |
| `MaintenanceTests.run_app.run` | Record PBS argv and inject deterministic exit/launch failures. |
| `MaintenanceTests.run_app.mqtt_send` | Record MQTT calls and optionally raise a broker-style failure. |
| `MaintenanceTests.run_app.email_send` | Record email payloads and optionally raise a sendmail-style notification failure. |
| `test_fixed_order_and_success` | Verify sync → verify → prune → GC order and success payload/log behavior. |
| `test_each_failure_stops_later_commands` | Verify each possible step failure stops all later steps and reports the failed step/rc/tail. |
| `test_validation_has_no_external_side_effects` | Verify malformed/unsafe config is rejected before PBS or notifications. |
| `test_manual_retention_forwarding_and_payload` | Verify explicit retention guard, manual argv construction and payload representation. |
| `test_single_enabled_step_and_disabled_payload_fields` | Verify a single selected step runs alone and inactive payload targets are null. |
| `test_notification_failures_do_not_suppress_other_channel` | Verify MQTT and email attempts are independent and notification failure returns 1. |
| `test_success_notifications_are_explicit_opt_ins` | Verify successful real runs are silent by default and each channel can be opted into independently. |
| `test_failure_notifications_ignore_success_opt_out` | Verify disabling success notifications does not disable failure reporting on enabled channels. |
| `test_failure_tail_limit` | Verify configured failure tail truncation. |
| `test_dry_run_is_silent_by_default_and_never_executes` | Verify safe default dry-run logs commands, launches no PBS process and sends nothing unless opted in. |
| `test_dry_run_channels_are_independent_explicit_opt_ins` | Verify all MQTT/email dry-run opt-in combinations and non-retained MQTT rehearsal events. |
| `test_dry_run_notification_errors_and_missing_settings` | Verify dry-run notification failures and invalid email recipients fail safely without PBS execution. |
| `test_real_notifications_can_both_be_disabled` | Verify real maintenance can complete with both notification channels disabled. |
| `test_launch_failure_is_logged_and_notified` | Verify PBS executable launch failure becomes rc 127, creates error log and reports failure. |
| `test_help_and_version_require_no_configuration` | Verify help/version are side-effect free and expose current version/config semantics. |
| `test_local_stream_capture_and_error_only_file` | Verify stdout/stderr capture, live streaming, explicit error classification and separate `.err`. |
| `test_stderr_progress_alone_does_not_create_err` | Verify routine stderr progress is not automatically an error. |
| `test_config_errors_are_logged_without_toml_source` | Verify TOML/preflight errors are logged without leaking malformed source contents. |
| `test_bundled_config_covers_defaults_and_is_safe` | Verify the tracked example exactly represents every default and retains safe dry-run defaults. |
| `test_config_relative_file_paths` | Verify relative `mqtt.cafile` and `sendmail.path` resolve from the config directory. |
| `test_script_local_paths_ignore_caller_working_directory` | Verify default config/log roots stay beside the resolved launcher. |
| `test_log_creation_failure_prevents_work` | Verify inability to create the log directory aborts before maintenance. |
| `test_missing_paho_prevents_real_work_but_not_silent_dry_run` | Verify active MQTT requires Paho while silent dry-run does not. |
| `test_missing_toml_parser_is_actionable` | Verify Python 3.9/3.10 missing Tomli gets an actionable startup error. |
| `test_sendmail_message_and_command` | Verify email headers/body and the exact `[sendmail, "-t"]` subprocess contract with bytes on stdin and no real delivery. |
| `test_sendmail_nonzero_exit_is_an_error` | Verify nonzero sendmail exit becomes an email notification failure. |
| `test_find_sendmail_override_standard_paths_and_path` | Verify explicit executable override and PATH fallback behavior without using system mail. |
| `test_active_email_requires_sendmail` | Verify an enabled email channel fails preflight before maintenance when sendmail cannot be found. |
| `test_active_email_header_validation` | Verify unsafe/invalid From/To/Subject header values are rejected. |
| `test_error_classifier_does_not_match_routine_mentions` | Verify only explicit severity prefixes are treated as error records. |
| `prepare_cli_fixture` | Copy the real launcher/package and create a harmless fake PBS executable for cross-module CLI tests. |
| `test_cli_dry_run_from_other_directory_and_symlink` | Verify real imports, symlink launch, script-root config/log paths and no PBS execution in dry-run. |
| `test_cli_simulated_commands_cross_module_boundaries` | Verify real CLI/package execution with fake PBS and explicitly exercise both `-c` and `--config` as equivalent alternate-config selectors. |
| `test_package_imports_have_no_runtime_side_effects` | Verify package imports cannot create child processes/network activity/logs. |

## User/setup commands and entry points

- `python3 -m venv .venv` — create an isolated Python environment.
- `.venv/bin/python -m pip install -r requirements.txt` — install Paho and conditional Tomli; sendmail/Postfix is a system service/binary, not a Python dependency.
- `test -e config.toml || cp config-example.toml config.toml` — create local config without overwriting an existing file.
- `chmod 600 config.toml` — restrict access to config containing site details/MQTT credentials.
- `.venv/bin/python 'pbs-datastore-sync-verify,prune-gc.py'` — use default config beside launcher.
- `-c PATH` / `--config PATH` — exact aliases selecting an alternate TOML; relative paths use the caller's current working directory.
- `-h` / `--help` — parser help with no config/log/PBS/notification side effects.
- `--version` — print version and exit with no runtime setup.
- `sudo apt install postfix` — example Debian/PBS system installation for a local sendmail-compatible interface; the script does not configure Postfix.
- `command -v sendmail` — inspect which sendmail-compatible executable the environment exposes.
- `python3 -B -m unittest discover -s tests -v` — run offline tests without interpreter bytecode writes.
- Launcher `if __name__ == "__main__"` — convert `main()` return value to process exit code.
- Test `if __name__ == '__main__'` — run unittest directly.

## Home Assistant example — `ha-automation-example.yaml`

This YAML is an optional automation template, not a Python module. Import it into your own Home Assistant configuration only after adapting broker topics, notification services, power switch and readiness sensor. It is not executed by the maintenance app.

| Block / action | What it does and why |
| --- | --- |
| MQTT trigger | Listen on the example Host A result topic; match it to `mqtt.topic` in your TOML. |
| Payload variables | Extract event, steps, host/version/dry-run, log paths, failure code, prune metadata and planned commands with fallbacks so missing optional fields can be displayed. |
| Summary templates | Build `step_key`, enabled-step list, step count/run type and prune summary for readable notifications and step routing. |
| Dry-run branch | Match dry-run event or flag first; use `notify.persistent_notification` and `notify.pushover` to display preview details without starting the next host. |
| Failure branch | Match a real failure, display failed step/return code/command/output tails/log paths using the two notify actions, and select an empty per-step hook for local customization. |
| Success branch | Match a real success, report via `logbook.log` and `notify.pushover`, and select a full/single/combined-step message. Requires `mqtt.enabled = true` and `mqtt.on_success = true` in the app to receive this event. |
| `switch.turn_on` | Power/wake the example next host if its readiness sensor is not on. This is a real action when the automation is installed. |
| `repeat`, `if`, `delay` | Check readiness up to 60 times, waiting ten seconds only while not ready; after readiness, wait another two minutes. |
| State condition | Stop that automation sequence unless the next host's readiness sensor is on. |
| `mqtt.publish` | Publish a non-retained start message to the example Host B command topic only after the success/readiness sequence. |
| Default `system_log.write` | Warn about an unrecognized event; the message includes the supplied payload. |
| `mode: single` | Home Assistant allows one instance of this automation at a time; it does not prevent separate maintenance processes from overlapping. |

## Release-document scope

`README.md` documents only current use. `config-example.toml` and `config.toml` expose all 46 current options. `VERSIONING.md` records release history. `VERIFICATION.md` records actual checks/limitations. `RELEASE_MANIFEST.json` records every supplied source file and release file with sizes/hashes and preservation status. `provenance/0.0.7-RELEASE_MANIFEST.json` preserves the supplied stale manifest unchanged as historical evidence; it is not the current inventory. `provenance/0.0.8-RELEASE_MANIFEST.json` preserves the immediate baseline inventory. `PBS_OUTPUT_REFERENCE.md` records researched upstream evidence. `live-preview-card.yaml` adapts the supplied card for PBS; `examples/live-preview-payload-example.json` illustrates its schema. Generated logs, caches, bytecode, environments, build output and temporary files are excluded from the release ZIP.

## Live reporting definitions

The modules below are observers. They do not select retention, construct different PBS commands or interpret text as an authoritative process exit.

### `pbs_maintenance/progress.py`

| Definition | What it does and why |
| --- | --- |
| `byte_value` | Convert PBS decimal/binary human sizes to bytes; printed values are rounded. |
| `clean_line` | Remove terminal colors, PBS timestamps and a concurrent-group prefix for matching. |
| `JobProgress` | Track one CLI job; unknown totals/rates remain null, never inferred from line counts. |
| `JobProgress.__init__` | Initialize bounded per-job measurement state and sample clocks. |
| `JobProgress.feed` | Consume a single observed line; stderr is not automatically an error. |
| `JobProgress._store_progress` | PBS StoreProgress percent/counters refer to its current enumeration scope. |
| `JobProgress._bytes` | Accumulate disjoint archive summaries, not final totals or progress percentages. |
| `JobProgress.snapshot` | Optionally calculate observed-byte delta over elapsed preview sampling time. |

### `pbs_maintenance/live.py`

| Definition | What it does and why |
| --- | --- |
| `now_iso` | Timestamp heartbeat and lifecycle fields in UTC. |
| `report_call` | Observer failures must never turn a failed PBS command into success or skip a job. |
| `LiveReporter` | One state machine per run; pipe readers only update in-memory state under a lock. |
| `LiveReporter.__init__` | Initialize run/device identity, enabled-job selection, locked state and the background publisher controls. |
| `LiveReporter.start` | Start background publications only after validation, never in dry-run. |
| `LiveReporter.begin_step` | Select the actual planned command; disabled steps do not count toward the ordinal. |
| `LiveReporter.on_line` | Read-only pipe observation; bounded stderr is metadata, not a severity decision. |
| `LiveReporter.end_step` | Record subprocess outcome; line text cannot decide success/failure. |
| `LiveReporter.finish` | Publish terminal state/result with bounded shutdown, preserving actual exit semantics. |
| `LiveReporter.snapshot` | Take immutable state with workflow totals separate from job-specific counters. |
| `LiveReporter._discovery` | Discover template-compatible status/result and simple numeric/text sensors. |
| `LiveReporter._loop` | Publish periodic snapshots; network timeouts run outside the parser/workflow locks. |

### `pbs_maintenance/mqtt.py` additions

| Definition | What it does and why |
| --- | --- |
| `publish_live_batch` | Serialize the batch and existing broker settings to worker stdin, suppress raw worker output, and enforce the hard parent deadline. Return delivery status without changing maintenance results. |
| `batch_worker_main` | Parse internal help/version/batch flags, read the stdin request, and reuse `mqtt_publish` with one connection for all discovery/state/result messages. Return 1 on failure without leaking broker errors or credentials. |

### `tests/test_live.py`

| Definition | What it verifies / why |
| --- | --- |
| `ProgressTests` | Source-derived output/measurement fixture tests with an adjustable monotonic clock. |
| `ProgressTests.setUp` | Reset the fake clock for deterministic interval checks. |
| `ProgressTests.clock` | Return the fake monotonic time used by parser sampling. |
| `ProgressTests.test_size_units` | Check decimal versus binary units and raw byte counts. |
| `ProgressTests.test_sync_summaries_and_actual_interval_rate` | Check timestamp/group-prefix handling, archive summaries, sparse intervals, measurement age and aggregate de-duplication. |
| `ProgressTests.test_short_samples_wait_for_configured_refresh` | Reject tiny boundary-triggered rate windows until the configured minimum interval passes. |
| `ProgressTests.test_store_progress_variants_and_scope` | Check group/snapshot/mixed counters and percentage resets without summing unrelated scopes. |
| `ProgressTests.test_verify_read_and_decoded_bytes_are_separate` | Check read/logical totals and separate PBS/preview speeds. |
| `ProgressTests.test_prune_decisions_have_no_invented_total_or_speed` | Count keep/remove/protected decisions while retaining unknown totals and rates. |
| `ProgressTests.test_gc_phases_counters_and_end_summary` | Check GC phase resets, mark denominators, sweep prefix percentages and final removed bytes. |
| `ProgressTests.test_unknown_lines_and_wrong_step_do_not_invent_progress` | Retain raw unknown text and warning state without attributing another job’s counters. |
| `LiveTests` | Isolated reporting, transport-contract and workflow regression tests. |
| `LiveTests.setUp` | Create valid live-only settings and private temporary logs; never contact real services. |
| `LiveTests.test_optional_live_validation_and_dry_run_isolation` | Check live-only MQTT preflight and that dry-run never creates a reporter or PBS child. |
| `LiveTests.test_invalid_live_settings_fail_preflight` | Reject invalid label/identity/refresh/deadline settings before work. |
| `LiveTests.test_enabled_job_count_and_terminal_skips` | Exclude disabled jobs from totals; distinguish failures from later skipped jobs. |
| `LiveTests.test_background_publishes_final_result_and_discovery` | Check retained discovery/results, non-retained state, stable run ID and worker thread shutdown. |
| `LiveTests.test_background_publishes_final_result_and_discovery.publish` | Record mock batches and signal when the initial running snapshot is delivered. |
| `LiveTests.test_live_failure_does_not_change_workflow_result_or_order` | Check failed delivery cannot change command order or failure-stop behavior. |
| `LiveTests.test_live_failure_does_not_change_workflow_result_or_order.run` | Feed representative output through the real observer and simulate a verify failure. |
| `LiveTests.test_live_failure_does_not_turn_success_into_failure` | Check live delivery failure cannot replace successful maintenance’s exit code. |
| `LiveTests.test_live_failure_does_not_turn_success_into_failure.run` | Return successful fake PBS results without running maintenance. |
| `LiveTests.test_final_failure_notification_stays_independent` | Check the original failure event/topic still sends when live delivery fails. |
| `LiveTests.test_final_failure_notification_stays_independent.run` | Return a deterministic failed command result for the existing final-notification path. |
| `LiveTests.test_interrupt_marks_incomplete_work_without_claiming_success` | Check interruption is rethrown, live state says interrupted, and later jobs are skipped. |
| `LiveTests.test_stream_observer_receives_real_child_output_and_is_isolated` | Run a harmless child to check both pipes and ensure observer exceptions cannot change its result. |
| `LiveTests.test_stream_observer_receives_real_child_output_and_is_isolated.observe` | Record observed stream/line pairs, then inject an observer exception. |
| `LiveTests.test_snapshot_is_independent_and_concurrent_readers_are_safe` | Check locked concurrent line updates and detached snapshots. |
| `LiveTests.test_snapshot_is_independent_and_concurrent_readers_are_safe.feed` | Emit repeated synthetic archive byte summaries from two threads. |
| `LiveTests.test_publish_worker_has_deadline_and_keeps_secrets_off_argv` | Check hard worker timeout and stdin-only credentials. |
| `LiveTests.test_batch_shares_one_connection_and_preserves_message_retention` | Check one reused MQTT connection, QoS 1, message-specific retention and verified TLS setup. |
| `LiveTests.test_worker_reuses_existing_publisher_and_preserves_tls_settings` | Check the internal worker forwards existing TLS/CA and state retention settings. |

## Live card and worker commands

`live-preview-card.yaml` retains the reference card’s manufacturer/device discovery, status/result role lookup, run-ID freshness checks, summary counts and escaped diagnostic display. Its PBS section renders the selected-job/status table, actual active ordinal, scoped groups/snapshots/GC phase, decision counts, observed bytes, interval rate and separate PBS archive rate. Empty fields stay unknown; a newer expired run is never represented as an older success. It is a dashboard card, not a job-start automation.

`python3 -B -m pbs_maintenance.mqtt --publish-batch` is an internal, isolated MQTT-only stdin worker; the app invokes it automatically. `--help` describes its internal flag and `--version` returns the app version without input or sending. `-B` prevents worker bytecode. Discovery publishes to `homeassistant/sensor/.../config`, current state to non-retained `job-live/ID/state`, and terminal state to retained `job-live/ID/last_result`. These topics are separate from existing final events; no additional PBS commands are introduced.


## Standalone executable support (0.0.10)

| File/function/command | Purpose |
| --- | --- |
| `pbs_maintenance.SCRIPT_DIR` | Resolve config/log placement from the executable in frozen mode, or the source launcher directory otherwise. |
| `external_command_env` | Copy the requested environment and restore Linux's pre-PyInstaller library search path for system PBS/sendmail children; never mutate the parent or change source execution. |
| Launcher `main` worker routing | Dispatch a leading `--mqtt-worker` to the existing MQTT parser before config loading or logging, without launching maintenance. |
| `publish_live_batch` | Launch the same frozen executable for MQTT batches, or the existing source module command; keep credentials on stdin and enforce the existing timeout. |
| `batch_worker_main(argv=None)` | Parse explicit worker arguments from the bundled launcher, retaining normal module argv behavior. |
| `dependencies.txt` | Pin runtime and top-level build packages for the build venv. Runtime-only source installations continue using `requirements.txt`. |
| `pbs-maintenance.spec` | Bundle the launcher, imported application modules, Python and Paho into one console executable; include no configuration or example data. |
| `build-pyinstaller.sh` | Create/reuse `.venv`, optionally install dependencies, build into staging, verify version/help/empty worker, then install the executable and README into `dist/`. `--offline` skips installation and `--help` describes the build. |

### Build regression tests

| Class/method | Purpose |
| --- | --- |
| `PackagingTests` | Unit checks for frozen runtime adaptations without external effects. |
| `PackagingTests.test_frozen_install_directory_is_not_bundle_directory` | Check persistent paths use the executable directory rather than the extraction directory. |
| `PackagingTests.test_system_children_restore_original_library_path_without_mutation` | Check system library restoration and source/environment preservation. |
| `PackagingTests.test_frozen_worker_uses_self_and_keeps_parent_bundle_environment` | Check self-spawn arguments and retained bundled-worker library environment. |
| `PackagingTests.test_sendmail_receives_sanitized_environment_in_frozen_mode` | Verify sendmail receives system library search paths. |
| `ExecutableTests` | Install and exercise the real built executable in temporary directories. |
| `ExecutableTests.setUp` | Install just the binary into a fresh path with spaces, away from Python source. |
| `ExecutableTests.run_binary` | Run the installed binary with no discoverable system Python or real PBS. |
| `ExecutableTests.write_config` | Write complete fictional targets with notifications disabled by default. |
| `ExecutableTests.test_info_and_worker_do_not_read_config_or_create_logs` | Check help, version, empty/invalid worker requests with an invalid config and no system Python. |
| `ExecutableTests.test_dry_run_keeps_config_and_logs_beside_resolved_binary` | Run a dry-run through a symlink with no real command tools; verify persistent path placement. |
| `ExecutableTests.test_config_override_and_invalid_config_never_run_maintenance` | Check relative config override and rejected malformed config without maintenance. |
| `ExecutableTests.test_fake_system_commands_keep_order_stop_on_failure_and_clean_environment` | Execute harmless fake PBS/mail programs and assert ordering, failure stop and restored library environment. |
| `ExecutableTests.test_live_worker_publishes_to_loopback_fixture_without_system_python` | Exercise the frozen parent/worker and real Paho against a tiny local QoS1 sink. |
| `ExecutableTests.test_live_worker_publishes_to_loopback_fixture_without_system_python.exact` | Read a complete bounded packet field for the loopback MQTT fixture. |
| `ExecutableTests.test_live_worker_publishes_to_loopback_fixture_without_system_python.serve` | Handle local CONNECT/PUBLISH/PING/DISCONNECT and acknowledge QoS1 publications. |
| `ExecutableTests.test_live_worker_publishes_to_loopback_fixture_without_system_python.accept` | Accept loopback-only worker clients and delegate them to fixture threads. |


`provenance/0.0.9-RELEASE_MANIFEST.json` and `provenance/0.0.9-VERIFICATION.md` preserve the prior release records. Current `RELEASE_MANIFEST.json` records actual source paths/hashes and differences from the unchanged Next baseline; the executable package has its own BUILD_INFO.json and SHA256SUMS. These are provenance data, not application entry points.
