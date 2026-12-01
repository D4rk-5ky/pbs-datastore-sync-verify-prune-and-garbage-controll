# Verification — 0.0.10

Built on 2026-12-01 from Next commit `29a69e4b19dd7bd00b3df6b815631210f1fd5581` plus the local build-support changes. History is unchanged and no GitHub publication was performed. Previous 0.0.9 verification/manifests are preserved in provenance/.

## Build

- Project-local `.venv`: Python 3.14.4, PyInstaller 6.22.3, Paho MQTT 2.1.0. Top-level pins are in dependencies.txt; the delivered BUILD_INFO.json records resolved versions.
- `./build-pyinstaller.sh --offline` successfully produces one console executable, `dist/pbs-maintenance`, and its README. Default mode creates/reuses the same venv and installs dependencies.txt.
- Version is 0.0.10. The executable contains Python/application modules/Paho but no site config, sample telemetry, logs, Git history or private audit backup. Application code filenames in the embedded archive are relative paths, not the developer home directory.
- Build host: Linux x86_64, Ubuntu glibc 2.43. This binary is verified on that host only. Docker socket access was denied by host permissions, so no Debian/PBS-targeted build was performed. Build on the oldest supported Debian/PBS target before distributing a compatible binary for that target.

## Functional verification

- All 54 inherited offline tests passed after the frozen-runtime adaptations.
- Four added unit tests verify persistent frozen paths, library-path restoration without mutation, self-spawned worker arguments/environment, and sendmail child environment.
- Five compiled-executable tests run the binary from a fresh directory with spaces and without Python on PATH. They check help/version, config override and validation, symlinks/default config/logs, source-independent worker parsing, fake PBS/sendmail execution, command order and stop-on-failure.
- The compiled live-report test uses a loopback-only MQTT protocol fixture with real Paho and the real frozen worker. It receives live state and retained successful terminal status while fake PBS commands run. No production broker or backup system is contacted.
- Ordinary discovery skips the loopback test unless `PBS_TEST_LOCAL_MQTT=1` is set. Run that opt-in only where local sockets are permitted. `PBS_TEST_EXECUTABLE=/absolute/path/pbs-maintenance` selects an extracted binary for verification.
- PyInstaller warnings describe optional/platform modules (Windows/macOS modules, optional proxy/SRV/type-support packages, and analysis aliases). Required TOML parsing, MQTT publishing and maintenance/mail subprocess paths passed actual standalone checks.

## Limits

No real PBS backup/sync/verification/pruning/garbage collection or real mail delivery was run. MQTT authentication/TLS, Home Assistant integration, older glibc/Python/CPU targets, production scheduling and long-running failures are not certified by these tests. The standalone app still requires the PBS manager and optional sendmail on the host. This build does not rewrite the privacy findings retained in the original repository history or sanitize the existing historical sample file.

The downloadable executable ZIP contains the binary, installation README with disclaimers, complete blank-target config example, VERSION, BUILD_INFO.json, and SHA256SUMS. It deliberately contains no source history, local venv, build cache, runtime files, personal sample telemetry or private audit data. It is an executable distribution; the full editable Next source and venv remain in the local repository.
