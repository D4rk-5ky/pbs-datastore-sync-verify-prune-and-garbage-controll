#!/usr/bin/env bash
set -euo pipefail

# Reuse the repository venv. Keep temporary build state out of the delivery folder.
PROJECT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
cd "$PROJECT_DIR"
PYTHON_BIN="${PYTHON_BIN:-python3}"
BUILD_VENV="$PROJECT_DIR/.venv"
BUILD_ROOT="$PROJECT_DIR/.pyinstaller-build"
DIST_DIR="$PROJECT_DIR/dist"

case "${1:-}" in
    -h|--help)
        printf 'Usage: %s [--offline]\nCreate/reuse .venv, install dependencies.txt, and build dist/pbs-maintenance.\n--offline skips pip installation; dependencies must already be installed.\nPYTHON_BIN selects Python for initial venv creation. Build on the oldest supported Linux target.\n' "$0"
        exit 0 ;;
    --offline|'') ;;
    *) printf 'Unknown argument: %s\n' "$1" >&2; exit 2 ;;
esac
if (( $# > 1 )); then printf 'Too many arguments\n' >&2; exit 2; fi
if [[ "$(uname -s)" != Linux ]]; then
    printf 'This PBS executable build targets Linux.\n' >&2
    exit 1
fi
if [[ ! -x "$BUILD_VENV/bin/python" ]]; then
    "$PYTHON_BIN" -m venv "$BUILD_VENV"
fi
if [[ "${1:-}" != --offline ]]; then
    "$BUILD_VENV/bin/python" -m pip install -r dependencies.txt
fi
"$BUILD_VENV/bin/python" -m pip check
mkdir -p "$BUILD_ROOT" "$DIST_DIR"
export PYINSTALLER_CONFIG_DIR="$BUILD_ROOT/cache"
"$BUILD_VENV/bin/python" -m PyInstaller --clean --noconfirm \
    --distpath "$BUILD_ROOT/staging" --workpath "$BUILD_ROOT/work" pbs-maintenance.spec

# Only replace the generated executable/README after successful staging checks.
STAGED="$BUILD_ROOT/staging/pbs-maintenance"
EXPECTED_VERSION="$(cat VERSION)"
ACTUAL_VERSION="$("$STAGED" --version)"
[[ "$ACTUAL_VERSION" == "pbs-maintenance $EXPECTED_VERSION" ]] || {
    printf 'Unexpected executable version: %s\n' "$ACTUAL_VERSION" >&2; exit 1;
}
"$STAGED" --help >/dev/null
"$STAGED" --mqtt-worker --help >/dev/null
printf '{"config": {}, "messages": []}\n' | "$STAGED" --mqtt-worker --publish-batch
install -m 0755 "$STAGED" "$DIST_DIR/pbs-maintenance"
cat > "$DIST_DIR/README.md" <<'README'
# PBS maintenance standalone executable

`pbs-maintenance` bundles Python and its Python dependencies for Linux.
Build it using `./build-pyinstaller.sh` in the source repository.
Generated binaries are separate from source files.

Copy the executable into a writable installation directory on a compatible PBS
host. Copy the supplied `config-example.toml` to `config.toml` beside it, or use
`-c /path/to/config.toml`. Set config permissions to 600. Job targets start empty;
fill them in and retain dry-run mode while validating your setup.
Logs stay beside the executable, including when launched through a symlink.

Run `./pbs-maintenance --help` and `./pbs-maintenance --version` for information.
Real work still requires `proxmox-backup-manager` and, for mail, local sendmail.
Builds depend on CPU architecture and Linux/glibc compatibility. Build on the
oldest supported target; an executable built on newer Ubuntu is not a verified
Debian/PBS-compatible distribution. No live maintenance is run by the build.
README
"$BUILD_VENV/bin/python" - "$PROJECT_DIR/README.md" "$DIST_DIR/README.md" <<'PY'
from pathlib import Path
import sys

source = Path(sys.argv[1]).read_text()
disclaimer = source[source.index('## ⚠️ Disclaimer / Liability'):source.index('\n---\n')]
with Path(sys.argv[2]).open('a') as output:
    output.write('\n' + disclaimer.strip() + '\n')
PY
printf 'Built and checked: %s (%s)\n' "$DIST_DIR/pbs-maintenance" "$EXPECTED_VERSION"
