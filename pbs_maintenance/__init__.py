"""Shared release metadata and project location for PBS maintenance."""
from pathlib import Path
import os
import sys

__version__ = "0.0.10"
# Keep config/logs beside the original launcher, not inside this package.
SCRIPT_DIR = (Path(sys.executable).resolve().parent if getattr(sys, 'frozen', False)
              else Path(__file__).resolve().parent.parent)


def external_command_env(env=None):
    """Restore Linux's pre-bundle library path for PBS/sendmail child processes."""
    result = dict(os.environ if env is None else env)
    if getattr(sys, 'frozen', False) and sys.platform.startswith('linux'):
        original = result.pop('LD_LIBRARY_PATH_ORIG', None)
        if original is None:
            result.pop('LD_LIBRARY_PATH', None)
        else:
            result['LD_LIBRARY_PATH'] = original
    return result
