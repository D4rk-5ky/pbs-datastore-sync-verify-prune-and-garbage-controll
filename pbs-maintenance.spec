# Build with ./build-pyinstaller.sh; configs, logs and examples stay external.
from pathlib import Path

project = Path(SPECPATH)
analysis = Analysis(
    [str(project / 'pbs-datastore-sync-verify,prune-gc.py')],
    pathex=[str(project)],
    binaries=[],
    datas=[],
    hiddenimports=['paho.mqtt.client'],
    hookspath=[],
    hooksconfig={},
    runtime_hooks=[],
    excludes=[],
    noarchive=False,
)
python_archive = PYZ(analysis.pure)
executable = EXE(
    python_archive, analysis.scripts, analysis.binaries, analysis.datas,
    [('u', None, 'OPTION')],
    name='pbs-maintenance', debug=False, bootloader_ignore_signals=False,
    strip=False, upx=False, console=True,
)
