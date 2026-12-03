"""Optional standalone smoke tests; fake PBS/sendmail scripts never touch services."""
from copy import deepcopy
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import tempfile
import threading
import unittest

from pbs_maintenance import settings, __version__

ROOT = Path(__file__).resolve().parents[1]
BINARY = Path(os.environ.get('PBS_TEST_EXECUTABLE', ROOT / 'dist' / 'pbs-maintenance'))


@unittest.skipUnless(BINARY.is_file(), 'Build the standalone executable first')
class ExecutableTests(unittest.TestCase):
    def setUp(self):
        """Install just the binary into a fresh path with spaces, away from Python source."""
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.install = self.root / 'install with spaces'
        self.install.mkdir()
        self.binary = self.install / 'pbs-maintenance'
        shutil.copy2(BINARY, self.binary)
        self.caller = self.root / 'caller'
        self.caller.mkdir()
        self.env = {**os.environ, 'PATH': '/nonexistent', 'PYTHONPATH': ''}

    def run_binary(self, *args, input=None, executable=None):
        """Run the installed binary with no discoverable system Python or real PBS."""
        return subprocess.run([str(executable or self.binary), *args], input=input,
                              text=True, capture_output=True, timeout=20,
                              cwd=self.caller, env=self.env)

    def write_config(self, **overrides):
        """Write complete fictional targets with notifications disabled by default."""
        cfg = deepcopy(settings.DEFAULT_CONFIG)
        cfg['jobs'].update(sync_job='sync-example', verify_job='verify-example', gc_datastore='store-example')
        cfg['prune']['job'] = 'prune-example'
        cfg['mqtt']['enabled'] = False
        for section, values in overrides.items():
            cfg[section].update(values)
        path = self.install / 'config.toml'
        path.write_text('\n'.join('[' + section + ']\n' + '\n'.join(k + ' = ' + json.dumps(v)
                        for k, v in values.items()) for section, values in cfg.items()) + '\n')
        return path

    def test_info_and_worker_do_not_read_config_or_create_logs(self):
        (self.install / 'config.toml').write_text('deliberately invalid TOML')
        for args in [('--help',), ('--version',), ('--mqtt-worker', '--help'), ('--mqtt-worker', '--version')]:
            with self.subTest(args=args):
                result = self.run_binary(*args)
                self.assertEqual(result.returncode, 0, result.stderr)
                if '--version' in args:
                    self.assertIn(__version__, result.stdout)
        result = self.run_binary('--mqtt-worker', '--publish-batch', input='{"config": {}, "messages": []}')
        self.assertEqual(result.returncode, 0, result.stderr)
        result = self.run_binary('--mqtt-worker', '--publish-batch', input='not json')
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stderr, '')
        self.assertFalse((self.install / 'logs').exists())
        self.assertFalse((self.caller / 'logs').exists())

    def test_dry_run_keeps_config_and_logs_beside_resolved_binary(self):
        self.write_config()
        link = self.caller / 'alias'
        link.symlink_to(self.binary)
        result = self.run_binary(executable=link)
        self.assertEqual(result.returncode, 0, result.stderr)
        logs = list((self.install / 'logs').glob('*.log'))
        self.assertEqual(len(logs), 1)
        self.assertIn('DRY RUN [sync]', logs[0].read_text())
        self.assertFalse((self.caller / 'logs').exists())
        self.assertFalse(list((self.install / 'logs').glob('*.err')))

    def test_config_override_and_invalid_config_never_run_maintenance(self):
        path = self.write_config()
        alternate = self.caller / 'alternate.toml'
        path.rename(alternate)
        result = self.run_binary('-c', 'alternate.toml')
        self.assertEqual(result.returncode, 0, result.stderr)
        alternate.write_text('invalid config')
        self.assertEqual(self.run_binary('-c', 'alternate.toml').returncode, 2)

    def test_fake_system_commands_keep_order_stop_on_failure_and_clean_environment(self):
        fakebin = self.root / 'fakebin'
        fakebin.mkdir()
        marker = self.root / 'commands'
        self.env.update(PATH=str(fakebin), PBS_TEST_MARKER=str(marker), LD_LIBRARY_PATH='/example/original')
        fake = fakebin / 'proxmox-backup-manager'
        fake.write_text('#!/bin/sh\n'
                        'printf "%s\\n" "$*|$LD_LIBRARY_PATH" >> "$PBS_TEST_MARKER"\n'
                        '[ "$1" = "$PBS_TEST_FAIL" ] && exit 7\nexit 0\n')
        fake.chmod(0o755)
        sendmail = fakebin / 'sendmail'
        sendmail.write_text('#!/bin/sh\n'
                           'printf "mail|%s\\n" "$LD_LIBRARY_PATH" >> "$PBS_TEST_MARKER"\n'
                           'while IFS= read -r line; do :; done\nexit 0\n')
        sendmail.chmod(0o755)
        self.write_config(dry_run={'enabled': False},
                          email={'enabled': True, 'on_success': True, 'from_address': 'pbs@example.com',
                                 'to_addresses': ['admin@example.com']}, sendmail={'path': str(sendmail)})
        result = self.run_binary()
        self.assertEqual(result.returncode, 0, result.stderr)
        lines = marker.read_text().splitlines()
        self.assertEqual([s.split('|')[0] for s in lines], [
            'sync-job run sync-example', 'verify-job run verify-example',
            'prune-job run prune-example', 'garbage-collection start store-example', 'mail'])
        self.assertTrue(all(s.endswith('|/example/original') for s in lines), lines)
        marker.unlink()
        self.env['PBS_TEST_FAIL'] = 'verify-job'
        result = self.run_binary()
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual([s.split('|')[0] for s in marker.read_text().splitlines()], [
            'sync-job run sync-example', 'verify-job run verify-example', 'mail'])

    @unittest.skipUnless(os.environ.get('PBS_TEST_LOCAL_MQTT') == '1', 'Opt in to loopback-only MQTT fixture')
    def test_live_worker_publishes_to_loopback_fixture_without_system_python(self):
        """Exercise the frozen parent/worker and real Paho against a tiny local QoS1 sink."""
        listener = socket.socket()
        listener.bind(('127.0.0.1', 0))
        listener.listen()
        listener.settimeout(0.2)
        stop = threading.Event()
        received, errors, clients = [], [], []

        def exact(conn, count):
            data = b''
            while len(data) < count:
                chunk = conn.recv(count - len(data))
                if not chunk:
                    raise EOFError()
                data += chunk
            return data

        def serve(conn):
            with conn:
                conn.settimeout(10)
                try:
                    while not stop.is_set():
                        header = exact(conn, 1)[0]
                        length, multiplier = 0, 1
                        for _ in range(4):
                            digit = exact(conn, 1)[0]
                            length += (digit & 127) * multiplier
                            if not digit & 128:
                                break
                            multiplier *= 128
                        body = exact(conn, length)
                        kind = header >> 4
                        if kind == 1:
                            conn.sendall(b'\x20\x02\x00\x00')
                        elif kind == 3:
                            topic_length = int.from_bytes(body[:2], 'big')
                            topic = body[2:2 + topic_length].decode()
                            position = 2 + topic_length
                            qos = (header >> 1) & 3
                            packet_id = body[position:position + 2] if qos else b''
                            position += 2 if qos else 0
                            received.append((topic, json.loads(body[position:]), bool(header & 1)))
                            if qos == 1:
                                conn.sendall(b'\x40\x02' + packet_id)
                        elif kind == 12:
                            conn.sendall(b'\xd0\x00')
                        elif kind == 14:
                            return
                except EOFError:
                    pass
                except Exception as exc:
                    errors.append(type(exc).__name__)

        def accept():
            while not stop.is_set():
                try:
                    conn, _ = listener.accept()
                except socket.timeout:
                    continue
                thread = threading.Thread(target=serve, args=(conn,), daemon=True)
                clients.append(thread)
                thread.start()

        server = threading.Thread(target=accept, daemon=True)
        server.start()
        try:
            fakebin = self.root / 'fakebin'
            fakebin.mkdir()
            fake = fakebin / 'proxmox-backup-manager'
            fake.write_text('#!/bin/sh\nprintf "downloaded 1 MiB (1 MiB/s)\\n"\n/bin/sleep 1\nexit 0\n')
            fake.chmod(0o755)
            self.env['PATH'] = str(fakebin)
            self.write_config(dry_run={'enabled': False},
                              mqtt={'host': '127.0.0.1', 'port': listener.getsockname()[1]},
                              live={'enabled': True, 'device_id': 'pbs_example', 'discovery': False, 'refresh_seconds': 1})
            result = self.run_binary()
            self.assertEqual(result.returncode, 0, result.stderr)
        finally:
            stop.set()
            server.join(timeout=2)
            listener.close()
            for thread in clients:
                thread.join(timeout=2)
        self.assertEqual(errors, [])
        self.assertTrue(any(topic.endswith('/state') for topic, _, _ in received), received)
        terminal = [(payload, retain) for topic, payload, retain in received if topic.endswith('/last_result')]
        self.assertTrue(terminal, received)
        self.assertTrue(terminal[-1][0]['success'])
        self.assertTrue(terminal[-1][1])
