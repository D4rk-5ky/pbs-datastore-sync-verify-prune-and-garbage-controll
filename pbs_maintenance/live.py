"""Optional Home Assistant live reporting, isolated from PBS execution and final events."""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone
import hashlib
import socket
import threading
import time
from uuid import uuid4

from . import __version__, mqtt
from .progress import JobProgress


def now_iso() -> str:
    """Timestamp heartbeat and lifecycle fields in UTC."""
    return datetime.now(timezone.utc).isoformat()


def report_call(reporter, method: str, *args, **kwargs):
    """Observer failures must never turn a failed PBS command into success or skip a job."""
    if reporter is not None:
        try:
            return getattr(reporter, method)(*args, **kwargs)
        except Exception as exc:
            reporter.logger.warning('Live preview observer failed (%s); maintenance outcome is unchanged.', type(exc).__name__)
    return None


class LiveReporter:
    """One state machine per run; pipe readers only update in-memory state under a lock."""
    def __init__(self, config: dict, logger, clock=time.monotonic):
        self.config, self.options, self.logger, self.clock = config, config['live'], logger, clock
        identity = f'{socket.gethostname()}|pbs-maintenance|{config.get("_config_path", "default")}'
        self.device_id = self.options['device_id'] or 'pbs_' + hashlib.sha256(identity.encode()).hexdigest()[:16]
        self.state_topic = f'job-live/{self.device_id}/state'
        self.result_topic = f'job-live/{self.device_id}/last_result'
        self.run_id, self.started_at, self.started = str(uuid4()), now_iso(), clock()
        self.jobs = {name: dict(enabled=enabled, status='pending' if enabled else 'disabled', progress=None)
                     for name, enabled in config['steps'].items()}
        self.total = sum(config['steps'].values())
        self.completed, self.current, self.tracker = 0, None, None
        self.status, self.exit_code, self.error, self.stderr = 'running', None, '', ''
        self.finished_at, self.ended = None, None
        self.lock, self.wake = threading.Lock(), threading.Event()
        self.thread = None
        self.last_delivery = 'not attempted'

    def start(self) -> None:
        """Start background publications only after validation, never in dry-run."""
        self.thread = threading.Thread(target=self._loop, name='pbs-live-preview', daemon=True)
        self.thread.start()

    def begin_step(self, step: str) -> None:
        """Select the actual planned command; disabled steps do not count toward the ordinal."""
        with self.lock:
            self.current, self.tracker = step, JobProgress(step, self.clock)
            self.jobs[step]['status'] = 'running'
        self.wake.set()

    def on_line(self, line: str, *, to_stderr: bool = False) -> None:
        """Read-only pipe observation; bounded stderr is metadata, not a severity decision."""
        with self.lock:
            if self.tracker:
                self.tracker.feed(line, to_stderr=to_stderr)
            if to_stderr:
                self.stderr = (self.stderr + line + '\n')[-self.config['mqtt']['max_output_chars']:]

    def end_step(self, step: str, returncode: int) -> None:
        """Record subprocess outcome; line text cannot decide success/failure."""
        with self.lock:
            self.jobs[step].update(status='success' if returncode == 0 else 'failure',
                                   progress=self.tracker.snapshot(sample=True, minimum_interval=self.options['refresh_seconds']) if self.tracker else None,
                                   returncode=returncode)
            self.tracker = None
            if returncode == 0:
                self.completed += 1

    def finish(self, code: int, error: str = '') -> None:
        """Publish terminal state/result with bounded shutdown, preserving actual exit semantics."""
        with self.lock:
            self.status = 'success' if code == 0 else 'interrupted' if code == 130 else 'failure'
            self.exit_code, self.error, self.finished_at, self.ended = code, error, now_iso(), self.clock()
            for job in self.jobs.values():
                if job['status'] == 'pending':
                    job['status'] = 'skipped'
                elif job['status'] == 'running':
                    job.update(status='interrupted' if code == 130 else 'unknown',
                               progress=self.tracker.snapshot(sample=True, minimum_interval=self.options['refresh_seconds']) if self.tracker else None)
            self.tracker = None
        self.wake.set()
        if self.thread:
            # An in-flight heartbeat plus one terminal batch; each worker has its own deadline.
            self.thread.join(timeout=2 * self.options['publish_timeout_sec'] + 1)

    def snapshot(self, *, sample: bool = False) -> dict:
        """Take immutable state with workflow totals separate from job-specific counters."""
        with self.lock:
            jobs = deepcopy(self.jobs)
            if self.tracker:
                jobs[self.current]['progress'] = self.tracker.snapshot(sample=sample, minimum_interval=self.options['refresh_seconds'])
            progress = jobs[self.current]['progress'] if self.current else None
            progress = progress or {}
            return dict(
                schema_version=2, version=__version__, job='pbs-maintenance', name=self.options['name'],
                title=self.options['name'], manufacturer=self.options['manufacturer'], device_id=self.device_id,
                run_id=self.run_id, host=socket.gethostname(), dry_run=False, status=self.status,
                success=None if self.exit_code is None else self.exit_code == 0, exit_code=self.exit_code,
                started_at=self.started_at, finished_at=self.finished_at, last_heartbeat=now_iso(),
                runtime_seconds=round(max(0, (self.ended if self.ended is not None else self.clock()) - self.started), 3),
                completed=self.completed, total=self.total, progress_percent=round(100 * self.completed / self.total, 2),
                current_step=self.current, current_step_index=(list(name for name, job in jobs.items() if job['enabled']).index(self.current) + 1) if self.current else None,
                phase=progress.get('phase', 'starting'), current_item=progress.get('current_item', ''),
                transferred_bytes=progress.get('processed_bytes'), bytes_per_second=progress.get('bytes_per_second'),
                current_progress=progress, jobs=jobs, error=self.error, stderr=self.stderr,
                warning=any((job['progress'] or {}).get('warning', False) for job in jobs.values()),
            )

    def _discovery(self) -> list:
        """Discover template-compatible status/result and simple numeric/text sensors."""
        messages = []
        for field, label, unit in [('status', 'Status', None), ('last_result', 'Last result', None),
                                   ('completed', 'Completed jobs', None), ('total', 'Enabled jobs', None),
                                   ('progress_percent', 'Completed jobs progress', '%'),
                                   ('phase', 'Phase', None), ('runtime_seconds', 'Runtime', 's')]:
            result = field == 'last_result'
            identity = f'job_live_{self.device_id}_{field}'
            topic = self.result_topic if result else self.state_topic
            data = dict(name=label, unique_id=identity, default_entity_id='sensor.' + identity,
                        state_topic=topic, value_template='{{ value_json.' + ('status' if result else field) + ' }}',
                        device=dict(identifiers=['job_live_' + self.device_id], name=self.options['name'],
                                    manufacturer=self.options['manufacturer'], model='PBS maintenance live preview'))
            if not result:
                data['expire_after'] = max(3 * self.options['refresh_seconds'], 2 * self.options['publish_timeout_sec'] + 3 * self.options['refresh_seconds'])
            if unit:
                data['unit_of_measurement'] = unit
            if field in ('completed', 'total', 'progress_percent', 'runtime_seconds'):
                data['state_class'] = 'measurement'
            if field in ('status', 'last_result'):
                role = 'last_result' if result else 'status'
                data.update(json_attributes_topic=topic,
                            json_attributes_template='{{ dict(value_json, live_preview_role="' + role + '") | tojson }}')
            messages.append((f'homeassistant/sensor/{identity}/config', data, True))
        return messages

    def _loop(self) -> None:
        """Publish periodic snapshots; network timeouts run outside the parser/workflow locks."""
        discovery_due = 0.0
        while True:
            self.wake.clear()
            state = self.snapshot(sample=True)
            terminal = state['status'] != 'running'
            discover = self.options['discovery'] and self.clock() >= discovery_due
            messages = self._discovery() if discover else []
            messages.append((self.state_topic, state, False))
            if terminal:
                messages.append((self.result_topic, state, True))
            try:
                ok = mqtt.publish_live_batch(self.config['mqtt'], messages, self.options['publish_timeout_sec'])
            except Exception:
                ok = False
            if not ok and self.last_delivery != 'failed':
                self.logger.warning('Live MQTT preview delivery failed; maintenance and final notifications continue independently.')
            self.last_delivery = 'sent' if ok else 'failed'
            if ok and discover:
                discovery_due = self.clock() + 300
            if terminal:
                return
            self.wake.wait(self.options['refresh_seconds'])
