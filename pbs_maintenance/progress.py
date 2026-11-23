"""Read-only interpretation of PBS task output; never decides job success or targets."""
from __future__ import annotations

from copy import deepcopy
import re
import time

NUMBER = r"[0-9]+(?:\.[0-9]+)?"
UNIT = r"(?:[KMGTPE]i?B|[kmgtpe]B|B|bytes)"


def byte_value(number: str, unit: str) -> int:
    """Convert PBS decimal/binary human sizes to bytes; printed values are rounded."""
    unit = unit.lower()
    if unit in ("b", "bytes"):
        return round(float(number))
    power = "kmgtpe".index(unit[0]) + 1
    return round(float(number) * (1024 if "i" in unit else 1000) ** power)


def clean_line(line: str) -> str:
    """Remove terminal colors, PBS timestamps and a concurrent-group prefix for matching."""
    text = re.sub(r"\x1b\[[0-9;]*m", "", line).strip()
    text = re.sub(r"^\d{4}-\d{2}-\d{2}[T ][0-9:.+Z-]+\s*:?\s*", "", text)
    return re.sub(r"^\[[^\]]+\]\s*", "", text)


class JobProgress:
    """Track one CLI job; unknown totals/rates remain null, never inferred from line counts."""
    def __init__(self, step: str, clock=time.monotonic):
        self.step, self.clock = step, clock
        self.started = self.sample_at = clock()
        self.sample_bytes = 0
        self.data = dict(
            phase=step, phase_index=None, phase_total=None, current_item="",
            progress_percent=None, progress_scope="unknown", items_done=None, items_total=None,
            item_unit="", groups_done=None, groups_total=None, snapshots_done=None, snapshots_total=None,
            processed_bytes=None, decoded_bytes=None, bytes_per_second=None,
            pbs_bytes_per_second=None, rate_basis="unavailable", byte_basis="unavailable",
            sample_seconds=None, measurement_age_seconds=None, runtime_seconds=0.0,
            decisions=0, keep_decisions=0, remove_decisions=0, protected=0, chunks=None, removed_bytes=None,
            warning=False, last_message="",
        )
        self.last_measurement = None

    def feed(self, line: str, *, to_stderr: bool = False) -> None:
        """Consume a single observed line; stderr is not automatically an error."""
        text = clean_line(line)
        d = self.data
        d['last_message'] = text[-1000:]
        if re.search(r'\bWARN(?:ING)?(?:S)?\b', text):
            d['warning'] = True
        if self.step in ('sync', 'verify'):
            self._store_progress(text)
        if self.step == 'sync':
            item = re.match(r'(?:sync|upload) (?:snapshot|archive) (.+?)(?: done)?$', text)
            if item:
                d['current_item'] = item[1][:512]
            # Per-archive transfer summaries, not the final aggregate summary.
            transfer = re.match(r'(?:downloaded|uploaded) (' + NUMBER + r')\s*(' + UNIT +
                                r')\s+\((' + NUMBER + r')\s*(' + UNIT + r')/s\)', text)
            if transfer:
                self._bytes(byte_value(transfer[1], transfer[2]), 'reported archive transfer bytes')
                d['pbs_bytes_per_second'] = byte_value(transfer[3], transfer[4])
        elif self.step == 'verify':
            item = re.match(r'verify (?:group )?(.+?)(?: \(\d+ snapshots\))?$', text)
            if item and not text.startswith('verify datastore '):
                d['current_item'] = item[1][:512]
            measure = re.match(r'verified (' + NUMBER + r')/(' + NUMBER + r') MiB in (' + NUMBER +
                               r') seconds, speed (' + NUMBER + r')/(' + NUMBER + r') MiB/s', text)
            if measure:
                self._bytes(byte_value(measure[1], 'MiB'), 'reported archive verification read bytes')
                d['decoded_bytes'] = (d['decoded_bytes'] or 0) + byte_value(measure[2], 'MiB')
                d['pbs_bytes_per_second'] = byte_value(measure[4], 'MiB')
        elif self.step == 'prune':
            group = re.match(r'Pruning group (.+)', text)
            if group:
                d.update(phase='pruning snapshots', current_item=group[1][:512])
            decision = re.match(r'(keep(?:-[\w-]+)?|remove|protected)\s+((?:vm|ct|host)/\S+)', text)
            if decision:
                d['current_item'] = decision[2][:512]
                d['decisions'] += 1
                key = 'remove_decisions' if decision[1] == 'remove' else 'protected' if 'protected' in decision[1] else 'keep_decisions'
                d[key] += 1
                d.update(items_done=d['decisions'], item_unit='snapshot decisions', progress_scope='observed decisions; total unknown')
        elif self.step == 'gc':
            phase = re.match(r'Start GC phase\s*([12])', text)
            if phase:
                index = int(phase[1])
                d.update(phase='mark used chunks' if index == 1 else 'sweep unused chunks',
                         phase_index=index, phase_total=2, progress_percent=None, items_done=None,
                         items_total=None, item_unit='', progress_scope='current GC phase')
            marked = re.match(r'marked (' + NUMBER + r')% \((\d+) of (\d+) index files\)', text)
            if marked:
                d.update(phase='mark used chunks', phase_index=1, phase_total=2,
                         progress_percent=min(100.0, float(marked[1])), items_done=int(marked[2]),
                         items_total=int(marked[3]), item_unit='index files', progress_scope='GC mark phase')
            swept = re.match(r'processed (' + NUMBER + r')% \((\d+) chunks\)', text)
            legacy = re.match(r'percentage done: (' + NUMBER + r'), chunk count: (\d+)', text)
            if swept or legacy:
                match = swept or legacy
                d.update(phase='sweep unused chunks', phase_index=2, phase_total=2,
                         progress_percent=min(100.0, float(match[1])), chunks=int(match[2]),
                         items_done=int(match[2]), items_total=None, item_unit='chunks',
                         progress_scope='GC sweep prefix scan; not byte/chunk fraction')
            removed = re.match(r'Removed (?:garbage|bytes): (' + NUMBER + r')(?:\s*(' + UNIT + r'))?', text)
            if removed:
                d['removed_bytes'] = byte_value(removed[1], removed[2] or 'B')

    def _store_progress(self, text: str) -> None:
        """PBS StoreProgress percent/counters refer to its current enumeration scope."""
        d = self.data
        groups = re.match(r'found (\d+) groups', text)
        if groups:
            d.update(groups_total=int(groups[1]), groups_done=0, snapshots_done=None, snapshots_total=None,
                     progress_percent=None, items_done=None, items_total=None, progress_scope='PBS current enumeration')
        progress = re.match(r'percentage done: (' + NUMBER + r')% \((\d+)/(\d+) (groups|snapshots)(.*)\)', text)
        if progress:
            done, total, unit = int(progress[2]), int(progress[3]), progress[4]
            d.update(progress_percent=min(100.0, float(progress[1])), items_done=done, items_total=total,
                     item_unit=unit, progress_scope='PBS current group/namespace enumeration')
            d[unit + '_done'], d[unit + '_total'] = done, total
            extra = re.search(r', (\d+)/(\d+) snapshots in group #(\d+)', progress[5])
            if extra:
                d.update(snapshots_done=int(extra[1]), snapshots_total=int(extra[2]))
            elif unit == 'snapshots':
                d.update(groups_total=1, groups_done=1 if done == total else 0)
            elif unit == 'groups':
                d.update(snapshots_done=None, snapshots_total=None)

    def _bytes(self, count: int, basis: str) -> None:
        """Accumulate disjoint archive summaries, not final totals or progress percentages."""
        d = self.data
        d['processed_bytes'] = (d['processed_bytes'] or 0) + count
        d['byte_basis'] = basis
        self.last_measurement = self.clock()

    def snapshot(self, *, sample: bool = False, minimum_interval: float = 0.0) -> dict:
        """Optionally calculate observed-byte delta over elapsed preview sampling time."""
        now = self.clock()
        d = self.data
        d['runtime_seconds'] = round(max(0, now - self.started), 3)
        d['measurement_age_seconds'] = round(max(0, now - self.last_measurement), 3) if self.last_measurement is not None else None
        elapsed = now - self.sample_at
        if sample and elapsed >= minimum_interval:
            if d['processed_bytes'] is not None and elapsed > 0:
                delta = max(0, d['processed_bytes'] - self.sample_bytes)
                d.update(bytes_per_second=round(delta / elapsed, 3), sample_seconds=round(elapsed, 3),
                         rate_basis='reported byte delta / preview interval; archive summaries can arrive in bursts')
                self.sample_bytes = d['processed_bytes']
            self.sample_at = now
        return deepcopy(d)
