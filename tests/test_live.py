"""Source-derived PBS output fixtures and offline live-report orchestration tests."""
from copy import deepcopy
import contextlib
import io
import json
import logging
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch, Mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from pbs_maintenance import live, maintenance, mqtt, progress, settings, logging_config


class ProgressTests(unittest.TestCase):
    def setUp(self):
        self.now = 0.0

    def clock(self):
        return self.now

    def test_size_units(self):
        for amount, unit, expected in [('1', 'MiB', 1048576), ('1.5', 'MB', 1500000),
                                       ('2', 'bytes', 2), ('1', 'GiB', 1073741824)]:
            self.assertEqual(progress.byte_value(amount, unit), expected)

    def test_sync_summaries_and_actual_interval_rate(self):
        job = progress.JobProgress('sync', self.clock)
        job.feed('sync archive drive-scsi0.img.fidx')
        self.assertIsNone(job.snapshot(sample=True)['bytes_per_second'])
        self.now = 5
        job.feed('2026-11-23T14:03:00+01:00: [vm/100] downloaded 10 MiB (2 MiB/s)')
        state = job.snapshot(sample=True)
        self.assertEqual(state['processed_bytes'], 10 * 1048576)
        self.assertEqual(state['bytes_per_second'], 2 * 1048576)
        self.assertEqual(state['pbs_bytes_per_second'], 2 * 1048576)
        self.assertEqual(state['sample_seconds'], 5)
        self.now = 15
        state = job.snapshot(sample=True)
        self.assertEqual(state['bytes_per_second'], 0)
        self.assertEqual(state['measurement_age_seconds'], 10)
        # Final aggregate must not add the same archive bytes again.
        job.feed('Summary: downloaded 10 MiB in 5 seconds (2 MiB/s)')
        self.assertEqual(job.snapshot()['processed_bytes'], 10 * 1048576)

    def test_short_samples_wait_for_configured_refresh(self):
        job = progress.JobProgress('sync', self.clock)
        job.feed('downloaded 10 MiB (2 MiB/s)')
        self.now = 0.01
        self.assertIsNone(job.snapshot(sample=True, minimum_interval=5)['bytes_per_second'])
        self.now = 5
        self.assertEqual(job.snapshot(sample=True, minimum_interval=5)['bytes_per_second'], 2 * 1048576)

    def test_store_progress_variants_and_scope(self):
        for step in ('sync', 'verify'):
            with self.subTest(step=step):
                job = progress.JobProgress(step)
                job.feed('found 4 groups to sync (out of 8 total)')
                job.feed('percentage done: 37.50% (1/4 groups, 1/2 snapshots in group #2)')
                state = job.snapshot()
                self.assertEqual((state['groups_done'], state['groups_total']), (1, 4))
                self.assertEqual((state['snapshots_done'], state['snapshots_total']), (1, 2))
                self.assertEqual(state['progress_percent'], 37.5)
                job.feed('percentage done: 50.00% (2/4 groups)')
                self.assertIsNone(job.snapshot()['snapshots_total'])
                job.feed('percentage done: 25.00% (1/4 snapshots)')
                self.assertEqual(job.snapshot()['item_unit'], 'snapshots')
                # A later namespace can restart its local percentage; never add percentages.
                job.feed('percentage done: 0.00% (0/6 groups)')
                self.assertEqual(job.snapshot()['progress_percent'], 0)
                self.assertEqual(job.snapshot()['items_total'], 6)

    def test_verify_read_and_decoded_bytes_are_separate(self):
        job = progress.JobProgress('verify', self.clock)
        job.feed('verify group store:vm/100 (2 snapshots)')
        self.now = 10
        job.feed('  verified 20.00/100.00 MiB in 2.00 seconds, speed 10.00/50.00 MiB/s (0 errors)')
        state = job.snapshot(sample=True)
        self.assertEqual(state['processed_bytes'], 20 * 1048576)
        self.assertEqual(state['decoded_bytes'], 100 * 1048576)
        self.assertEqual(state['pbs_bytes_per_second'], 10 * 1048576)
        self.assertEqual(state['bytes_per_second'], 2 * 1048576)

    def test_prune_decisions_have_no_invented_total_or_speed(self):
        job = progress.JobProgress('prune')
        for line in ['Pruning group :"vm/100"', 'keep vm/100/2026-11-20T00:00:00Z',
                     'remove vm/100/2026-11-19T00:00:00Z', 'protected vm/100/2026-11-18T00:00:00Z',
                     'keep-partial vm/100/2026-11-21T00:00:00Z']:
            job.feed(line)
        state = job.snapshot(sample=True)
        self.assertEqual((state['decisions'], state['keep_decisions'], state['remove_decisions'], state['protected']), (4, 2, 1, 1))
        for field in ('progress_percent', 'items_total', 'bytes_per_second', 'processed_bytes'):
            self.assertIsNone(state[field])

    def test_gc_phases_counters_and_end_summary(self):
        job = progress.JobProgress('gc')
        job.feed('Start GC phase1 (mark used chunks)')
        job.feed('marked 50% (5 of 10 index files)')
        self.assertEqual(job.snapshot()['items_total'], 10)
        job.feed('Start GC phase2 (sweep unused chunks)')
        self.assertIsNone(job.snapshot()['progress_percent'])
        job.feed('processed 25% (1200 chunks)')
        state = job.snapshot(sample=True)
        self.assertEqual((state['phase_index'], state['phase_total'], state['chunks']), (2, 2, 1200))
        self.assertIsNone(state['items_total'])
        self.assertIsNone(state['bytes_per_second'])
        job.feed('Removed garbage: 1.5 GiB')
        self.assertEqual(job.snapshot()['removed_bytes'], 1610612736)
        job.feed('percentage done: 90, chunk count: 2000')
        self.assertEqual(job.snapshot()['progress_percent'], 90)

    def test_unknown_lines_and_wrong_step_do_not_invent_progress(self):
        job = progress.JobProgress('verify')
        job.feed('downloaded 1 GiB (1 GiB/s)')
        job.feed('unknown future PBS output format')
        self.assertIsNone(job.snapshot()['processed_bytes'])
        self.assertIsNone(job.snapshot()['progress_percent'])
        self.assertEqual(job.snapshot()['last_message'], 'unknown future PBS output format')
        job.feed('WARNING: slow disk', to_stderr=True)
        self.assertTrue(job.snapshot()['warning'])


class LiveTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.config = deepcopy(settings.DEFAULT_CONFIG)
        self.config['live']['enabled'] = True
        self.config['dry_run']['enabled'] = False
        self.config['mqtt'].update(enabled=False, host='mqtt.invalid')
        self.config['jobs'].update(sync_job='sync', verify_job='verify', gc_datastore='store')
        self.config['prune']['job'] = 'prune'
        with contextlib.redirect_stderr(io.StringIO()):
            self.logger = logging_config.build_logger(False, Path(self.temp.name) / 'logs')
        self.addCleanup(logging_config.close_logger, self.logger)

    def test_optional_live_validation_and_dry_run_isolation(self):
        args = settings.config_to_args(self.config)
        with patch.object(mqtt, 'mqtt', object()):
            settings.validate_config(self.config, args)  # no final topic needed for live-only
        with patch.object(mqtt, 'mqtt', None):
            with self.assertRaisesRegex(ValueError, 'paho-mqtt'):
                settings.validate_config(self.config, args)
            self.config['dry_run']['enabled'] = True
            settings.validate_config(self.config, args)
        with patch.object(live, 'LiveReporter') as reporter, patch.object(maintenance, 'run_cmd_stream') as run:
            self.assertEqual(maintenance.run_workflow(self.config, args, self.logger), 0)
            reporter.assert_not_called()
            run.assert_not_called()

    def test_invalid_live_settings_fail_preflight(self):
        for key, value in [('refresh_seconds', 0), ('publish_timeout_sec', 31),
                           ('device_id', 'bad/#'), ('name', ''), ('manufacturer', 'bad\nlabel')]:
            with self.subTest(key=key):
                cfg = deepcopy(self.config)
                cfg['live'][key] = value
                with self.assertRaises(ValueError):
                    settings.validate_config(cfg, settings.config_to_args(cfg))

    def test_enabled_job_count_and_terminal_skips(self):
        self.config['steps']['prune'] = False
        reporter = live.LiveReporter(self.config, self.logger)
        reporter.begin_step('sync')
        reporter.end_step('sync', 0)
        reporter.begin_step('verify')
        reporter.on_line('percentage done: 50.00% (1/2 snapshots)')
        reporter.end_step('verify', 7)
        reporter.finish(1, 'verification failed')
        state = reporter.snapshot()
        self.assertEqual((state['completed'], state['total'], state['current_step_index']), (1, 3, 2))
        self.assertEqual(state['jobs']['gc']['status'], 'skipped')
        self.assertEqual(state['jobs']['prune']['status'], 'disabled')
        self.assertEqual(state['jobs']['verify']['status'], 'failure')
        self.assertEqual(state['status'], 'failure')

    def test_background_publishes_final_result_and_discovery(self):
        sent, running = [], threading.Event()
        def publish(config, messages, timeout):
            sent.extend(deepcopy(messages))
            if any(payload.get('status') == 'running' for _, payload, _ in messages):
                running.set()
            return True
        reporter = live.LiveReporter(self.config, self.logger)
        with patch.object(mqtt, 'publish_live_batch', side_effect=publish):
            reporter.start()
            self.assertTrue(running.wait(2))
            reporter.begin_step('sync')
            reporter.end_step('sync', 0)
            reporter.finish(1, 'test failure')
        self.assertFalse(reporter.thread.is_alive())
        self.assertEqual(reporter.last_delivery, 'sent')
        self.assertTrue(any(topic.endswith('/config') and retain for topic, _, retain in sent))
        states = [(payload, retain) for topic, payload, retain in sent if topic == reporter.state_topic]
        self.assertTrue(all(not retain for _, retain in states))
        results = [payload for topic, payload, retain in sent if topic == reporter.result_topic and retain]
        self.assertEqual(results[-1]['status'], 'failure')
        self.assertEqual(results[-1]['run_id'], reporter.run_id)

    def test_live_failure_does_not_change_workflow_result_or_order(self):
        calls, snapshots = [], []
        reporter = live.LiveReporter(self.config, self.logger)
        def run(argv, **kwargs):
            step = {'sync-job': 'sync', 'verify-job': 'verify', 'prune-job': 'prune', 'garbage-collection': 'gc'}[argv[1]]
            calls.append(step)
            kwargs['on_line']('percentage done: 50.00% (1/2 snapshots)')
            snapshots.append(reporter.snapshot())
            return maintenance.CmdResult(argv, 7 if step == 'verify' else 0, '', '')
        with patch.object(live, 'LiveReporter', return_value=reporter), \
             patch.object(mqtt, 'publish_live_batch', return_value=False), \
             patch.object(maintenance, 'run_cmd_stream', side_effect=run):
            rc = maintenance.run_workflow(self.config, settings.config_to_args(self.config), self.logger)
        self.assertEqual(rc, 1)
        self.assertEqual(calls, ['sync', 'verify'])
        self.assertEqual(snapshots[-1]['current_step_index'], 2)
        self.assertEqual(reporter.snapshot()['jobs']['gc']['status'], 'skipped')
        self.assertFalse(reporter.thread.is_alive())

    def test_live_failure_does_not_turn_success_into_failure(self):
        reporter = live.LiveReporter(self.config, self.logger)
        def run(argv, **kwargs):
            return maintenance.CmdResult(argv, 0, '', '')
        with patch.object(live, 'LiveReporter', return_value=reporter), \
             patch.object(mqtt, 'publish_live_batch', return_value=False), \
             patch.object(maintenance, 'run_cmd_stream', side_effect=run):
            self.assertEqual(maintenance.run_workflow(self.config, settings.config_to_args(self.config), self.logger), 0)
        self.assertEqual(reporter.snapshot()['completed'], 4)
        self.assertEqual(reporter.snapshot()['progress_percent'], 100)

    def test_final_failure_notification_stays_independent(self):
        self.config['mqtt'].update(enabled=True, on_success=False, topic='original/completion')
        reporter = live.LiveReporter(self.config, self.logger)
        def run(argv, **kwargs):
            return maintenance.CmdResult(argv, 7, '', 'task failure')
        with patch.object(live, 'LiveReporter', return_value=reporter), \
             patch.object(mqtt, 'publish_live_batch', return_value=False), \
             patch.object(mqtt, 'mqtt_publish') as final, \
             patch.object(maintenance, 'run_cmd_stream', side_effect=run):
            self.assertEqual(maintenance.run_workflow(self.config, settings.config_to_args(self.config), self.logger), 1)
        final.assert_called_once()
        self.assertEqual(final.call_args.kwargs['topic'], 'original/completion')
        self.assertEqual(final.call_args.kwargs['payload']['event'], 'pbs_maintenance_failed')

    def test_interrupt_marks_incomplete_work_without_claiming_success(self):
        reporter = live.LiveReporter(self.config, self.logger)
        with patch.object(live, 'LiveReporter', return_value=reporter), \
             patch.object(mqtt, 'publish_live_batch', return_value=True), \
             patch.object(maintenance, 'run_cmd_stream', side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                maintenance.run_workflow(self.config, settings.config_to_args(self.config), self.logger)
        state = reporter.snapshot()
        self.assertEqual((state['status'], state['exit_code'], state['completed']), ('interrupted', 130, 0))
        self.assertEqual(state['jobs']['sync']['status'], 'interrupted')
        self.assertEqual(state['jobs']['gc']['status'], 'skipped')

    def test_stream_observer_receives_real_child_output_and_is_isolated(self):
        rows = []
        def observe(line, **kwargs):
            rows.append((line, kwargs['to_stderr']))
            raise ValueError('test observer failure')
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            result = maintenance.run_cmd_stream([sys.executable, '-B', '-c',
                'import sys; print("sync archive data.fidx"); print("progress", file=sys.stderr)'],
                env=None, logger=self.logger, on_line=observe)
        self.assertEqual(result.returncode, 0)
        self.assertIn(('sync archive data.fidx', False), rows)
        self.assertIn(('progress', True), rows)
        self.assertIn('progress', result.stderr)

    def test_snapshot_is_independent_and_concurrent_readers_are_safe(self):
        reporter = live.LiveReporter(self.config, self.logger)
        reporter.begin_step('sync')
        def feed():
            for _ in range(100):
                reporter.on_line('downloaded 1 MiB (1 MiB/s)')
        threads = [threading.Thread(target=feed) for _ in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        state = reporter.snapshot()
        self.assertEqual(state['transferred_bytes'], 200 * 1048576)
        state['jobs']['sync']['status'] = 'mutated'
        self.assertEqual(reporter.snapshot()['jobs']['sync']['status'], 'running')

    def test_publish_worker_has_deadline_and_keeps_secrets_off_argv(self):
        cfg = deepcopy(self.config['mqtt'])
        cfg['password'] = 'secret-only-on-stdin'
        with patch.object(subprocess, 'run', side_effect=subprocess.TimeoutExpired(['worker'], 1)) as run:
            self.assertFalse(mqtt.publish_live_batch(cfg, [('topic', {'status': 'running'}, False)], 1))
        call = run.call_args
        self.assertNotIn(cfg['password'], ' '.join(call.args[0]))
        self.assertIn(cfg['password'], call.kwargs['input'])
        self.assertEqual(call.kwargs['timeout'], 1)

    def test_batch_shares_one_connection_and_preserves_message_retention(self):
        client = Mock()
        info = Mock()
        info.is_published.return_value = True
        client.publish.return_value = info
        api = Mock()
        api.Client.return_value = client
        messages = [('job-live/test/state', {'status': 'running'}, False),
                    ('job-live/test/last_result', {'status': 'success'}, True)]
        with patch.object(mqtt, 'mqtt', api):
            mqtt.mqtt_publish(host='mqtt.invalid', port=1883, topic='unused', payload={},
                username='test', password='private', tls=True, cafile='/test/ca.pem', insecure=False,
                client_id='live-test', retain=False, logger=self.logger, messages=messages)
        client.connect.assert_called_once()
        self.assertEqual(client.publish.call_count, 2)
        self.assertEqual([call.kwargs['retain'] for call in client.publish.call_args_list], [False, True])
        self.assertTrue(all(call.kwargs['qos'] == 1 for call in client.publish.call_args_list))
        client.tls_set.assert_called_once_with(ca_certs='/test/ca.pem')
        client.tls_insecure_set.assert_not_called()
        client.disconnect.assert_called_once()
        client.loop_stop.assert_called_once()

    def test_worker_reuses_existing_publisher_and_preserves_tls_settings(self):
        cfg = deepcopy(self.config['mqtt'])
        cfg.update(tls=True, cafile='/test/ca.pem', insecure=False)
        request = json.dumps(dict(config=cfg, messages=[['job-live/test/state', {'status': 'running'}, False]]))
        with patch.object(sys, 'argv', ['mqtt-worker', '--publish-batch']), \
             patch.object(sys, 'stdin', io.StringIO(request)), patch.object(mqtt, 'mqtt_publish') as publish:
            self.assertEqual(mqtt.batch_worker_main(), 0)
        self.assertTrue(publish.call_args.kwargs['tls'])
        self.assertEqual(publish.call_args.kwargs['cafile'], '/test/ca.pem')
        self.assertFalse(publish.call_args.kwargs['retain'])


if __name__ == '__main__':
    unittest.main()
