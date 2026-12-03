"""Frozen runtime adaptations, with all external operations mocked."""
import os
from pathlib import Path
import runpy
import subprocess
import sys
import unittest
from unittest.mock import patch

import pbs_maintenance
from pbs_maintenance import mail, mqtt


class PackagingTests(unittest.TestCase):
    def test_frozen_install_directory_is_not_bundle_directory(self):
        with patch.object(sys, 'frozen', True, create=True), \
             patch.object(sys, 'executable', '/opt/pbs-example/pbs-maintenance'):
            namespace = runpy.run_path(pbs_maintenance.__file__)
        self.assertEqual(namespace['SCRIPT_DIR'], Path('/opt/pbs-example'))

    def test_system_children_restore_original_library_path_without_mutation(self):
        env = {'LD_LIBRARY_PATH': '/tmp/_MEIexample', 'LD_LIBRARY_PATH_ORIG': '/site/lib', 'PATH': '/bin'}
        before = dict(env)
        with patch.object(sys, 'frozen', True, create=True), patch.object(sys, 'platform', 'linux'):
            self.assertEqual(pbs_maintenance.external_command_env(env), {'LD_LIBRARY_PATH': '/site/lib', 'PATH': '/bin'})
            self.assertEqual(pbs_maintenance.external_command_env({'LD_LIBRARY_PATH': '/tmp/_MEIexample'}), {})
        self.assertEqual(env, before)
        with patch.object(sys, 'frozen', False, create=True):
            self.assertEqual(pbs_maintenance.external_command_env(env), before)

    def test_frozen_worker_uses_self_and_keeps_parent_bundle_environment(self):
        with patch.object(sys, 'frozen', True, create=True), \
             patch.object(sys, 'executable', '/opt/pbs-example/pbs-maintenance'), \
             patch.object(subprocess, 'run', return_value=subprocess.CompletedProcess([], 0)) as run:
            self.assertTrue(mqtt.publish_live_batch({}, [], 2))
        self.assertEqual(run.call_args.args[0], ['/opt/pbs-example/pbs-maintenance', '--mqtt-worker', '--publish-batch'])
        self.assertNotIn('env', run.call_args.kwargs)
        self.assertEqual(run.call_args.kwargs['timeout'], 2)

    def test_sendmail_receives_sanitized_environment_in_frozen_mode(self):
        import logging
        with patch.object(sys, 'frozen', True, create=True), patch.object(sys, 'platform', 'linux'), \
             patch.dict(os.environ, {'LD_LIBRARY_PATH': '/tmp/_MEIexample'}, clear=True), \
             patch.object(mail, 'find_sendmail', return_value='/example/sendmail'), \
             patch.object(subprocess, 'run') as run:
            mail.email_send({'from_address': 'pbs@example.com', 'to_addresses': ['admin@example.com'],
                             'subject_prefix': 'test'}, {'path': ''},
                            {'dry_run': True, 'event': 'pbs_maintenance_dry_run', 'hostname': 'example'},
                            logging.getLogger('test-packaging'))
        self.assertNotIn('LD_LIBRARY_PATH', run.call_args.kwargs['env'])
