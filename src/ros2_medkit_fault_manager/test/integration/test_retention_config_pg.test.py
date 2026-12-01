#!/usr/bin/env python3
# Copyright 2026 bburda
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""
Own faults and the startup storage check against a PostgreSQL server unreachable at start.

A TCP proxy owned by the test sits between the fault manager and the server and refuses
connections until the test opens it. ROS2_MEDKIT_TEST_PG_CONN names the server, as
`postgresql://user:password@host:port/database`.
"""

import os
import pathlib
import shutil
import socket
import sys
import threading
import urllib.parse
import uuid

from launch import LaunchDescription
import launch_testing
import launch_testing.actions
import launch_testing.util
import psycopg2

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

from rosbag_fm_harness import (  # noqa: E402
    poll, RetentionCase, STORAGE_CHECK, STORAGE_CHECK_SKIPPED, STORAGE_CODE, STORE_MARKER_PREFIX,
    STORE_MARKER_STATE, store_markers,
)
import yaml  # noqa: E402

OWN_CODE = 'ROSBAG_RETENTION_CONFIG_INVALID'
ALL_STATUSES = ('PREFAILED', 'PREPASSED', 'CONFIRMED', 'HEALED', 'CLEARED')


def generate_test_description():
    return LaunchDescription([launch_testing.util.KeepAliveProc(),
                              launch_testing.actions.ReadyToTest()]), {}


class TcpProxy:
    """Forward connections to a server while open; refuse them while closed."""

    def __init__(self, target_host, target_port):
        self._target = (target_host, target_port)
        self._lock = threading.Lock()
        self._listener = None
        self._sockets = []
        probe = socket.socket()
        probe.bind(('127.0.0.1', 0))
        self.port = probe.getsockname()[1]
        probe.close()

    def accept_connections(self):
        listener = socket.socket()
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(('127.0.0.1', self.port))
        listener.listen()
        with self._lock:
            self._listener = listener
        threading.Thread(target=self._accept, args=(listener,), daemon=True).start()

    def refuse_connections(self):
        with self._lock:
            listener, self._listener = self._listener, None
            sockets, self._sockets = self._sockets, []
        if listener is not None:
            # A shutdown wakes the thread blocked in accept(); a close alone keeps listening.
            try:
                listener.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            listener.close()
        for sock in sockets:
            for call in (lambda s=sock: s.shutdown(socket.SHUT_RDWR), sock.close):
                try:
                    call()
                except OSError:
                    pass

    def _accept(self, listener):
        while True:
            try:
                client, _ = listener.accept()
                upstream = socket.create_connection(self._target)
            except OSError:
                return
            with self._lock:
                self._sockets += [client, upstream]
            for source, sink in ((client, upstream), (upstream, client)):
                threading.Thread(target=self._pipe, args=(source, sink), daemon=True).start()

    @staticmethod
    def _pipe(source, sink):
        try:
            while True:
                data = source.recv(65536)
                if not data:
                    break
                sink.sendall(data)
        except OSError:
            pass
        for sock in (source, sink):
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass


class TestRetentionConfigPostgres(RetentionCase):

    def setUp(self):
        super().setUp()
        base = os.environ.get('ROS2_MEDKIT_TEST_PG_CONN')
        self.assertTrue(base, 'ROS2_MEDKIT_TEST_PG_CONN is not set')
        self.database = 'retention_pin_' + uuid.uuid4().hex[:12]
        self._admin(base, 'CREATE DATABASE ' + self.database)
        self.addCleanup(self._admin, base, f'DROP DATABASE IF EXISTS {self.database} WITH (FORCE)')
        parts = urllib.parse.urlsplit(base)
        self.proxy = TcpProxy(parts.hostname, parts.port or 5432)
        self.addCleanup(self.proxy.refuse_connections)
        netloc = f'{parts.username}:{parts.password}@127.0.0.1:{self.proxy.port}'
        self.url = urllib.parse.urlunsplit(parts._replace(netloc=netloc, path='/' + self.database))
        self.direct_url = urllib.parse.urlunsplit(parts._replace(path='/' + self.database))

    @staticmethod
    def _admin(url, statement):
        conn = psycopg2.connect(url)
        try:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute(statement)
        finally:
            conn.close()

    def storage_params(self):
        return {'storage_type': 'postgres', 'database_url': self.url}

    def stored_rows(self):
        """Return (fault_code, file_path) of every rosbag row, read past the proxy."""
        conn = psycopg2.connect(self.direct_url)
        try:
            with conn.cursor() as cur:
                cur.execute('SELECT fault_code, file_path FROM rosbag_files ORDER BY id')
                return cur.fetchall()
        finally:
            conn.close()

    def write_params(self, retention):
        path = os.path.join(os.path.dirname(self.db), 'retention.yaml')
        tree = {'fault_manager': {'ros__parameters': {'snapshots': {'rosbag': {
            'retention': retention}}}}}
        with open(path, 'w') as handle:
            yaml.safe_dump(tree, handle)
        return path

    def own_status(self):
        for fault in self.client.list_faults(ALL_STATUSES):
            if fault.fault_code == OWN_CODE:
                return fault.status
        return None

    def wait_own_status(self, status):
        self.assertTrue(poll(lambda: self.own_status() == status),
                        f'{OWN_CODE} never became {status}')

    def wait_first_attempt_refused(self, fm):
        """Wait until the startup attempt has failed and been queued for a retry."""
        self.assertIsNotNone(fm.wait_line(r'Retention config fault pass: retrying'),
                             fm.output()[-3000:])

    def test_invalid_config_reported_once_the_server_is_reachable(self):
        invalid = self.write_params({'defaults': {'priority': -1}})
        with self.fm_run(params_file=invalid) as fm:
            self.wait_first_attempt_refused(fm)
            self.assertIsNone(self.own_status())
            self.proxy.accept_connections()
            self.wait_own_status('CONFIRMED')
            self.assertEqual([fault.fault_code for fault in self.client.list_faults()],
                             [OWN_CODE])

    def test_stored_fault_cleared_once_the_server_is_reachable(self):
        self.proxy.accept_connections()
        with self.fm_run(params_file=self.write_params({'defaults': {'priority': -1}})):
            self.wait_own_status('CONFIRMED')
        self.proxy.refuse_connections()
        with self.fm_run(params_file=self.write_params({'defaults': {'priority': 1}})) as fm:
            self.wait_first_attempt_refused(fm)
            self.proxy.accept_connections()
            self.wait_own_status('CLEARED')

    def test_storage_check_skipped_while_the_server_is_unreachable(self):
        self.proxy.accept_connections()
        with self.fm_run() as fm:
            gone = self.record(fm, 'GONE', 0.25)
            kept = self.record(fm, 'KEPT', 0.25)
        shutil.rmtree(gone)
        rows = self.stored_rows()
        self.assertEqual(sorted(rows), [('GONE', gone), ('KEPT', kept)])
        self.proxy.refuse_connections()
        with self.fm_run() as fm:
            # The check logs before the node logs that it started.
            self.assertEqual(fm.count_lines(STORAGE_CHECK_SKIPPED), 1, fm.output()[-3000:])
            self.assertEqual(fm.count_lines(STORAGE_CHECK), 0, fm.output()[-3000:])
            self.assertEqual(sorted(self.stored_rows()), sorted(rows))
            self.proxy.accept_connections()
            listings = []

            def listed():
                listings[:] = [self.client.list_rosbags(all_recordings=True)]
                return listings[0].success
            self.assertTrue(poll(listed, interval=0.5), listings[0].error_message)
            # The check runs once the server answers and removes the rows of the missing recording.
            self.assertEqual(list(listings[0].recording_ids), [os.path.basename(kept)])
            self.assertEqual(self.stored_rows(), [('KEPT', kept)])
            codes = [fault.fault_code for fault in self.client.list_faults(ALL_STATUSES)]
            self.assertIn('KEPT', codes)
            self.assertNotIn(STORAGE_CODE, codes)
            self.assertEqual(fm.count_lines(r'\[ERROR\]'), 0, fm.output()[-3000:])
            self.assertEqual(fm.count_lines(STORAGE_CHECK), 1, fm.output()[-3000:])

    def list_once_the_server_answers(self):
        """Poll ListRosbags of every recording until it succeeds; return the recording ids."""
        listings = []

        def listed():
            listings[:] = [self.client.list_rosbags(all_recordings=True)]
            return listings[0].success
        self.assertTrue(poll(listed, interval=0.5), listings[0].error_message)
        return list(listings[0].recording_ids)

    def test_unmounted_disk_kept_when_the_server_answers_late(self):
        self.proxy.accept_connections()
        with self.fm_run() as fm:
            first = self.record(fm, 'FIRST', 0.25)
            second = self.record(fm, 'SECOND', 0.25)
        rows = self.stored_rows()
        self.unmount()
        self.proxy.refuse_connections()
        with self.fm_run() as fm:
            self.assertEqual(fm.count_lines(STORAGE_CHECK_SKIPPED), 1, fm.output()[-3000:])
            self.proxy.accept_connections()
            # Until the check has run, a missing directory keeps its rows.
            self.assertEqual(self.list_once_the_server_answers(), [])
            self.assertEqual(sorted(self.stored_rows()), sorted(rows))
            check = fm.wait_line(STORAGE_CHECK)
            self.assertIsNotNone(check, fm.output()[-3000:])
            self.assertEqual((check.group(1), check.group(4)), ('2', 'false'), check.string)
            self.assertEqual(fm.wait_line(STORE_MARKER_STATE).group(1), 'missing')
            self.wait_storage_fault('CONFIRMED')
            self.assertEqual(sorted(self.stored_rows()), sorted(rows))
            self.mount()
            self.assertEqual(sorted(self.list_once_the_server_answers()),
                             sorted(os.path.basename(path) for path in (first, second)))
            self.wait_storage_fault('CLEARED')
            self.assertEqual(fm.count_lines(STORAGE_CHECK), 1, fm.output()[-3000:])

    def test_recording_while_the_check_is_pending_does_not_find_the_store(self):
        self.proxy.accept_connections()
        with self.fm_run() as fm:
            self.record(fm, 'FIRST', 0.25)
            self.record(fm, 'SECOND', 0.25)
        rows = self.stored_rows()
        # A store from before the marker: no marker and no saved id.
        for store_id in store_markers(self.storage):
            os.remove(os.path.join(self.storage, STORE_MARKER_PREFIX + store_id))
        self._admin(self.direct_url, 'DELETE FROM rosbag_store')
        self.unmount()
        # A NULL id fails the read of the store id, which only the check does: the check stays
        # pending while reports and recordings are stored.
        self._admin(self.direct_url,
                    'ALTER TABLE rosbag_store ALTER COLUMN store_id DROP NOT NULL')
        self._admin(self.direct_url, 'INSERT INTO rosbag_store (id, store_id) VALUES (1, NULL)')
        self.proxy.refuse_connections()
        with self.fm_run() as fm:
            self.assertEqual(fm.count_lines(STORAGE_CHECK_SKIPPED), 1, fm.output()[-3000:])
            self.proxy.accept_connections()
            self.assertTrue(poll(lambda: self.client.get_fault('FIRST').success, interval=0.5),
                            fm.output()[-3000:])
            # Written onto the bare mount point before the check runs.
            fresh = self.record(fm, 'FRESH', 0.25)
            self.assertEqual(fm.count_lines(STORAGE_CHECK), 0, fm.output()[-3000:])
            mark = fm.mark()
            self._admin(self.direct_url, 'DELETE FROM rosbag_store')
            check = fm.wait_line(STORAGE_CHECK, since=mark)
            self.assertIsNotNone(check, fm.output()[-3000:])
            # Only the rows from before the start count: none of their directories exists.
            self.assertEqual(check.groups(), ('2', '2', '2', 'false'), check.string)
            self.assertEqual(sorted(self.stored_rows()), sorted(rows + [('FRESH', fresh)]))
            self.wait_storage_fault('CONFIRMED')
            self.assertEqual(sorted(self.stored_rows()), sorted(rows + [('FRESH', fresh)]))

    def test_delete_refused_while_the_server_is_unreachable(self):
        self.proxy.accept_connections()
        with self.fm_run(**{'snapshots.rosbag.auto_cleanup': False}) as fm:
            path = self.record(fm, 'UNREACHABLE', 0.25)
            self.assertTrue(self.client.clear('UNREACHABLE').success)
            self.assertEqual(self.client.get_fault('UNREACHABLE').fault.status, 'CLEARED')
            rows = self.stored_rows()
            self.assertEqual(rows, [('UNREACHABLE', path)])
            recording_id = os.path.basename(path)
            self.proxy.refuse_connections()
            refused = self.client.delete_rosbag(recording_id, ['UNREACHABLE'])
            self.assertFalse(refused.success)
            self.assertEqual(refused.error_code, 'storage_unavailable', refused.error_message)
            self.proxy.accept_connections()
            listings = []

            def listed():
                listings[:] = [self.client.list_rosbags(all_recordings=True)]
                return listings[0].success
            self.assertTrue(poll(listed, interval=0.5), listings[0].error_message)
            self.assertEqual(list(listings[0].recording_ids), [recording_id])
            self.assertEqual(self.stored_rows(), rows)
            self.assertTrue(os.path.isdir(path), f'{path} was removed:\n' + fm.output()[-3000:])
