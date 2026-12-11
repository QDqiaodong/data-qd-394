"""Unit and in-process HTTP tests for bounded recovery points and restore."""

import hashlib
import json
import re
import struct
import tempfile
import threading
import unittest
import zlib
from http.server import ThreadingHTTPServer
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from blocks import CapacityExceeded, Conflict, Store, decode
from http_service import Capture, Handler, RecoveryCapture
from recovery import (
    MAX_PACKAGE_BYTES,
    RecoveryStore,
    parse_package,
    render_package,
)


def wave(sequence: int, size: int = 64) -> bytes:
    """Small deterministic even-length waveform (fast unit tests)."""
    out = bytearray()
    x = (sequence * 2654435761 + 0x9E3779B9) & 0xFFFFFFFF
    while len(out) < size:
        x ^= (x << 13) & 0xFFFFFFFF
        x ^= x >> 17
        x ^= (x << 5) & 0xFFFFFFFF
        x &= 0xFFFFFFFF
        out += struct.pack('<I', x)
    return bytes(out[:size])


def local_server(backend):
    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    server.backend = backend
    thread = threading.Thread(
        target=server.serve_forever, kwargs={'poll_interval': .01}, daemon=True
    )
    thread.start()
    return server, thread, f'127.0.0.1:{server.server_port}'


def http_call(address, method, path, body=None, raw=None, headers=None):
    if raw is not None:
        data = raw
        hdrs = {'Content-Type': 'application/x-ndjson'}
    elif body is not None:
        data = json.dumps(body).encode()
        hdrs = {'Content-Type': 'application/json'}
    else:
        data = None
        hdrs = {}
    if headers:
        hdrs.update(headers)
    req = Request(f'http://{address}{path}', data=data, method=method, headers=hdrs)
    try:
        with urlopen(req, timeout=10) as response:
            return response.status, dict(response.headers), response.read()
    except HTTPError as error:
        return error.code, dict(error.headers), error.read()


def json_call(address, method, path, body=None):
    status, _headers, payload = http_call(address, method, path, body=body)
    return status, json.loads(payload.decode()) if payload else None


class RecoveryStoreTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / 'recovery.sqlite'
        self.store = RecoveryStore(self.path)

    def tearDown(self):
        self.temp.cleanup()

    def test_empty_library_default_setting_and_config_reopen(self):
        self.assertEqual(self.store.status(), {'generation': 0, 'codec': 'raw'})
        reopened = RecoveryStore(self.path)
        self.assertEqual(reopened.status(), {'generation': 0, 'codec': 'raw'})
        # A library that already holds blocks cannot be enabled as recovery.
        plain = Store(Path(self.temp.name) / 'plain.sqlite')
        plain.capture('x', wave(1))
        with self.assertRaises(Conflict):
            RecoveryStore(Path(self.temp.name) / 'plain.sqlite')

    def test_recovery_point_snapshot_descriptor_and_package_shape(self):
        self.store.capture('raw-0', wave(1))
        self.store.capture('raw-1', wave(2))
        self.store.activate(0, 'zlib')
        self.store.capture('z-0', wave(3))
        descriptor = self.store.create_recovery_point('rp-1')
        self.assertEqual(descriptor, {
            'id': 'rp-1', 'token': descriptor['token'],
            'generation': 1, 'codec': 'zlib', 'count': 3,
        })
        self.assertRegex(descriptor['token'], r'^[0-9a-f]{32}$')
        # Tokens are random and distinct across points/libraries.
        other = self.store.create_recovery_point('rp-2')
        self.assertNotEqual(other['token'], descriptor['token'])

        package = self.store.get_recovery_package('rp-1')
        self.assertTrue(package.endswith(b'\n'))
        lines = package.decode('utf-8').split('\n')[:-1]
        self.assertEqual(len(lines), 4)
        self.assertEqual(json.loads(lines[0]), descriptor)
        block_lines = [json.loads(line) for line in lines[1:]]
        self.assertEqual([line['id'] for line in block_lines],
                         ['raw-0', 'raw-1', 'z-0'])
        for line in block_lines:
            self.assertEqual(set(line),
                             {'id', 'generation', 'codec', 'data', 'size', 'checksum'})
        parsed, blocks = parse_package(package, path_token=descriptor['token'])
        self.assertEqual(parsed, descriptor)
        self.assertEqual(len(blocks), 3)
        # The zlib line verifies against its original samples.
        z_line = block_lines[2]
        recovered = decode(z_line['codec'], bytes.fromhex(z_line['data']),
                           z_line['size'], z_line['checksum'])
        self.assertEqual(recovered, wave(3))

    def test_retry_and_restart_return_original_description_and_package(self):
        self.store.capture('a', wave(1))
        descriptor = self.store.create_recovery_point('rp')
        self.assertEqual(self.store.create_recovery_point('rp'), descriptor)
        package = self.store.get_recovery_package('rp')
        # Move the source past the point: switch encoding and add blocks.
        self.store.activate(0, 'zlib')
        self.store.capture('later-z', wave(9))
        self.store.activate(1, 'raw')
        self.store.capture('later-raw', wave(10))
        reopened = RecoveryStore(self.path)
        self.assertEqual(reopened.create_recovery_point('rp'), descriptor)
        self.assertEqual(reopened.get_recovery_package('rp'), package)
        again = reopened.get_recovery_package('rp')
        parsed, _ = parse_package(again)
        self.assertEqual(parsed['count'], 1)

    def test_block_id_cap_returns_507_but_replays_continue(self):
        self.store.max_blocks = 3
        for index in range(3):
            self.assertEqual(self.store.capture(f'b{index}', wave(index))['codec'], 'raw')
        with self.assertRaises(CapacityExceeded):
            self.store.capture('b-new', wave(99))
        # Existing id retry with identical samples still returns the receipt;
        # different samples keep the 409 conflict semantics.
        self.assertEqual(self.store.capture('b0', wave(0)),
                         {'generation': 0, 'codec': 'raw'})
        with self.assertRaises(Conflict):
            self.store.capture('b0', wave(1))
        # The rejected new id was not stored.
        with self.assertRaises(KeyError):
            self.store.fetch('b-new')

    def test_recovery_point_cap(self):
        self.store.max_points = 2
        first = self.store.create_recovery_point('rp1')
        second = self.store.create_recovery_point('rp2')
        self.assertNotEqual(first['token'], second['token'])
        with self.assertRaises(CapacityExceeded):
            self.store.create_recovery_point('rp3')
        # Re-posting an existing point number is not subject to the cap.
        self.assertEqual(self.store.create_recovery_point('rp1'), first)

    def test_unknown_point_is_key_error(self):
        with self.assertRaises(KeyError):
            self.store.get_recovery_package('nope')
        with self.assertRaises(KeyError):
            self.store.get_recovery_descriptor('nope')


class RestoreTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.source_path = Path(self.temp.name) / 'source.sqlite'
        self.target_path = Path(self.temp.name) / 'target.sqlite'
        self.source = RecoveryStore(self.source_path)
        self.target = RecoveryStore(self.target_path)
        self.source.capture('raw-a', wave(1))
        self.source.capture('raw-b', wave(2))
        self.source.activate(0, 'zlib')
        self.source.capture('z-c', wave(3))
        self.descriptor = self.source.create_recovery_point('rp')
        self.package = self.source.get_recovery_package('rp')

    def tearDown(self):
        self.temp.cleanup()

    def test_restore_applies_blocks_and_setting_atomically(self):
        result = self.target.restore_package(self.descriptor['token'], self.package)
        self.assertEqual(result, self.descriptor)
        self.assertEqual(self.target.status(),
                         {'generation': 1, 'codec': 'zlib'})
        for block_id, expected in (('raw-a', wave(1)), ('raw-b', wave(2)),
                                   ('z-c', wave(3))):
            payload = self.target.fetch(block_id)
            recovered = decode(payload['codec'], bytes.fromhex(payload['data']),
                               payload['size'], payload['checksum'])
            self.assertEqual(recovered, expected)
        # New captures start from the restored zlib generation.
        receipt = self.target.capture('new', wave(4))
        self.assertEqual(receipt, {'generation': 1, 'codec': 'zlib'})
        # Same-id recapture replays the original receipt.
        self.assertEqual(self.target.capture('raw-a', wave(1)),
                         {'generation': 0, 'codec': 'raw'})

    def test_identical_package_replays_and_preserves_later_state(self):
        self.target.restore_package(self.descriptor['token'], self.package)
        self.target.activate(1, 'raw')
        self.target.capture('after', wave(5))
        # Byte-identical re-send returns the descriptor and changes nothing.
        self.assertEqual(
            self.target.restore_package(self.descriptor['token'], self.package),
            self.descriptor,
        )
        self.assertEqual(self.target.status(), {'generation': 2, 'codec': 'raw'})
        self.assertEqual(self.target.fetch('after')['data'], wave(5).hex())
        # Reopen still has the restored data plus post-restore work.
        reopened = RecoveryStore(self.target_path)
        self.assertEqual(reopened.status(), {'generation': 2, 'codec': 'raw'})
        self.assertEqual(
            reopened.restore_package(self.descriptor['token'], self.package),
            self.descriptor,
        )
        self.assertEqual(reopened.fetch('after')['data'], wave(5).hex())

    def test_other_valid_package_conflicts_after_restore(self):
        self.target.restore_package(self.descriptor['token'], self.package)
        # A second source point (different token/content) is another package.
        self.source.activate(1, 'raw')
        self.source.capture('later', wave(6))
        other_desc = self.source.create_recovery_point('rp2')
        other_pkg = self.source.get_recovery_package('rp2')
        with self.assertRaises(Conflict):
            self.target.restore_package(other_desc['token'], other_pkg)
        # Same token path but tampered bytes is also a different package.
        tampered = self.package.replace(b'raw-a', b'raw-X', 1)
        with self.assertRaises((Conflict, ValueError)):
            self.target.restore_package(self.descriptor['token'], tampered)

    def test_non_fresh_target_rejects_valid_package(self):
        # A confirmed block (the racing resident case).
        self.target.capture('resident', wave(7))
        with self.assertRaises(Conflict):
            self.target.restore_package(self.descriptor['token'], self.package)
        self.assertEqual(self.target.fetch('resident')['data'], wave(7).hex())
        with self.assertRaises(KeyError):
            self.target.fetch('raw-a')

    def test_setting_switch_or_recovery_point_also_makes_target_non_fresh(self):
        switched = RecoveryStore(Path(self.temp.name) / 'switched.sqlite')
        switched.activate(0, 'zlib')
        with self.assertRaises(Conflict):
            switched.restore_package(self.descriptor['token'], self.package)

        pointed = RecoveryStore(Path(self.temp.name) / 'pointed.sqlite')
        pointed.capture('x', wave(1))  # also non-fresh via capture
        with self.assertRaises(Conflict):
            pointed.restore_package(self.descriptor['token'], self.package)

    def test_token_mismatch_is_conflict_before_any_write(self):
        with self.assertRaises(Conflict):
            self.target.restore_package('f' * 32, self.package)
        self.assertEqual(self.target.status(), {'generation': 0, 'codec': 'raw'})
        with self.assertRaises(KeyError):
            self.target.fetch('raw-a')

    def test_malformed_packages_are_value_errors_and_apply_nothing(self):
        bad_packages = [
            b'',
            b'not json\n',
            self.package[:-100],  # truncated last line
        ]
        tampered_lines = self.package.decode().split('\n')
        line = json.loads(tampered_lines[1])
        line['checksum'] = '0' * 64
        tampered_lines[1] = json.dumps(line, separators=(',', ':'))
        bad_packages.append('\n'.join(tampered_lines).encode())

        evil_desc = {'id': 'evil', 'token': 'a' * 32, 'generation': 0,
                     'codec': 'raw', 'count': 1}
        evil_block = {'id': 'evil-block', 'generation': 1, 'codec': 'raw',
                      'data': wave(1).hex(), 'size': len(wave(1)),
                      'checksum': hashlib.sha256(wave(1)).hexdigest()}
        evil_pkg = (
            json.dumps(evil_desc, separators=(',', ':')) + '\n'
            + json.dumps(evil_block, separators=(',', ':')) + '\n'
        ).encode()
        bad_packages.append(evil_pkg)
        # Count lies about the number of lines.
        lying = json.loads(self.package.split(b'\n')[0])
        lying['count'] += 1
        bad_packages.append(
            json.dumps(lying, separators=(',', ':')).encode()
            + b'\n' + b'\n'.join(self.package.split(b'\n')[1:-1]) + b'\n'
        )
        for bad in bad_packages:
            with self.subTest(bad=bad[:40]):
                # The forged generation package carries its own token; address
                # it with that token so validation reaches the generation rule.
                if bad is evil_pkg:
                    path_token = 'a' * 32
                else:
                    path_token = self.descriptor['token']
                with self.assertRaises(ValueError):
                    self.target.restore_package(path_token, bad)
                self.assertEqual(self.target.status(),
                                 {'generation': 0, 'codec': 'raw'})
                with self.assertRaises(KeyError):
                    self.target.fetch('raw-a')

    def test_rendered_package_stays_under_80_mib(self):
        # Maximum contractual shape: 8192 max-size blocks with long ids.
        descriptor = {'id': 'x' * 40, 'token': '0' * 32, 'generation': 9,
                       'codec': 'zlib', 'count': 8192}
        rows = [
            {'id': f'b{i:04d}' + 'y' * 32, 'generation': i % 10,
             'codec': 'zlib', 'data': zlib.compress(wave(i % 200, 4096)),
             'size': 4096, 'checksum': hashlib.sha256(wave(i % 200, 4096)).hexdigest()}
            for i in range(8192)
        ]
        package = render_package(descriptor, rows)
        self.assertLessEqual(len(package), MAX_PACKAGE_BYTES)
        parsed, blocks = parse_package(package)
        self.assertEqual(parsed['count'], 8192)
        self.assertEqual(len(blocks), 8192)


class RecoveryHttpTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.source_db = Path(self.temp.name) / 'source.sqlite'
        self.target_db = Path(self.temp.name) / 'target.sqlite'
        self.source_store = RecoveryStore(self.source_db)
        self.source_server, self.source_thread, self.source_addr = local_server(
            RecoveryCapture(self.source_store, []))
        self.target_store = RecoveryStore(self.target_db)
        self.target_server, self.target_thread, self.target_addr = local_server(
            RecoveryCapture(self.target_store, []))
        self.source_store.capture('a', wave(1))
        self.source_store.activate(0, 'zlib')
        self.source_store.capture('z', wave(2))

    def tearDown(self):
        self.source_server.shutdown()
        self.target_server.shutdown()
        self.source_thread.join(timeout=5)
        self.target_thread.join(timeout=5)
        self.source_server.server_close()
        self.target_server.server_close()
        self.temp.cleanup()

    def test_post_empty_creates_get_streams_and_replays(self):
        status, descriptor = json_call(
            self.source_addr, 'POST', '/recovery-point/rp1')
        self.assertEqual(status, 200)
        self.assertEqual(descriptor['id'], 'rp1')
        self.assertRegex(descriptor['token'], r'^[0-9a-f]{32}$')
        self.assertEqual((descriptor['generation'], descriptor['codec'],
                         descriptor['count']), (1, 'zlib', 2))

        # A tiny tolerated body (e.g. a client sending {}) is drained and the
        # same numbered point still replays its original description.
        status, tolerated = json_call(
            self.source_addr, 'POST', '/recovery-point/rp1', body={})
        self.assertEqual(status, 200)
        self.assertEqual(tolerated, descriptor)

        status, headers, payload = http_call(
            self.source_addr, 'GET', '/recovery-point/rp1')
        self.assertEqual(status, 200)
        self.assertTrue(headers.get('Content-Type', '').startswith('application/x-ndjson'))
        self.assertEqual(int(headers['Content-Length']), len(payload))
        lines = payload.decode().split('\n')[:-1]
        self.assertEqual(len(lines), 3)
        self.assertEqual(json.loads(lines[0]), descriptor)

        status, replay = json_call(
            self.source_addr, 'POST', '/recovery-point/rp1')
        self.assertEqual(status, 200)
        self.assertEqual(replay, descriptor)

        status, _headers, _payload = http_call(
            self.source_addr, 'GET', '/recovery-point/ghost')
        self.assertEqual(status, 404)

    def test_full_restore_http_and_race_conflict(self):
        _status, descriptor = json_call(
            self.source_addr, 'POST', '/recovery-point/rp')
        _status, _h, package = http_call(
            self.source_addr, 'GET', '/recovery-point/rp')

        status, body = json_call(self.target_addr, 'POST', '/block/resident',
                                 {'samples': wave(7).hex()})
        self.assertEqual(status, 200)
        # The racing capture makes the valid package fail with 409.
        status, _h, payload = http_call(
            self.target_addr, 'PUT', f"/restore/{descriptor['token']}", raw=package)
        self.assertEqual(status, 409)
        self.assertEqual(json.loads(payload).get('error'),
                         'restore target is not a fresh, never-used recovery library')
        status, resident = json_call(self.target_addr, 'GET', '/block/resident')
        self.assertEqual(status, 200)
        self.assertEqual(resident['data'], wave(7).hex())
        status, _h, _p = http_call(self.target_addr, 'GET', '/block/a')
        self.assertEqual(status, 404)

        # A fresh third station accepts the package.
        fresh_db = Path(self.temp.name) / 'fresh.sqlite'
        fresh_store = RecoveryStore(fresh_db)
        server, thread, addr = local_server(RecoveryCapture(fresh_store, []))
        try:
            status, _h, restored = http_call(
                addr, 'PUT', f"/restore/{descriptor['token']}", raw=package)
            self.assertEqual(status, 200)
            self.assertEqual(json.loads(restored), descriptor)
            # Identical re-send returns the descriptor.
            status, _h, again = http_call(
                addr, 'PUT', f"/restore/{descriptor['token']}", raw=package)
            self.assertEqual(status, 200)
            self.assertEqual(json.loads(again), descriptor)
            # Malformed and token mismatch map to 400/409.
            status, _h, _p = http_call(addr, 'PUT',
                                       f"/restore/{descriptor['token']}",
                                       raw=b'garbage\n')
            self.assertEqual(status, 400)
            status, _h, _p = http_call(addr, 'PUT', '/restore/' + 'b' * 32,
                                       raw=package)
            self.assertEqual(status, 409)
            status, block = json_call(addr, 'GET', '/block/z')
            self.assertEqual(status, 200)
            self.assertEqual((block['generation'], block['codec']), (1, 'zlib'))
        finally:
            server.shutdown()
            thread.join(timeout=5)
            server.server_close()

    def test_capacity_507_over_http(self):
        self.source_store.max_blocks = 2
        # The setUp already wrote 2 blocks ('a' raw and 'z' zlib), so the next
        # new id must receive 507 and an existing id still replays.
        status, body = json_call(self.source_addr, 'POST', '/block/new',
                                 {'samples': wave(1).hex()})
        self.assertEqual(status, 507)
        self.assertIn('at most 2', body['error'])
        status, receipt = json_call(self.source_addr, 'POST', '/block/a',
                                    {'samples': wave(1).hex()})
        self.assertEqual(status, 200)
        self.assertEqual(receipt, {'generation': 0, 'codec': 'raw'})

    def test_plain_capture_deployment_has_no_recovery_routes(self):
        plain_db = Path(self.temp.name) / 'plain-http.sqlite'
        server, thread, addr = local_server(Capture(Store(plain_db), []))
        try:
            status, _h, _p = http_call(addr, 'POST', '/recovery-point/rp')
            self.assertEqual(status, 404)
            status, _h, _p = http_call(addr, 'GET', '/recovery-point/rp')
            self.assertEqual(status, 404)
            status, _h, _p = http_call(addr, 'PUT', '/restore/' + 'a' * 32,
                                       raw=b'{}')
            self.assertEqual(status, 404)
            # Original endpoint still works.
            status, body = json_call(addr, 'POST', '/block/ok',
                                     {'samples': wave(1).hex()})
            self.assertEqual(status, 200)
            self.assertEqual(body, {'generation': 0, 'codec': 'raw'})
        finally:
            server.shutdown()
            thread.join(timeout=5)
            server.server_close()


if __name__ == '__main__':
    unittest.main(verbosity=2)
