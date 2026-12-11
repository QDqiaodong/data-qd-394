"""Unit and in-process HTTP tests for two-lane aligned capture."""

import hashlib
import json
import struct
import tempfile
import threading
import unittest
import zlib
from http.server import ThreadingHTTPServer
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from aligned import (
    MAX_LANE_BLOCKS,
    AlignedStore,
    parse_clock_config,
    parse_window_query,
    parse_window_body,
)
from blocks import CapacityExceeded, Conflict, Store, decode
from http_service import AlignedCapture, Capture, Handler


def packed(values):
    return b''.join(struct.pack('<h', value) for value in values)


def local_server(backend):
    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    server.backend = backend
    thread = threading.Thread(
        target=server.serve_forever, kwargs={'poll_interval': .01}, daemon=True
    )
    thread.start()
    return server, thread, f'127.0.0.1:{server.server_port}'


def http_call(address, method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    headers = {'Content-Type': 'application/json'} if data is not None else {}
    req = Request(f'http://{address}{path}', data=data, method=method, headers=headers)
    try:
        with urlopen(req, timeout=10) as response:
            return response.status, response.read()
    except HTTPError as error:
        return error.code, error.read()


def json_call(address, method, path, body=None):
    status, payload = http_call(address, method, path, body)
    return status, json.loads(payload.decode()) if payload else None


class WindowValidationTests(unittest.TestCase):
    def test_clock_config_rules(self):
        config = parse_clock_config({
            'a': [[0, 0], [100, -65536], [2**31 - 1, 65536]],
            'b': [[0, 12345]],
        })
        self.assertEqual(config['a'][0], (0, 0))
        self.assertEqual(config['b'], [(0, 12345)])

    def test_clock_config_rejects_bad_shapes_and_values(self):
        bad_bodies = [
            {},
            {'a': [[0, 0]]},
            {'a': [[0, 0]], 'b': [[0, 0]], 'c': []},
            {'a': [], 'b': [[0, 0]]},
            {'a': [[0, 0]] * 9, 'b': [[0, 0]]},
            {'a': [[1, 0]], 'b': [[0, 0]]},          # first start not zero
            {'a': [[0, 0], [0, 1]], 'b': [[0, 0]]},  # starts not strictly increasing
            {'a': [[0, 0], [2**31, 0]], 'b': [[0, 0]]},
            {'a': [[0, -65537]], 'b': [[0, 0]]},
            {'a': [[0, 65537]], 'b': [[0, 0]]},
            {'a': [[0, 1.5]], 'b': [[0, 0]]},
            {'a': [[0, True]], 'b': [[0, 0]]},
            {'a': [['0', 0]], 'b': [[0, 0]]},
            {'a': [[0]], 'b': [[0, 0]]},
            {'a': 'x', 'b': [[0, 0]]},
            'not-an-object',
        ]
        for body in bad_bodies:
            with self.assertRaises(ValueError, msg=body):
                parse_clock_config(body)
        # A legal two-segment configuration parses.
        config = parse_clock_config({'a': [[0, 0], [5, 1]], 'b': [[0, 0]]})
        self.assertEqual(config['a'], [(0, 0), (5, 1)])

    def test_window_body_and_query_rules(self):
        self.assertEqual(parse_window_body({'start': 0, 'count': 1}), (0, 1))
        self.assertEqual(
            parse_window_body({'start': 2**31 - 1 - 127, 'count': 128}),
            (2**31 - 1 - 127, 128),
        )
        self.assertEqual(parse_window_query('/aligned?start=10&count=3'), (10, 3))
        for bad in [
            {'start': -1, 'count': 1},
            {'start': 0, 'count': 0},
            {'start': 0, 'count': 129},
            {'start': 2**31 - 1, 'count': 2},
            {'start': 1.0, 'count': 1},
            {'start': True, 'count': 1},
            {'start': '1', 'count': 1},
            {'start': 1},
            {'start': 1, 'count': 1, 'extra': 2},
        ]:
            with self.assertRaises(ValueError, msg=bad):
                parse_window_body(bad)
        for query in [
            '/aligned',
            '/aligned?start=1',
            '/aligned?start=1&count=0',
            '/aligned?start=1&count=129',
            '/aligned?start=abc&count=1',
            '/aligned?start=1.5&count=1',
            '/aligned?start=1&count=1&count=2',
            '/aligned?start=1&count=1&x=2',
        ]:
            with self.assertRaises(ValueError, msg=query):
                parse_window_query(query)


class AlignedStoreTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / 'aligned.sqlite'
        self.store = AlignedStore(self.path)

    def tearDown(self):
        self.temp.cleanup()

    def test_plain_and_paired_captures_share_blocks_and_receipts(self):
        plain = packed([1, 2, 3, 4])
        receipt = self.store.capture('plain-1', plain)
        self.assertEqual(receipt, {'generation': 0, 'codec': 'raw'})
        self.assertEqual(self.store.fetch('plain-1')['data'], plain.hex())

        paired = packed([10, 20, 30, 40])
        receipt = self.store.capture_aligned('a0', paired, 'a', 0)
        self.assertEqual(receipt, {'generation': 0, 'codec': 'raw'})
        fetched = self.store.fetch('a0')
        self.assertEqual(fetched['data'], paired.hex())
        self.assertEqual(fetched['generation'], 0)
        self.assertEqual(fetched['codec'], 'raw')
        # The ordinary Store path reads the paired block too.
        self.assertEqual(Store(self.path).fetch('a0')['data'], paired.hex())

    def test_same_number_retry_requires_identical_wave_and_coordinates(self):
        wave_a = packed([10, 20, 30, 40])
        self.store.capture_aligned('a0', wave_a, 'a', 100)
        # Identical replay returns the original receipt.
        self.assertEqual(
            self.store.capture_aligned('a0', wave_a, 'a', 100),
            {'generation': 0, 'codec': 'raw'},
        )
        # Different waveform -> 409-class conflict.
        with self.assertRaises(Conflict):
            self.store.capture_aligned('a0', packed([1, 2, 3, 4]), 'a', 100)
        # Same waveform, different tick or lane -> conflict.
        with self.assertRaises(Conflict):
            self.store.capture_aligned('a0', wave_a, 'a', 101)
        with self.assertRaises(Conflict):
            self.store.capture_aligned('a0', wave_a, 'b', 100)
        # A plain block id cannot be upgraded into a paired one.
        self.store.capture('plain', packed([9]))  # odd? packed gives even; use 2 samples
        self.store.capture('plain2', packed([9, 8]))
        with self.assertRaises(Conflict):
            self.store.capture_aligned('plain2', packed([9, 8]), 'a', 0)

    def test_same_lane_interval_overlap_is_conflict(self):
        self.store.capture_aligned('a0', packed([1, 2, 3, 4]), 'a', 0)   # [0,3]
        self.store.capture_aligned('a1', packed([5, 6, 7, 8]), 'a', 4)  # [4,7] ok
        with self.assertRaises(Conflict):
            self.store.capture_aligned('a2', packed([9, 10, 11, 12]), 'a', 3)  # overlaps a0
        with self.assertRaises(Conflict):
            self.store.capture_aligned('a3', packed([9, 10, 11, 12]), 'a', 6)  # overlaps a1
        # The other lane may reuse the same coordinates.
        self.store.capture_aligned('b0', packed([1, 2, 3, 4]), 'b', 0)

    def test_invalid_fields_are_value_errors(self):
        wave = packed([1, 2])
        for lane, tick in [('c', 0), ('A', 0), (None, 0), (1, 0), ('a', -1),
                           ('a', 2**31), ('a', 1.0), ('a', True), ('a', '0')]:
            with self.assertRaises(ValueError):
                self.store.capture_aligned(f'x-{lane!r}-{tick!r}', wave, lane, tick)
        # An interval crossing the local space ceiling is invalid.
        big = bytes(4096)  # 2048 samples
        with self.assertRaises(ValueError):
            self.store.capture_aligned('edge', big, 'a', 2**31 - 1 - 100)

    def test_tick_block_cap_returns_capacity_exceeded(self):
        self.store.max_lane_blocks = 3
        for i in range(3):
            self.store.capture_aligned(f'a{i}', packed([i, i + 1]), 'a', i * 2)
        # Retries do not consume a new slot.
        self.store.capture_aligned('a0', packed([0, 1]), 'a', 0)
        with self.assertRaises(CapacityExceeded):
            self.store.capture_aligned('a4', packed([9, 9]), 'a', 6)
        # The cap constant is the contractual 8192.
        self.assertEqual(MAX_LANE_BLOCKS, 8192)

    def test_clock_state_machine_and_reserved_zero(self):
        cal1 = {'a': [[0, 0]], 'b': [[0, 0]]}
        self.assertEqual(self.store.put_clock('c1', cal1), {'clock': 'c1'})
        # Same number + same config retries.
        self.assertEqual(self.store.put_clock('c1', cal1), {'clock': 'c1'})
        # Changed config on the pending number conflicts.
        with self.assertRaises(Conflict):
            self.store.put_clock('c1', {'a': [[0, 1]], 'b': [[0, 0]]})
        # A new legal number replaces the pending candidate; c1 is retired and
        # its number reusable.
        cal2 = {'a': [[0, 0], [10, -1]], 'b': [[0, 0]]}
        self.assertEqual(self.store.put_clock('c2', cal2), {'clock': 'c2'})
        with self.assertRaises(KeyError):
            self.store.activate_clock('c1', {'start': 0, 'count': 1})
        self.assertEqual(self.store.put_clock('c1', cal1), {'clock': 'c1'})
        # Unknown candidate activation is 404-class.
        with self.assertRaises(KeyError):
            self.store.activate_clock('ghost', {'start': 0, 'count': 1})
        # The reserved starting clock replays its zero config and rejects change.
        self.assertEqual(self.store.put_clock('0', cal1), {'clock': '0'})
        with self.assertRaises(Conflict):
            self.store.put_clock('0', cal2)
        # Activating the current starting clock with a legal window succeeds.
        self.assertEqual(
            self.store.activate_clock('0', {'start': 0, 'count': 1}),
            {'clock': '0'},
        )

    def test_activate_gap_keeps_both_states_and_success_flips(self):
        # Two disjoint blocks per lane with a rollback boundary inside.
        a0 = packed([10, 20, 30, 40])
        a1 = packed([100, 101, 102, 103])
        b0 = packed([200, 201, 202, 203])
        b1 = packed([300, 301, 302, 303])
        self.store.capture_aligned('a0', a0, 'a', 0)
        self.store.capture_aligned('a1', a1, 'a', 4)
        self.store.capture_aligned('b0', b0, 'b', 0)
        self.store.capture_aligned('b1', b1, 'b', 4)
        cal = {'a': [[0, 0], [4, -1]], 'b': [[0, 0], [4, -2]]}
        self.store.put_clock('cand', cal)
        # Window far beyond the data -> gap; candidate and current stay.
        with self.assertRaises(Conflict) as caught:
            self.store.activate_clock('cand', {'start': 100, 'count': 2})
        self.assertEqual(str(caught.exception), 'gap')
        self.assertEqual(
            self.store.aligned_window('/aligned?start=0&count=1')['clock'], '0'
        )
        # The covered window activates the candidate.
        self.assertEqual(
            self.store.activate_clock('cand', {'start': 2, 'count': 4}),
            {'clock': 'cand'},
        )
        # Active number retried with any legal window replays success.
        self.assertEqual(
            self.store.activate_clock('cand', {'start': 0, 'count': 128}),
            {'clock': 'cand'},
        )
        window = self.store.aligned_window('/aligned?start=2&count=4')
        self.assertEqual(window['clock'], 'cand')
        self.assertEqual(
            bytes.fromhex(window['a']),
            packed([30, 100, 101, 102]),  # c=2 overlaps; later local t=4 wins at c=3
        )
        self.assertEqual(
            bytes.fromhex(window['b']),
            packed([300, 301, 302, 303]),  # -2 rollback pulls b1 to c=2
        )
        # A window with a missing public position is a gap on read too.
        with self.assertRaises(Conflict):
            self.store.aligned_window('/aligned?start=7&count=2')

    def test_alignment_decodes_zlib_blocks(self):
        self.store.activate(0, 'zlib')
        wave = packed([7, 8, 9, 10])
        receipt = self.store.capture_aligned('z-a0', wave, 'a', 0)
        self.assertEqual(receipt, {'generation': 1, 'codec': 'zlib'})
        self.store.capture_aligned('z-b0', packed([1, 2, 3, 4]), 'b', 0)
        self.store.put_clock('c', {'a': [[0, 0]], 'b': [[0, 0]]})
        self.store.activate_clock('c', {'start': 0, 'count': 4})
        window = self.store.aligned_window('/aligned?start=0&count=4')
        self.assertEqual(bytes.fromhex(window['a']), wave)
        # The stored block really is zlib and the original bytes are recovered.
        block = self.store.fetch('z-a0')
        self.assertEqual(block['codec'], 'zlib')
        self.assertTrue(zlib.decompress(bytes.fromhex(block['data'])))
        self.assertEqual(
            decode(block['codec'], bytes.fromhex(block['data']),
                   block['size'], block['checksum']),
            wave,
        )

    def test_reopen_preserves_blocks_pending_and_current_clock(self):
        wave = packed([11, 22, 33, 44])  # local t = 0..3
        self.store.capture_aligned('a0', wave, 'a', 0)
        self.store.capture_aligned('b0', packed([5, 6, 7, 8]), 'b', 0)
        # Activate a shifted current clock: segment boundary at t=2, offset -1
        # maps the four local samples onto public positions 0..2.
        active_cal = {'a': [[0, 0], [2, -1]], 'b': [[0, 0]]}
        self.store.put_clock('active-1', active_cal)
        self.store.activate_clock('active-1', {'start': 0, 'count': 3})
        # Register a distinct pending candidate after the current is active.
        pending_cal = {'a': [[0, 0]], 'b': [[0, 0]]}
        self.store.put_clock('pending-1', pending_cal)

        reopened = AlignedStore(self.path)
        self.assertEqual(reopened.fetch('a0')['data'], wave.hex())
        # The pending candidate survived: same config retries, changed config 409.
        self.assertEqual(
            reopened.put_clock('pending-1', pending_cal),
            {'clock': 'pending-1'},
        )
        with self.assertRaises(Conflict):
            reopened.put_clock('pending-1', {'a': [[0, 1]], 'b': [[0, 0]]})
        # The current clock survived and serves the same tie-broken mapping.
        window = reopened.aligned_window('/aligned?start=0&count=3')
        self.assertEqual(window['clock'], 'active-1')
        self.assertEqual(bytes.fromhex(window['a']), packed([11, 33, 44]))
        # The survived pending candidate can be activated after the restart.
        self.assertEqual(
            reopened.activate_clock('pending-1', {'start': 0, 'count': 4}),
            {'clock': 'pending-1'},
        )
        window = reopened.aligned_window('/aligned?start=0&count=4')
        self.assertEqual(window['clock'], 'pending-1')
        self.assertEqual(bytes.fromhex(window['a']), wave)


class AlignedHttpTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / 'aligned-http.sqlite'
        self.store = AlignedStore(self.path)
        self.server, self.thread, self.address = local_server(
            AlignedCapture(self.store, [])
        )

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)
        self.temp.cleanup()

    def test_paired_and_plain_posts_receipts_and_block_reads(self):
        wave = packed([1, 2, 3, 4])
        status, body = json_call(
            self.address, 'POST', '/block/a0',
            {'samples': wave.hex(), 'lane': 'a', 'tick': 0},
        )
        self.assertEqual(status, 200, body)
        self.assertEqual(body, {'generation': 0, 'codec': 'raw'})
        # Original request shape still works.
        status, body = json_call(
            self.address, 'POST', '/block/plain', {'samples': packed([9, 9]).hex()}
        )
        self.assertEqual(status, 200, body)
        self.assertEqual(body, {'generation': 0, 'codec': 'raw'})
        status, payload = http_call(self.address, 'GET', '/block/a0')
        self.assertEqual(status, 200)
        block = json.loads(payload)
        self.assertEqual(block['data'], wave.hex())
        self.assertEqual(block['generation'], 0)
        self.assertEqual(block['codec'], 'raw')
        self.assertEqual(block['size'], len(wave))
        self.assertEqual(block['checksum'], hashlib.sha256(wave).hexdigest())

    def test_http_status_mapping(self):
        wave = packed([1, 2, 3, 4])
        # Invalid fields -> 400.
        status, body = json_call(
            self.address, 'POST', '/block/bad',
            {'samples': wave.hex(), 'lane': 'c', 'tick': 0},
        )
        self.assertEqual(status, 400)
        self.assertIn('error', body)
        # Missing one coordinate -> 400.
        status, _ = json_call(
            self.address, 'POST', '/block/bad2',
            {'samples': wave.hex(), 'lane': 'a'},
        )
        self.assertEqual(status, 400)
        # Overlap -> 409.
        json_call(self.address, 'POST', '/block/a0',
                  {'samples': wave.hex(), 'lane': 'a', 'tick': 0})
        status, body = json_call(
            self.address, 'POST', '/block/a1',
            {'samples': wave.hex(), 'lane': 'a', 'tick': 1},
        )
        self.assertEqual(status, 409)
        # Clock validation -> 400.
        status, body = json_call(self.address, 'PUT', '/clock/c1',
                                {'a': [[1, 0]], 'b': [[0, 0]]})
        self.assertEqual(status, 400, body)
        # Unknown candidate activation -> 404.
        status, body = json_call(self.address, 'POST', '/clock/ghost/activate',
                                 {'start': 0, 'count': 1})
        self.assertEqual(status, 404, body)

    def test_full_clock_and_aligned_flow_over_http(self):
        a0 = packed([10, 20, 30, 40])
        a1 = packed([100, 101, 102, 103])
        b0 = packed([200, 201, 202, 203])
        b1 = packed([300, 301, 302, 303])
        for bid, wave, lane, tick in [
            ('a0', a0, 'a', 0), ('a1', a1, 'a', 4),
            ('b0', b0, 'b', 0), ('b1', b1, 'b', 4),
        ]:
            status, body = json_call(
                self.address, 'POST', f'/block/{bid}',
                {'samples': wave.hex(), 'lane': lane, 'tick': tick},
            )
            self.assertEqual(status, 200, (bid, body))

        cal = {'a': [[0, 0], [4, -1]], 'b': [[0, 0], [4, -2]]}
        status, body = json_call(self.address, 'PUT', '/clock/cand', cal)
        self.assertEqual(status, 200, body)
        self.assertEqual(body, {'clock': 'cand'})
        status, body = json_call(self.address, 'PUT', '/clock/cand', cal)
        self.assertEqual(status, 200, body)
        # Gap activation -> 409 {"error":"gap"}.
        status, body = json_call(
            self.address, 'POST', '/clock/cand/activate', {'start': 100, 'count': 2}
        )
        self.assertEqual((status, body), (409, {'error': 'gap'}))
        # Valid activation.
        status, body = json_call(
            self.address, 'POST', '/clock/cand/activate', {'start': 2, 'count': 4}
        )
        self.assertEqual((status, body), (200, {'clock': 'cand'}))
        # Idempotent activation of the active number.
        status, body = json_call(
            self.address, 'POST', '/clock/cand/activate', {'start': 0, 'count': 1}
        )
        self.assertEqual((status, body), (200, {'clock': 'cand'}))
        # Aligned read with invalid query -> 400.
        status, body = json_call(self.address, 'GET', '/aligned?start=0&count=0')
        self.assertEqual(status, 400)
        status, payload = http_call(self.address, 'GET', '/aligned?start=2&count=4')
        self.assertEqual(status, 200)
        window = json.loads(payload)
        self.assertEqual(set(window), {'clock', 'a', 'b'})
        self.assertEqual(window['clock'], 'cand')
        self.assertEqual(bytes.fromhex(window['a']), packed([30, 100, 101, 102]))
        self.assertEqual(bytes.fromhex(window['b']), packed([300, 301, 302, 303]))
        # Gap read under the active clock -> 409 gap.
        status, body = json_call(self.address, 'GET', '/aligned?start=7&count=2')
        self.assertEqual((status, body), (409, {'error': 'gap'}))


class PlainDeploymentRoutesTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / 'plain.sqlite'
        self.store = Store(self.path)
        self.server, self.thread, self.address = local_server(Capture(self.store, []))

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)
        self.temp.cleanup()

    def test_clock_and_aligned_routes_absent_and_lane_fields_rejected(self):
        status, _ = json_call(self.address, 'GET', '/aligned?start=0&count=1')
        self.assertEqual(status, 404)
        status, _ = json_call(
            self.address, 'PUT', '/clock/c1', {'a': [[0, 0]], 'b': [[0, 0]]}
        )
        self.assertEqual(status, 404)
        status, body = json_call(
            self.address, 'POST', '/block/x',
            {'samples': packed([1, 2]).hex(), 'lane': 'a', 'tick': 0},
        )
        self.assertEqual(status, 400, body)
        # Plain request still succeeds.
        status, body = json_call(
            self.address, 'POST', '/block/x', {'samples': packed([1, 2]).hex()}
        )
        self.assertEqual(status, 200, body)


if __name__ == '__main__':
    unittest.main(verbosity=2)
