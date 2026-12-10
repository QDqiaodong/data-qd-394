import json
import tempfile
import threading
import unittest
from http.server import ThreadingHTTPServer
from pathlib import Path
from urllib.error import HTTPError

from blocks import (
    MAX_OPEN_REVIEWS,
    CapacityExceeded,
    Conflict,
    RollingStore,
)
from demo import samples
from http_service import Capture, Handler, request


def local_server(backend):
    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    server.backend = backend
    thread = threading.Thread(
        target=server.serve_forever, kwargs={'poll_interval': .01}, daemon=True
    )
    thread.start()
    return server, thread, f'127.0.0.1:{server.server_port}'


def http_error(call):
    try:
        call()
    except HTTPError as error:
        return error.code, json.loads(error.read().decode())
    raise AssertionError('expected an HTTP error')


class RollingStoreTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / 'rolling.sqlite'
        self.store = RollingStore(self.path, window_blocks=3, pool_blocks=4)

    def tearDown(self):
        self.temp.cleanup()

    def test_window_keeps_most_recent_w_in_confirmation_order(self):
        for index in range(5):
            self.store.capture(f'b{index}', samples(index))
        # Only the last W blocks remain readable through the normal endpoint.
        for gone in ('b0', 'b1'):
            with self.assertRaises(KeyError):
                self.store.fetch(gone)
        for present in ('b2', 'b3', 'b4'):
            self.assertEqual(self.store.fetch(present)['id'], present)

    def test_replay_keeps_receipt_and_order_but_changed_waveform_conflicts(self):
        first = self.store.capture('a', samples(1))
        self.store.capture('b', samples(2))
        self.store.capture('c', samples(3))
        self.assertEqual(self.store.capture('a', samples(1)), first)
        with self.assertRaises(Conflict):
            self.store.capture('a', samples(99))

    def test_capacity_counts_union_and_same_write_once(self):
        self.store.capture('a', samples(1))
        self.store.capture('b', samples(2))
        self.store.capture('c', samples(3))
        # Two reviews referencing the same three writes still cost three slots.
        self.store.open_review('r1', {'blocks': ['a', 'b']})
        self.store.open_review('r2', {'blocks': ['a', 'b', 'c']})
        self.store.capture('d', samples(4))  # evicts a, pinned by reviews: 4 slots
        with self.assertRaises(CapacityExceeded):
            self.store.capture('a', samples(40))  # a fifth distinct version
        # Rejected write changed nothing.
        with self.assertRaises(KeyError):
            self.store.fetch('a')
        self.assertEqual(self.store.close_review('r1'), {'closed': True})
        self.assertEqual(self.store.close_review('r2'), {'closed': True})
        # References released immediately: the reuse now fits and scrolls b out.
        self.store.capture('a', samples(40))
        with self.assertRaises(KeyError):
            self.store.fetch('b')
        self.assertEqual(self.store.fetch('a')['data'], samples(40).hex())

    def test_review_lifecycle_validation_and_idempotency(self):
        # W=3, C=4: a,b,c fill the window; the review pins a and b so writing
        # d (evicting a) leaves four retained versions (a,b,c,d).
        for block in ('a', 'b', 'c'):
            self.store.capture(block, samples(ord(block)))
        self.assertEqual(
            self.store.open_review('rev', {'blocks': ['a', 'b']}),
            {'blocks': ['a', 'b']},
        )
        self.store.capture('d', samples(10))
        # Identical retry returns the original list even after blocks leave.
        self.assertEqual(
            self.store.open_review('rev', {'blocks': ['a', 'b']}),
            {'blocks': ['a', 'b']},
        )
        # The frozen version remains readable while the ID left the window.
        with self.assertRaises(KeyError):
            self.store.fetch('a')
        self.assertEqual(self.store.review_fetch('rev', 'a')['data'],
                         samples(ord('a')).hex())
        with self.assertRaises(Conflict):
            self.store.open_review('rev', {'blocks': ['c']})
        for bad in ({}, {'blocks': []}, {'blocks': 'x'}, {'blocks': [1]},
                    {'blocks': ['a', 'a']}, {'blocks': ['bad id']}):
            with self.assertRaises(ValueError):
                self.store.open_review('bad', bad)
        with self.assertRaises(KeyError):
            self.store.open_review('missing', {'blocks': ['ghost']})
        with self.assertRaises(KeyError):
            self.store.review_fetch('rev', 'c')
        # Close is repeatable, frees the pinned a/b slots, and the review
        # number becomes reusable for a block currently in the window.
        self.assertEqual(self.store.close_review('rev'), {'closed': True})
        self.assertEqual(self.store.close_review('rev'), {'closed': True})
        with self.assertRaises(KeyError):
            self.store.review_fetch('rev', 'a')
        self.assertEqual(
            self.store.open_review('rev', {'blocks': ['d']}), {'blocks': ['d']}
        )

    def test_open_review_limit(self):
        for block in ('a', 'b', 'c'):
            self.store.capture(block, samples(ord(block)))
        for index in range(MAX_OPEN_REVIEWS):
            self.store.open_review(f'r{index}', {'blocks': ['a']})
        with self.assertRaises(Conflict):
            self.store.open_review('overflow', {'blocks': ['a']})
        self.store.close_review('r0')
        self.store.open_review('overflow', {'blocks': ['a']})

    def test_reopen_recovers_window_reviews_and_admission(self):
        self.store.capture('a', samples(1))
        self.store.capture('b', samples(2))
        self.store.capture('c', samples(3))
        self.store.open_review('keep', {'blocks': ['a', 'b']})
        self.store.capture('d', samples(4))  # a evicted but review-pinned
        with self.assertRaises(CapacityExceeded):
            self.store.capture('a', samples(40))

        reopened = RollingStore(self.path, window_blocks=3, pool_blocks=4)
        with self.assertRaises(CapacityExceeded):
            reopened.capture('a', samples(40))
        self.assertEqual(reopened.review_fetch('keep', 'a')['data'],
                         samples(1).hex())
        self.assertEqual(
            [reopened.fetch(block)['id'] for block in ('b', 'c', 'd')],
            ['b', 'c', 'd'],
        )
        with self.assertRaises(Conflict):
            RollingStore(self.path, window_blocks=2, pool_blocks=4)

    def test_export_ndjson_decodes_zlib_and_preserves_order(self):
        self.store.activate(0, 'zlib')
        self.store.capture('a', samples(1))
        self.store.capture('b', samples(2))
        self.store.activate(1, 'raw')
        self.store.capture('c', samples(3))
        self.store.open_review('snap', {'blocks': ['c', 'a', 'b']})
        payload = self.store.export_review('snap').decode('utf-8')
        rows = [json.loads(line) for line in payload.splitlines()]
        self.assertEqual([row['id'] for row in rows], ['c', 'a', 'b'])
        self.assertEqual(rows[0]['samples'], samples(3).hex())
        self.assertEqual(rows[1]['samples'], samples(1).hex())
        self.assertEqual([row['codec'] for row in rows], ['raw', 'zlib', 'zlib'])
        self.assertEqual([row['generation'] for row in rows], [2, 1, 1])
        for row in rows:
            self.assertEqual(set(row), {'id', 'samples', 'codec', 'generation'})


class RollingHttpTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / 'rolling.sqlite'
        # W=2, C=3: one spare slot beyond the window for a pinned eviction.
        self.store = RollingStore(self.path, window_blocks=2, pool_blocks=3)
        self.backend = Capture(self.store, [])
        self.server, self.thread, self.address = local_server(self.backend)

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)
        self.temp.cleanup()

    def post(self, path, body):
        return request(self.address, path, body)

    def test_status_and_507_409_404_400_http_mapping(self):
        self.assertEqual(request(self.address, '/status'),
                         {'generation': 0, 'codec': 'raw',
                          'window_blocks': 2, 'pool_blocks': 3})
        self.post('/block/a', {'samples': samples(1).hex()})
        self.post('/block/b', {'samples': samples(2).hex()})
        # Pinning both window blocks means each eviction keeps costing a slot;
        # the C-W=1 headroom holds one pinned eviction but not two.
        self.post('/review/r', {'blocks': ['a', 'b']})
        self.post('/block/c', {'samples': samples(3).hex()})  # evict a (pinned)
        code, _ = http_error(
            lambda: self.post('/block/d', {'samples': samples(4).hex()}))
        self.assertEqual(code, 507)
        # c is still in the window, so a changed waveform is a plain conflict.
        code, _ = http_error(
            lambda: self.post('/block/c', {'samples': samples(99).hex()}))
        self.assertEqual(code, 409)
        code, _ = http_error(lambda: request(self.address, '/block/a'))
        self.assertEqual(code, 404)
        code, _ = http_error(lambda: self.post('/review/bad', {'blocks': []}))
        self.assertEqual(code, 400)
        code, _ = http_error(lambda: request(self.address, '/export/ghost'))
        self.assertEqual(code, 404)

    def test_single_concurrent_export_and_delete_releases_slot(self):
        import urllib.request

        self.post('/block/a', {'samples': samples(1).hex()})
        self.post('/block/b', {'samples': samples(2).hex()})
        self.post('/review/r', {'blocks': ['a', 'b']})

        # Hold the single download slot exactly as a request whose success
        # headers were just sent would: the stream stays in progress until the
        # body finishes, and any concurrent export is rejected with 409.
        held = self.backend.begin_export('r')
        with self.assertRaises(Conflict):
            self.backend.begin_export('r')
        held.finish()

        # Once released, the endpoint serves the full frozen NDJSON in order.
        with urllib.request.urlopen(
                f'http://{self.address}/export/r') as response:
            rows = [json.loads(line) for line in response.read().decode().splitlines()]
        self.assertEqual([row['id'] for row in rows], ['a', 'b'])

        delete_request = urllib.request.Request(
            f'http://{self.address}/review/r', method='DELETE'
        )
        with urllib.request.urlopen(delete_request) as response:
            self.assertEqual(json.loads(response.read()), {'closed': True})


if __name__ == '__main__':
    unittest.main()
