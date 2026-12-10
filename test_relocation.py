import json
import shutil
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from http.server import ThreadingHTTPServer
from pathlib import Path
from threading import Event
from urllib.error import HTTPError

from blocks import Store
from demo import samples
from http_service import Capture, Handler, Reader, request
from relocation import RelocationManager


def local_server(backend):
    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    server.backend = backend
    thread = threading.Thread(target=server.serve_forever, kwargs={'poll_interval': .01}, daemon=True)
    thread.start()
    return server, thread, f'127.0.0.1:{server.server_port}'


class SlowCapabilities(Reader):
    def __init__(self, source, state, gate, entered):
        super().__init__(source, state)
        self.gate = gate
        self.entered = entered

    def capabilities(self, upgrade=False):
        self.entered.set()
        self.gate.wait(10)
        return {'formats': ['raw', 'zlib']}


class RelocationProtocolTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.old_volume = self.root / 'old-volume'
        self.new_volume = self.root / 'new-volume'
        self.old_db = self.old_volume / 'blocks.sqlite'
        self.new_db = self.new_volume / 'blocks.sqlite'
        self.old_volume.mkdir()
        self.manager = RelocationManager(self.old_db, self.new_db)
        self.store = self.manager.bootstrap()
        self.capture = Capture(self.store, [], self.manager)
        self.server, self.thread, self.address = local_server(self.capture)
        self.port = int(self.address.rsplit(':', 1)[1])

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)
        self.manager.close()
        self.temp.cleanup()

    def post(self, path, body, timeout=10):
        return request(self.address, path, body, timeout=timeout)

    def write(self, block_id, data=None):
        data = samples(int(block_id.split('-')[-1])) if data is None else data
        return self.post(f'/block/{block_id}', {'samples': data.hex()})

    def test_protocol_validation_idempotency_and_offline_volume(self):
        self.assertEqual(request(self.address, '/relocation'), {'phase': 'idle'})

        for bad_body in ({}, {'id': 1}, {'id': ''}, {'id': 'bad id'}, {'id': 'x' * 41}):
            with self.subTest(bad_body=bad_body):
                try:
                    self.post('/relocate', bad_body)
                except HTTPError as error:
                    self.assertEqual(error.code, 400)
                else:
                    raise AssertionError('invalid relocation request was accepted')

        first = self.post('/relocate', {'id': 'swap-001'})
        self.assertEqual(first, {'id': 'swap-001', 'phase': 'moving'})
        self.assertEqual(self.post('/relocate', {'id': 'swap-001'}), first)
        self.assertEqual(request(self.address, '/relocation'), first)

        try:
            self.post('/relocate', {'id': 'swap-002'})
        except HTTPError as error:
            self.assertEqual(error.code, 409)
            self.assertEqual(json.load(error)['error'], 'a different relocation ID has already been accepted')
        else:
            raise AssertionError('different relocation ID was accepted')

        # The new volume is offline and the service must not create its root.
        self.assertFalse(self.new_volume.exists())
        self.assertFalse(self.new_db.exists())

        receipt = self.write('load-1')
        self.assertEqual(receipt, {'generation': 0, 'codec': 'raw'})

        # Attach the new volume as an operator would, with no library present.
        self.new_volume.mkdir()
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            status = request(self.address, '/relocation')
            if status['phase'] == 'moved':
                break
            time.sleep(.01)
        self.assertEqual(status, {'id': 'swap-001', 'phase': 'moved'})
        self.assertEqual(self.post('/relocate', {'id': 'swap-001'}), status)
        self.assertTrue(self.new_db.is_file())

        recovered = Store(self.new_db)
        self.assertEqual(recovered.get_relocation(), {'id': 'swap-001', 'phase': 'moved'})
        self.assertEqual(recovered.fetch('load-1')['data'], self.store.fetch('load-1')['data'])
        self.assertEqual(recovered.status(), {'generation': 0, 'codec': 'raw'})

    def test_concurrent_load_while_new_volume_offline_is_fast(self):
        self.post('/relocate', {'id': 'load-swap'})
        ids = [f'fast-{worker:02d}-{index}' for worker in range(4) for index in range(16)]

        def one(block_id):
            started = time.perf_counter()
            receipt = self.write(block_id)
            elapsed = time.perf_counter() - started
            self.assertLess(elapsed, 2.0)
            return block_id, receipt, elapsed

        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(one, ids))

        # Two readers use the original capture address and read confirmed blocks.
        reader = Reader(self.address, self.root / 'reader-state', ready=True)
        rserver, rthread, raddress = local_server(reader)
        try:
            def read_one(block_id):
                started = time.perf_counter()
                result = request(raddress, f'/samples/{block_id}', timeout=2)
                elapsed = time.perf_counter() - started
                self.assertLess(elapsed, 2.0)
                return result, elapsed
            with ThreadPoolExecutor(max_workers=2) as pool:
                reads = list(pool.map(read_one, ids[:32]))
            self.assertEqual(len(reads), 32)
        finally:
            rserver.shutdown()
            rserver.server_close()
            rthread.join(timeout=2)

        self.assertFalse(self.new_volume.exists())
        self.assertEqual(len(results), 64)
        self.assertEqual(self.store.status()['generation'], 0)

    def test_delayed_reader_activation_crosses_old_volume_removal(self):
        # Establish raw -> zlib -> raw at generation 2 before relocation.
        self.write('alpha', samples(1))
        self.assertEqual(self.store.activate(0, 'zlib'),
                         {'generation': 1, 'codec': 'zlib'})
        self.write('zeta', samples(2))
        self.assertEqual(self.store.activate(1, 'raw'),
                         {'generation': 2, 'codec': 'raw'})

        gate = Event()
        entered = Event()
        slow_reader = SlowCapabilities(self.address, self.root / 'slow-reader', gate, entered)
        slow_server, slow_thread, slow_address = local_server(slow_reader)
        fast_reader = Reader(self.address, self.root / 'fast-reader', ready=True)
        fast_server, fast_thread, fast_address = local_server(fast_reader)
        self.capture.readers = [slow_address, fast_address]

        try:
            relocate = self.post('/relocate', {'id': 'cutover-swap'})
            self.assertEqual(relocate['phase'], 'moving')

            activation_result = []
            activation_error = []

            def activate():
                try:
                    activation_result.append(
                        self.post('/activate', {'codec': 'zlib', 'generation': 2}, timeout=10)
                    )
                except Exception as error:  # captured and asserted after release
                    activation_error.append(error)

            activator = threading.Thread(target=activate)
            activator.start()
            self.assertTrue(entered.wait(5))

            # New volume is attached while the capability reply is withheld.
            self.new_volume.mkdir()
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                status = request(self.address, '/relocation')
                if status['phase'] == 'moved':
                    break
                time.sleep(.01)
            self.assertEqual(status['phase'], 'moved')
            self.assertFalse(gate.is_set(), 'test gate must still withhold capability')

            # Writes and replays can continue before the delayed activation commits.
            self.write('during-move', samples(9))
            self.assertEqual(self.write('alpha', samples(1)),
                             {'generation': 0, 'codec': 'raw'})

            # Remove the old volume while the activation is still in flight.
            shutil.rmtree(self.old_volume)
            self.assertFalse(self.old_db.exists())

            gate.set()
            activator.join(timeout=10)
            self.assertFalse(activation_error, activation_error)
            self.assertEqual(activation_result, [{'generation': 3, 'codec': 'zlib'}])

            # Same-process retry and status remain available after old volume removal.
            self.assertEqual(
                self.post('/relocate', {'id': 'cutover-swap'}),
                {'id': 'cutover-swap', 'phase': 'moved'},
            )
            self.assertEqual(request(self.address, '/relocation'),
                             {'id': 'cutover-swap', 'phase': 'moved'})

            # A forced-style fresh process configuration recovers from new only.
            self.server.shutdown()
            self.server.server_close()
            self.thread.join(timeout=2)
            self.manager.close()

            recovery = RelocationManager(self.old_db, self.new_db)
            recovered_store = recovery.bootstrap()
            recovered_capture = Capture(recovered_store, [slow_address, fast_address], recovery)
            restart_server = ThreadingHTTPServer(('127.0.0.1', self.port), Handler)
            restart_server.backend = recovered_capture
            restart_thread = threading.Thread(
                target=restart_server.serve_forever, kwargs={'poll_interval': .01}, daemon=True
            )
            restart_thread.start()
            try:
                self.assertEqual(request(self.address, '/status'),
                                 {'generation': 3, 'codec': 'zlib'})
                alpha = request(self.address, '/block/alpha')
                self.assertEqual((alpha['generation'], alpha['codec']), (0, 'raw'))
                zeta = request(self.address, '/block/zeta')
                self.assertEqual((zeta['generation'], zeta['codec']), (1, 'zlib'))
                self.assertEqual(request(self.address, '/block/during-move')['generation'], 2)

                # Same content returns the original receipt; changed content conflicts.
                replay = request(self.address, '/block/alpha',
                                  {'samples': samples(1).hex()})
                self.assertEqual(replay, {'generation': 0, 'codec': 'raw'})
                try:
                    request(self.address, '/block/alpha', {'samples': samples(100).hex()})
                except HTTPError as error:
                    self.assertEqual(error.code, 409)
                else:
                    raise AssertionError('changed waveform was accepted')

                new_receipt = request(self.address, '/block/final-new',
                                      {'samples': samples(77).hex()})
                self.assertEqual(new_receipt, {'generation': 3, 'codec': 'zlib'})
                for reader_address in (slow_address, fast_address):
                    result = request(reader_address, '/samples/final-new', timeout=5)
                    self.assertEqual(bytes.fromhex(result['samples']), samples(77))
                    self.assertEqual(result['codec'], 'zlib')
            finally:
                restart_server.shutdown()
                restart_server.server_close()
                restart_thread.join(timeout=2)
                recovery.close()
        finally:
            gate.set()
            slow_server.shutdown()
            slow_server.server_close()
            slow_thread.join(timeout=2)
            fast_server.shutdown()
            fast_server.server_close()
            fast_thread.join(timeout=2)


if __name__ == '__main__':
    unittest.main()
