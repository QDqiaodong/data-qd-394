import json
import os
import tempfile
import threading
import unittest
from http.server import ThreadingHTTPServer
from pathlib import Path
from urllib.error import HTTPError

from blocks import CapacityExceeded, Conflict, decode
from demo import samples
from http_service import Capture, Handler, request
import redundancy
from redundancy import RedundancyUnavailable, ReplicaStore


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


class ReplicaStoreTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.control_dir = self.root / 'control'
        self.control_dir.mkdir()
        self.db = self.control_dir / 'control.sqlite'
        self.volumes = [self.root / name for name in ('A', 'B', 'C')]
        for volume in self.volumes:
            volume.mkdir()

    def tearDown(self):
        for volume in self.volumes:
            try:
                volume.chmod(0o755)
            except OSError:
                pass
        self.temp.cleanup()

    def store(self):
        return ReplicaStore(self.db, [str(path) for path in self.volumes])

    def test_receipts_replay_conflict_and_unknown_read(self):
        store = self.store()
        waveform = samples(3)
        receipt = store.capture('alpha', waveform)
        self.assertEqual(receipt, {'generation': 0, 'codec': 'raw'})
        self.assertEqual(store.capture('alpha', waveform), receipt)
        with self.assertRaises(Conflict):
            store.capture('alpha', samples(4))

        block = store.fetch('alpha')
        self.assertEqual(set(block), {'generation', 'codec', 'data', 'size', 'checksum'})
        self.assertEqual(block['generation'], 0)
        self.assertEqual(block['codec'], 'raw')
        decode(block['codec'], bytes.fromhex(block['data']), block['size'], block['checksum'])

        with self.assertRaises(KeyError):
            store.fetch('missing')

        # The cyclic first pair for sequence zero is A and B.
        self.assertTrue((self.volumes[0] / 'alpha.wave').is_file())
        self.assertTrue((self.volumes[1] / 'alpha.wave').is_file())
        self.assertFalse((self.volumes[2] / 'alpha.wave').exists())
        self.assertEqual(store.redundancy_status(), {'protected': True})

    def test_config_is_persisted_and_mismatch_rejected(self):
        self.store().close()
        reopened = self.store()
        self.assertEqual(reopened.redundancy_status(), {'protected': True})
        with self.assertRaises(Conflict):
            ReplicaStore(self.db, [
                str(self.volumes[0]), str(self.volumes[1]), str(self.root / 'D')
            ])

    def test_cap_is_1024_distinct_ids(self):
        original_limit = redundancy.MAX_REPLICA_BLOCKS
        redundancy.MAX_REPLICA_BLOCKS = 2
        try:
            store = ReplicaStore(self.control_dir / 'cap.sqlite',
                                 [str(path) for path in self.volumes])
            first = store.capture('one', b'\x01\x00')
            store.capture('two', b'\x02\x00')
            with self.assertRaises(CapacityExceeded):
                store.capture('three', b'\x03\x00')
            # A replay of an already confirmed ID is not a new distinct number.
            self.assertEqual(store.capture('one', b'\x01\x00'), first)
        finally:
            redundancy.MAX_REPLICA_BLOCKS = original_limit

    def test_degraded_confirmation_restart_and_repair_flow(self):
        store = self.store()
        old_wave = samples(1)
        store.capture('old', old_wave)

        a_off = self.root / 'A-moved'
        os.rename(self.volumes[0], a_off)
        self.volumes[2].chmod(0o555)  # C is attached but read-only.

        # Reopening with the same configuration must not recreate A.
        degraded = self.store()
        self.assertFalse(self.volumes[0].exists())
        self.assertEqual(degraded.redundancy_status(), {'protected': False})

        b_wave = samples(2)
        b_receipt = degraded.capture('b', b_wave)
        self.assertEqual(b_receipt, {'generation': 0, 'codec': 'raw'})
        self.assertEqual(degraded.fetch('b')['data'], b_wave.hex())
        # Sequence one prefers B/C; only B can publish in this failure state.
        self.assertTrue((self.volumes[1] / 'b.wave').is_file())
        self.assertFalse((self.volumes[2] / 'b.wave').exists())

        # Pulling the sole B copy makes the confirmed block temporarily 503.
        b_off = self.root / 'B-moved'
        os.rename(self.volumes[1], b_off)
        with self.assertRaises(RedundancyUnavailable):
            degraded.fetch('b')
        os.rename(b_off, self.volumes[1])
        self.assertEqual(degraded.fetch('b')['data'], b_wave.hex())

        # Repair cannot run while A is absent and C is read-only.
        with self.assertRaises(RedundancyUnavailable):
            degraded.repair_redundancy()

        # Restore both volumes and reopen; b still has only one replica.
        os.rename(a_off, self.volumes[0])
        self.volumes[2].chmod(0o755)
        recovered = self.store()
        self.assertEqual(recovered.fetch('b')['data'], b_wave.hex())
        self.assertEqual(recovered.redundancy_status(), {'protected': False})
        self.assertEqual(recovered.repair_redundancy(), {'protected': True})
        self.assertEqual(recovered.repair_redundancy(), {'protected': True})
        self.assertEqual(recovered.redundancy_status(), {'protected': True})

        # Any one volume can now be cold-pulled without losing a block.
        for index in range(3):
            moved = self.root / f'pull-{index}'
            os.rename(self.volumes[index], moved)
            try:
                cold = self.store()
                self.assertEqual(cold.fetch('old')['data'], old_wave.hex())
                self.assertEqual(cold.fetch('b')['data'], b_wave.hex())
            finally:
                os.rename(moved, self.volumes[index])

    def test_all_volumes_unwritable_rejects_new_block(self):
        store = self.store()
        for volume in self.volumes:
            volume.chmod(0o555)
        with self.assertRaises(RedundancyUnavailable):
            store.capture('doomed', samples(9))


class ReplicaHttpTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.db = self.root / 'control.sqlite'
        self.volumes = [self.root / name for name in ('A', 'B', 'C')]
        for volume in self.volumes:
            volume.mkdir()
        self.store = ReplicaStore(self.db, [str(path) for path in self.volumes])
        self.server, self.thread, self.address = local_server(Capture(self.store, []))

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)
        for volume in self.volumes:
            try:
                volume.chmod(0o755)
            except OSError:
                pass
        self.temp.cleanup()

    def test_http_redundancy_protocol_and_status_codes(self):
        wave = samples(7)
        receipt = request(self.address, '/block/http-a', {'samples': wave.hex()})
        self.assertEqual(receipt, {'generation': 0, 'codec': 'raw'})
        self.assertEqual(request(self.address, '/redundancy'), {'protected': True})
        self.assertEqual(request(self.address, '/redundancy/repair', {}), {'protected': True})

        self.assertEqual(request(self.address, '/block/http-a')['data'], wave.hex())
        self.assertEqual(request(
            self.address, '/block/http-a', {'samples': wave.hex()}
        ), receipt)

        code, body = http_error(lambda: request(
            self.address, '/block/http-a', {'samples': samples(8).hex()}
        ))
        self.assertEqual(code, 409, body)

        code, _ = http_error(lambda: request(self.address, '/block/unknown'))
        self.assertEqual(code, 404)

        self.volumes[2].chmod(0o555)
        code, body = http_error(lambda: request(
            self.address, '/redundancy/repair', {}
        ))
        self.assertEqual(code, 503, body)

        for volume in self.volumes:
            volume.chmod(0o555)
        code, body = http_error(lambda: request(
            self.address, '/block/new-when-all-ro', {'samples': samples(10).hex()}
        ))
        self.assertEqual(code, 503, body)


if __name__ == '__main__':
    unittest.main()
