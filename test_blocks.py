import hashlib
import tempfile
import unittest
import zlib
from pathlib import Path

from blocks import Conflict, Store, decode
from demo import main, samples
from http_service import Reader


class CaptureTests(unittest.TestCase):
    def test_routing_and_concurrent_captures(self):
        main()

    def test_format_and_receipts_persist_after_reopen(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'test.sqlite'
            old = Store(path)
            receipt = old.capture('a', samples(3))
            old.activate(0, 'zlib')
            store = Store(path)
            self.assertEqual(store.capture('a', samples(3)), receipt)
            self.assertEqual(store.capture('b', samples(3))['codec'], 'zlib')
            with self.assertRaises(Conflict):
                store.capture('a', samples(4))

    def test_restarted_reader_keeps_upgrade_marker(self):
        with tempfile.TemporaryDirectory() as temp:
            marker = Path(temp) / 'capabilities'
            Reader('localhost:8080', marker).capabilities(upgrade=True)
            self.assertEqual(Reader('localhost:8080', marker).capabilities(), {'formats': ['raw', 'zlib']})

    def test_decoder_rejects_trailing_and_oversized_output(self):
        raw = samples(7)
        checksum = hashlib.sha256(raw).hexdigest()
        for invalid in (zlib.compress(raw) + b'junk', zlib.compress(raw * 100), zlib.compress(raw)[:-1]):
            with self.assertRaisesRegex(ValueError, 'overlong|incomplete'):
                decode('zlib', invalid, len(raw), checksum)
        with self.assertRaisesRegex(ValueError, 'integrity'):
            decode('raw', samples(8), len(raw), checksum)
