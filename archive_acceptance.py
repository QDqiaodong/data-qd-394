#!/usr/bin/env python3
"""End-to-end operational acceptance for the archive handoff feature.

The sequence is the contractual field scenario, driven with real subprocesses
and TCP sockets:

  * N=2 capture against a gate-controlled archive that durably stores ``a`` but
    withholds its PUT response; ``b`` then archives inside two seconds while
    ``a`` stays local.
  * SIGKILL both ends, restart the capture with the same configuration while
    the archive is disconnected: the reader still reads ``a``, ``b`` returns
    503, both retries return their original receipts, a new ``c`` succeeds and
    the next new id ``d`` gets 507.
  * Restore the archive on the same durable library and verify a/b/c waveforms
    and write generations plus the archive protocol rules (400/409/idempotent).
  * Seed an archive ``conflict`` with different content; the station's own
    ``conflict`` stays readable and keeps occupying its slot.
  * While ``conflict`` pins one of the two slots, store 640 distinct 4096-byte
    incompressible raw blocks, checking the capture data directory total after
    every successful receipt stays at or below 2 MiB; verify every archive read
    and every station retry receipt (and reader read).

    python3 -B archive_acceptance.py
"""

from __future__ import annotations

import argparse
import hashlib
import json
import socket
import sqlite3
import struct
import subprocess
import sys
import tempfile
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

PROJECT = Path(__file__).resolve().parent
sys.path.insert(0, str(PROJECT))

from blocks import decode  # noqa: E402

PENDING_N = 2
BATCH_COUNT = 640
SAMPLE_BYTES = 4096
DISK_BUDGET = 2 * 1024 * 1024
TWO_SECONDS = 2.0
RECEIPT_RAW_0 = {'generation': 0, 'codec': 'raw'}


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


def wave(sequence: int) -> bytes:
    """Deterministic structured 4,096-byte little-endian signed-16 waveform."""
    base = struct.pack('<hh', sequence & 0x7FFF, -(sequence & 0x7FFF))
    filler = struct.pack('<HH', (sequence * 7) & 0xFFFF, (sequence * 13) & 0xFFFF)
    out = bytearray()
    while len(out) < SAMPLE_BYTES:
        out += base + filler
    return bytes(out[:SAMPLE_BYTES])


def incompressible(seed: int) -> bytes:
    """Deterministic high-entropy 4,096-byte raw waveform (xorshift32)."""
    state = seed & 0xFFFFFFFF
    out = bytearray()
    while len(out) < SAMPLE_BYTES:
        state ^= (state << 13) & 0xFFFFFFFF
        state ^= state >> 17
        state ^= (state << 5) & 0xFFFFFFFF
        state &= 0xFFFFFFFF
        out += struct.pack('<I', state)
    return bytes(out[:SAMPLE_BYTES])


def block_object(data: bytes, generation: int = 0, codec: str = 'raw') -> dict:
    import zlib
    encoded = zlib.compress(data) if codec == 'zlib' else data
    return {
        'generation': generation,
        'codec': codec,
        'data': encoded.hex(),
        'size': len(data),
        'checksum': hashlib.sha256(data).hexdigest(),
    }


class HttpClient:
    def __init__(self, address: str):
        self.address = address

    def request(self, method: str, path: str, body=None, timeout: float = 10.0):
        data = json.dumps(body).encode() if body is not None else None
        req = Request(
            f'http://{self.address}{path}', data=data, method=method,
            headers={'Content-Type': 'application/json'},
        )
        try:
            with urlopen(req, timeout=timeout) as response:
                payload = response.read()
                return response.status, json.loads(payload) if payload else None
        except HTTPError as error:
            raw = error.read()
            try:
                parsed = json.loads(raw) if raw else None
            except ValueError:
                parsed = {'error': raw.decode(errors='replace')}
            return error.code, parsed

    def get(self, path, timeout=10.0):
        return self.request('GET', path, timeout=timeout)

    def post(self, path, body, timeout=10.0):
        return self.request('POST', path, body, timeout=timeout)

    def put(self, path, body, timeout=10.0):
        return self.request('PUT', path, body, timeout=timeout)


def run_gate_archive(args) -> int:
    """Archive subprocess that stores the gated id then withholds its reply."""
    from http.server import ThreadingHTTPServer
    from http_service import ArchiveServerBackend, Handler

    hold = Path(args.hold)
    entered = Path(args.entered)

    class GateArchiveBackend(ArchiveServerBackend):
        def put_archive(self, block_id, body):
            # Durable commit happens inside library.put before the gate waits,
            # exactly matching "archived on disk but no proof reaches capture".
            result = self.library.put(block_id, body)
            if block_id == args.gate_id and hold.exists():
                entered.touch()
                deadline = time.time() + 600
                while hold.exists() and time.time() < deadline:
                    time.sleep(0.01)
            return result

    backend = GateArchiveBackend(args.db)
    server = ThreadingHTTPServer(('127.0.0.1', args.port), Handler)
    server.backend = backend
    print(f'gate archive listening on 127.0.0.1:{args.port} gate={args.gate_id}', flush=True)
    server.serve_forever()
    return 0


class Acceptance:
    def __init__(self):
        self.run_dir = Path(tempfile.mkdtemp(prefix='wave-archive-accept-'))
        self.capture_data = self.run_dir / 'capture-data'
        self.archive_data = self.run_dir / 'archive-data'
        self.capture_data.mkdir()
        self.archive_data.mkdir()
        self.cap_db = self.capture_data / 'blocks.sqlite'
        self.arch_db = self.archive_data / 'archive.sqlite'
        self.capture_port = free_port()
        self.archive_port = free_port()
        self.reader_port = free_port()
        self.cap_address = f'127.0.0.1:{self.capture_port}'
        self.arch_address = f'127.0.0.1:{self.archive_port}'
        self.arch_url = f'http://{self.arch_address}'
        self.reader_address = f'127.0.0.1:{self.reader_port}'
        self.cap = HttpClient(self.cap_address)
        self.arch = HttpClient(self.arch_address)
        self.reader = HttpClient(self.reader_address)
        self.hold_file = self.run_dir / 'a-hold'
        self.entered_file = self.run_dir / 'a-entered'
        self.processes: list[subprocess.Popen] = []
        self.capture_logs: list[Path] = []

    def log(self, message: str):
        print(f'[accept] {message}', flush=True)

    # ------------------------------------------------------------- processes

    def _spawn(self, command: list[str], log_name: str) -> subprocess.Popen:
        log_path = self.run_dir / log_name
        log = open(log_path, 'wb')
        process = subprocess.Popen(
            command, cwd=str(PROJECT), stdout=log, stderr=subprocess.STDOUT
        )
        self.processes.append(process)
        return process

    def _wait_http(self, client: HttpClient, path: str = '/status', timeout: float = 20.0):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            try:
                status, body = client.get(path, timeout=2.0)
                if status == 200:
                    return body
                last = (status, body)
            except Exception as error:
                last = repr(error)
            time.sleep(0.025)
        raise RuntimeError(f'service {client.address}{path} not ready: {last!r}')

    def start_gate_archive(self) -> subprocess.Popen:
        # Arm the gate before the first gated PUT can arrive.
        self.hold_file.touch()
        process = self._spawn(
            [
                sys.executable, '-B', str(Path(__file__).resolve()), 'gate-archive',
                '--db', str(self.arch_db),
                '--bind', '127.0.0.1', '--port', str(self.archive_port),
                '--gate-id', 'a',
                '--hold', str(self.hold_file),
                '--entered', str(self.entered_file),
            ],
            'gate-archive.log',
        )
        self._wait_http(self.arch, '/status')
        self.log(f'gate archive ready at {self.arch_address} (a response gated)')
        return process

    def start_archive_plain(self, tag: str) -> subprocess.Popen:
        process = self._spawn(
            [
                sys.executable, '-B', str(PROJECT / 'http_service.py'), 'archive',
                '--db', str(self.arch_db),
                '--bind', '127.0.0.1', '--port', str(self.archive_port),
            ],
            f'archive-{tag}.log',
        )
        self._wait_http(self.arch, '/status')
        self.log(f'plain archive [{tag}] ready at {self.arch_address} using {self.arch_db}')
        return process

    def start_reader(self) -> subprocess.Popen:
        process = self._spawn(
            [
                sys.executable, '-B', str(PROJECT / 'http_service.py'), 'reader',
                '--source', self.cap_address,
                '--state', str(self.run_dir / 'reader-capability'),
                '--ready', '--bind', '127.0.0.1', '--port', str(self.reader_port),
            ],
            'reader.log',
        )
        self._wait_http(self.reader, '/capabilities')
        self.log(f'reader ready at {self.reader_address}')
        return process

    def start_capture(self, tag: str) -> subprocess.Popen:
        log_path = self.run_dir / f'capture-{tag}.log'
        self.capture_logs.append(log_path)
        process = self._spawn(
            [
                sys.executable, '-B', str(PROJECT / 'http_service.py'), 'capture',
                '--db', str(self.cap_db),
                '--archive', self.arch_url,
                '--pending-blocks', str(PENDING_N),
                '--bind', '127.0.0.1', '--port', str(self.capture_port),
            ],
            f'capture-{tag}.log',
        )
        status = self._wait_http(self.cap, '/status')
        assert status.get('pending_blocks') == PENDING_N, status
        assert status.get('archive_url') == self.arch_url, status
        self.log(f'capture [{tag}] ready at {self.cap_address} N={PENDING_N}')
        return process

    def kill(self, process: subprocess.Popen):
        self.log(f'forcing SIGKILL pid={process.pid}')
        process.kill()
        process.wait(timeout=10)
        try:
            self.processes.remove(process)
        except ValueError:
            pass

    def stop(self, process: subprocess.Popen):
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
        try:
            self.processes.remove(process)
        except ValueError:
            pass

    # ------------------------------------------------------------- helpers

    def wait_file(self, path: Path, timeout: float = 20.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if path.exists():
                return
            time.sleep(0.01)
        raise AssertionError(f'expected file {path} to appear')

    def wait_state(self, block_id: str, state: str, timeout: float = 20.0):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            status, body = self.cap.get(f'/archive-status/{block_id}', timeout=3)
            last = (status, body)
            if status == 200 and body == {'state': state}:
                return
            time.sleep(0.005)
        raise AssertionError(f'{block_id} never became {state}: last={last!r}')

    def wait_log_contains(self, name: str, needle: str, timeout: float = 15.0):
        path = self.run_dir / name
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if path.exists() and needle in path.read_text(errors='replace'):
                return
            time.sleep(0.1)
        raise AssertionError(f'log {name} never contained {needle!r}')

    def disk_total(self) -> int:
        return sum(
            entry.stat().st_size
            for entry in self.capture_data.iterdir()
            if entry.is_file()
        )

    @staticmethod
    def decoded_hex(obj: dict) -> str:
        raw = decode(obj['codec'], bytes.fromhex(obj['data']), obj['size'], obj['checksum'])
        return raw.hex()

    def assert_block_on_archive(self, block_id: str, data: bytes,
                                generation: int = 0, codec: str = 'raw'):
        status, obj = self.arch.get(f'/archive/{block_id}')
        assert status == 200, (block_id, status, obj)
        assert self.decoded_hex(obj) == data.hex(), f'archive waveform mismatch for {block_id}'
        assert (obj['generation'], obj['codec']) == (generation, codec), (block_id, obj)
        return obj

    def assert_capture_block(self, block_id: str, data: bytes,
                              generation: int = 0, codec: str = 'raw'):
        status, obj = self.cap.get(f'/block/{block_id}')
        assert status == 200, (block_id, status, obj)
        assert self.decoded_hex(obj) == data.hex(), f'capture waveform mismatch for {block_id}'
        assert (obj['generation'], obj['codec']) == (generation, codec), (block_id, obj)

    def assert_reader_block(self, block_id: str, data: bytes,
                            generation: int = 0, codec: str = 'raw'):
        status, obj = self.reader.get(f'/samples/{block_id}', timeout=8)
        assert status == 200, (f'reader {block_id}', status, obj)
        assert obj['samples'] == data.hex(), f'reader waveform mismatch for {block_id}'
        assert (obj['generation'], obj['codec']) == (generation, codec), (block_id, obj)

    # ------------------------------------------------------------- scenario

    def run(self) -> int:
        self.log(f'run directory: {self.run_dir}')
        gate = self.start_gate_archive()
        reader = self.start_reader()
        capture1 = self.start_capture('1')

        # 1. Confirm a while its archive response is withheld after durable put.
        wa, wb, wc = wave(1), wave(2), wave(3)
        status, receipt_a = self.cap.post('/block/a', {'samples': wa.hex()})
        assert status == 200 and receipt_a == RECEIPT_RAW_0, (status, receipt_a)
        self.wait_file(self.entered_file)
        # The archive has durably stored a even though capture has no proof.
        self.assert_block_on_archive('a', wa)
        status, body = self.cap.get('/archive-status/a')
        assert (status, body) == (200, {'state': 'local'}), (status, body)
        self.log('a confirmed and durable in the gated archive; capture still local')

        # 2. Confirm b normally; it must turn archived within 2s of receipt.
        t_receipt_done = time.perf_counter()
        status, receipt_b = self.cap.post('/block/b', {'samples': wb.hex()})
        assert status == 200 and receipt_b == RECEIPT_RAW_0, (status, receipt_b)
        self.wait_state('b', 'archived', timeout=TWO_SECONDS)
        turnaround = time.perf_counter() - t_receipt_done
        assert turnaround <= TWO_SECONDS, f'b archived after {turnaround:.3f}s'
        # At that instant a is still local.
        status, body = self.cap.get('/archive-status/a')
        assert body == {'state': 'local'}, (status, body)
        self.log(f'b archived within {turnaround:.3f}s while a remains local')

        # b is fully readable through capture and the original reader.
        self.assert_capture_block('b', wb)
        self.assert_reader_block('b', wb)

        # 3. Force-kill both ends while a's block is still blocked.
        self.kill(capture1)
        self.kill(gate)
        self.log('both capture and gated archive SIGKILLed with a unresolved')

        # 4. Reopen capture with the identical configuration, archive disconnected.
        capture2 = self.start_capture('2')

        # Local a keeps delivering through capture and the reader.
        self.assert_capture_block('a', wa)
        self.assert_reader_block('a', wa)
        # Archived b must be served from the archive; with it gone -> 503.
        status, body = self.cap.get('/block/b', timeout=8)
        assert status == 503, ('capture /block/b', status, body)
        status, body = self.reader.get('/samples/b', timeout=8)
        assert status == 503, ('reader /samples/b', status, body)
        # Unknown numbers remain 404 on both read surfaces.
        status, _ = self.cap.get('/block/never-existed', timeout=5)
        assert status == 404, status
        status, _ = self.reader.get('/samples/never-existed', timeout=5)
        assert status == 404, status
        # Same-wave retries still return the original receipts; changed waves 409.
        for bid, data in (('a', wa), ('b', wb)):
            status, receipt = self.cap.post(f'/block/{bid}', {'samples': data.hex()})
            assert status == 200 and receipt == RECEIPT_RAW_0, (bid, status, receipt)
        for bid, other in (('a', wave(999)), ('b', wave(998))):
            status, body = self.cap.post(f'/block/{bid}', {'samples': other.hex()})
            assert status == 409, (bid, status, body)
        self.log('offline restart: a readable, b 503, receipts and conflicts preserved')

        # 5. One new id fits the freed b slot; the next hits N=2 full -> 507.
        status, receipt_c = self.cap.post('/block/c', {'samples': wc.hex()})
        assert status == 200 and receipt_c == RECEIPT_RAW_0, (status, receipt_c)
        status, body = self.cap.get('/archive-status/c')
        assert body == {'state': 'local'}, (status, body)
        wd = wave(4)
        status, body = self.cap.post('/block/d', {'samples': wd.hex()})
        assert status == 507, ('d', status, body)
        status, _ = self.cap.get('/archive-status/d')
        assert status == 404, 'rejected d must not exist'
        status, receipt_c_retry = self.cap.post('/block/c', {'samples': wc.hex()})
        assert status == 200 and receipt_c_retry == RECEIPT_RAW_0
        # Persisted state across the forced restart: b released, a/c occupy slots.
        self.wait_state('b', 'archived', timeout=3)
        status, body = self.cap.get('/archive-status/a')
        assert body == {'state': 'local'}
        status, body = self.cap.get('/archive-status/c')
        assert body == {'state': 'local'}
        self.log('offline admission: c accepted, d 507 and not stored; b stayed released')

        # 6. Restore the archive on the same durable library and reconcile.
        archive1 = self.start_archive_plain('1')
        self.wait_state('a', 'archived', timeout=20)
        self.wait_state('c', 'archived', timeout=20)
        self.wait_state('b', 'archived', timeout=5)
        for bid, data in (('a', wa), ('b', wb), ('c', wc)):
            self.assert_block_on_archive(bid, data)
            self.assert_capture_block(bid, data)
            self.assert_reader_block(bid, data)
            status, receipt = self.cap.post(f'/block/{bid}', {'samples': data.hex()})
            assert status == 200 and receipt == RECEIPT_RAW_0, (bid, status, receipt)
        self.log('archive restored: a/b/c durable waveforms, generations and receipts verified')

        # 7. Archive protocol contract: validation, idempotency, 409, 404.
        status, good_a = self.arch.get('/archive/a')
        assert status == 200
        status, again = self.arch.put('/archive/a', good_a)
        assert status == 200 and again == good_a, (status, again)
        status, body = self.arch.put('/archive/a', block_object(wave(500)))
        assert status == 409, (status, body)
        for bad in (
            {**good_a, 'checksum': '0' * 64},
            {**good_a, 'size': good_a['size'] - 2},
            {**good_a, 'data': 'not-hex'},
            {},
            block_object(wave(1)) | {'codec': 'bogus'},
        ):
            status, body = self.arch.put('/archive/proto-bad', bad)
            assert status == 400, (bad, status, body)
        status, body = self.arch.get('/archive/unknown-id')
        assert status == 404, (status, body)
        proto = block_object(wave(600))
        status, body = self.arch.put('/archive/proto-ok', proto)
        assert status == 200 and body == proto, (status, body)
        status, body = self.arch.get('/archive/proto-ok')
        assert status == 200 and body == proto
        self.log('archive protocol: 400 validation, 200 idempotent resend, 409 mismatch, 404')

        # 8. Pre-seed archive 'conflict' with different content; station's own
        #    conflict must stay readable and keep occupying its slot.
        conf_arch = incompressible(777001)
        conf_station = incompressible(777002)
        status, body = self.arch.put('/archive/conflict', block_object(conf_arch))
        assert status == 200, (status, body)
        status, receipt_conf = self.cap.post(
            '/block/conflict', {'samples': conf_station.hex()}
        )
        assert status == 200 and receipt_conf == RECEIPT_RAW_0, (status, receipt_conf)
        self.wait_log_contains('capture-2.log', 'archive conflict pins local slot for block conflict')
        # Give the state a moment to settle and confirm the API state is local.
        time.sleep(0.3)
        status, body = self.cap.get('/archive-status/conflict')
        assert (status, body) == (200, {'state': 'local'}), (status, body)
        self.assert_capture_block('conflict', conf_station)
        self.assert_reader_block('conflict', conf_station)
        self.assert_block_on_archive('conflict', conf_arch)
        self.log('conflict: station waveform readable locally; archive keeps the other content; slot pinned')

        # 9. Deterministically prove the conflict row still counts against N=2:
        #    take the archive down, fill the one remaining slot, next write 507.
        self.kill(archive1)
        pin_a = incompressible(800001)
        pin_b = incompressible(800002)
        status, body = self.cap.post('/block/pin-a', {'samples': pin_a.hex()})
        assert status == 200, ('pin-a', status, body)
        status, body = self.cap.post('/block/pin-b', {'samples': pin_b.hex()})
        assert status == 507, ('pin-b', status, body)
        status, _ = self.cap.get('/archive-status/pin-b')
        assert status == 404
        archive2 = self.start_archive_plain('2')
        self.wait_state('pin-a', 'archived', timeout=20)
        status, body = self.cap.get('/archive-status/conflict')
        assert body == {'state': 'local'}, (status, body)
        self.assert_block_on_archive('conflict', conf_arch)
        self.log('conflict occupancy proved under outage; pin-a reconciled after archive restore')

        # 10. 640 distinct incompressible 4096-byte blocks while conflict pins a
        #     slot: one free slot turns over per block; directory stays <= 2 MiB
        #     at the instant every success receipt is fully received.
        max_disk = 0
        disk_samples = []
        batch_data = {}
        for index in range(BATCH_COUNT):
            bid = f'x{index:04d}'
            data = incompressible(1_000_000 + index)
            batch_data[bid] = data
            status, receipt = self.cap.post(f'/block/{bid}', {'samples': data.hex()}, timeout=15)
            assert status == 200 and receipt == RECEIPT_RAW_0, (bid, status, receipt)
            total = self.disk_total()
            max_disk = max(max_disk, total)
            disk_samples.append((bid, total))
            assert total <= DISK_BUDGET, (
                f'data directory {total} bytes > {DISK_BUDGET} at {bid}'
            )
            # Wait for the matching proof so the single free slot is reusable.
            self.wait_state(bid, 'archived', timeout=20)
            if (index + 1) % 80 == 0:
                self.log(f'  batch {index + 1}/{BATCH_COUNT} receipts OK; '
                         f'disk now={total} max={max_disk}')
        final_disk = self.disk_total()
        self.log(f'batch complete: max data-dir size at receipt = {max_disk} bytes '
                 f'({max_disk / 1024:.1f} KiB); final={final_disk}')
        assert max_disk <= DISK_BUDGET

        # 11. Verify every batch block: durable archive read, station retry
        #     receipt, and original reader delivery.
        def verify_archive(index: int):
            bid = f'x{index:04d}'
            data = batch_data[bid]
            obj = self.assert_block_on_archive(bid, data)
            status, receipt = self.cap.post(
                f'/block/{bid}', {'samples': data.hex()}, timeout=10
            )
            assert status == 200 and receipt == RECEIPT_RAW_0, (bid, status, receipt)
            return bid, obj['checksum']

        def verify_reader(index: int):
            bid = f'x{index:04d}'
            self.assert_reader_block(bid, batch_data[bid])
            return bid

        with ThreadPoolExecutor(max_workers=16) as pool:
            archive_results = list(pool.map(verify_archive, range(BATCH_COUNT)))
            reader_results = list(pool.map(verify_reader, range(BATCH_COUNT)))
        assert len(archive_results) == BATCH_COUNT and len(reader_results) == BATCH_COUNT
        self.log('all 640 batch blocks verified on archive reads, retry receipts and reader')

        # 12. Final on-disk library accounting and file inventory.
        uri = self.cap_db.resolve().as_uri() + '?mode=ro'
        connection = sqlite3.connect(uri, uri=True, timeout=10)
        try:
            counts = dict(connection.execute(
                'SELECT proof, COUNT(*) FROM archive_blocks GROUP BY proof'
            ).fetchall())
            archived_with_blob = connection.execute(
                "SELECT COUNT(*) FROM archive_blocks WHERE proof = 'archived' AND data IS NOT NULL"
            ).fetchone()[0]
            conflict_rows = connection.execute(
                "SELECT id, length(data), checksum FROM archive_blocks WHERE proof = 'conflict'"
            ).fetchall()
        finally:
            connection.close()
        assert counts.get('conflict') == 1, counts
        assert conflict_rows == [('conflict', SAMPLE_BYTES, hashlib.sha256(conf_station).hexdigest())], conflict_rows
        assert archived_with_blob == 0, 'archived rows must have reclaimed their BLOBs'
        assert counts.get('archived', 0) == BATCH_COUNT + 4, counts  # a,b,c,pin-a
        self.log(f'capture library counts={counts}; conflict retains its 4096-byte waveform; '
                 'all archived BLOBs reclaimed')
        inventory = sorted(
            (entry.name, entry.stat().st_size)
            for entry in self.capture_data.iterdir() if entry.is_file()
        )
        self.log(f'capture data directory inventory: {inventory}')
        assert sum(size for _, size in inventory) <= DISK_BUDGET

        self.log('ACCEPTANCE PASSED')
        self.log(f'artifacts and logs remain under {self.run_dir}')
        return 0

    def cleanup(self):
        for process in list(self.processes):
            self.stop(process)


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument('command', nargs='?', default='orchestrate',
                        choices=('orchestrate', 'gate-archive'))
    parser.add_argument('--db')
    parser.add_argument('--bind', default='127.0.0.1')
    parser.add_argument('--port', type=int)
    parser.add_argument('--gate-id', default='a')
    parser.add_argument('--hold')
    parser.add_argument('--entered')
    args = parser.parse_args(argv)

    if args.command == 'gate-archive':
        if not args.db or not args.port or not args.hold or not args.entered:
            parser.error('gate-archive needs --db --port --hold --entered')
        return run_gate_archive(args)

    acceptance = Acceptance()
    try:
        return acceptance.run()
    except Exception:
        traceback.print_exc()
        print(f'run directory: {acceptance.run_dir}', file=sys.stderr)
        for log_path in sorted(acceptance.run_dir.glob('*.log')):
            print(f'--- {log_path.name} ---', file=sys.stderr)
            print(log_path.read_text(errors='replace')[-8000:], file=sys.stderr)
        return 1
    finally:
        acceptance.cleanup()


if __name__ == '__main__':
    raise SystemExit(main())
