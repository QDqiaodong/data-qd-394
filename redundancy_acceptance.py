#!/usr/bin/env python3
"""Operational acceptance for three-volume waveform redundancy.

This rehearses the exact field sequence from the feature contract using real
subprocesses and the original reader service:

  * 1022 incompressible 4096-byte raw blocks, one zlib block, then raw again;
  * pull A and make reattached C read-only, leaving only B writable;
  * cold start and read every previous block through the original reader;
  * confirm and read new raw block ``b``;
  * SIGKILL and cold restart, replay ``b`` receipt, verify same-id/other
    waveform is 409 and repair while a volume is unwritable is 503;
  * reconnect A and restore C write permission; ``b`` is readable but
    ``/redundancy`` is false; pulling B makes ``b`` return 503;
  * repair all three volumes, verify idempotence and the disk budget;
  * cold-start with A, B and C separately pulled and read the representative
    raw, zlib and ``b`` blocks through the original reader.

    python3 -B redundancy_acceptance.py
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import time
import traceback
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

PROJECT = Path(__file__).resolve().parent
sys.path.insert(0, str(PROJECT))

RAW_COUNT = 1022
SAMPLE_BYTES = 4096
DISK_BUDGET = 10 * 1024 * 1024


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


def incompressible(seed: int) -> bytes:
    """Deterministic high-entropy 4,096-byte waveform (xorshift32)."""
    state = seed & 0xFFFFFFFF
    out = bytearray()
    while len(out) < SAMPLE_BYTES:
        state ^= (state << 13) & 0xFFFFFFFF
        state ^= state >> 17
        state ^= (state << 5) & 0xFFFFFFFF
        state &= 0xFFFFFFFF
        out += struct.pack('<I', state)
    return bytes(out[:SAMPLE_BYTES])


class HttpClient:
    def __init__(self, address: str):
        self.address = address

    def request(self, method: str, path: str, body=None, timeout: float = 15.0):
        data = json.dumps(body).encode() if body is not None else None
        request = Request(
            f'http://{self.address}{path}', data=data, method=method,
            headers={'Content-Type': 'application/json'},
        )
        try:
            with urlopen(request, timeout=timeout) as response:
                raw = response.read()
                return response.status, json.loads(raw) if raw else None
        except HTTPError as error:
            raw = error.read()
            try:
                payload = json.loads(raw) if raw else None
            except ValueError:
                payload = {'error': raw.decode(errors='replace')}
            return error.code, payload

    def get(self, path: str, timeout: float = 15.0):
        return self.request('GET', path, timeout=timeout)

    def post(self, path: str, body, timeout: float = 15.0):
        return self.request('POST', path, body, timeout=timeout)


def directory_bytes(path: Path) -> int:
    if not path.exists():
        return 0
    return sum(
        entry.stat().st_size
        for entry in path.rglob('*')
        if entry.is_file()
    )


class RedundancyAcceptance:
    def __init__(self):
        self.run_dir = Path(tempfile.mkdtemp(prefix='wave-redundancy-accept-'))
        self.control_dir = self.run_dir / 'control'
        self.volume_root = self.run_dir / 'volumes'
        self.volume_a = self.volume_root / 'A'
        self.volume_b = self.volume_root / 'B'
        self.volume_c = self.volume_root / 'C'
        self.control_db = self.control_dir / 'control.sqlite'
        self.reader_state = self.run_dir / 'reader-capability'
        self.capture_port = free_port()
        self.reader_port = free_port()
        self.capture_address = f'127.0.0.1:{self.capture_port}'
        self.reader_address = f'127.0.0.1:{self.reader_port}'
        self.cap = HttpClient(self.capture_address)
        self.reader = HttpClient(self.reader_address)
        self.processes: list[subprocess.Popen] = []
        self.log_handles: list[object] = []
        self.expected: dict[str, bytes] = {}
        self.raw_ids = [f'raw-{index:04d}' for index in range(RAW_COUNT)]
        self.zlib_id = 'zlib-0000'
        self.b_id = 'b'
        self.zlib_data = incompressible(0x21B17)
        self.b_data = incompressible(0xB00B)

    def log(self, message: str):
        print(f'[redundancy-accept] {message}', flush=True)

    def spawn(self, command: list[str], log_name: str) -> subprocess.Popen:
        log_path = self.run_dir / log_name
        log_handle = open(log_path, 'wb')
        self.log_handles.append(log_handle)
        process = subprocess.Popen(
            command, cwd=str(PROJECT), stdout=log_handle, stderr=subprocess.STDOUT
        )
        self.processes.append(process)
        return process

    def wait_http(self, client: HttpClient, path: str = '/status', timeout: float = 30.0):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            if any(process.poll() is not None and process is not None for process in self.processes):
                # The most recently spawned process is the usual failure; logs
                # are flushed by the child and can be inspected on failure.
                pass
            try:
                status, body = client.get(path, timeout=2.0)
                if status == 200:
                    return body
                last = (status, body)
            except Exception as error:  # noqa: BLE001 - readiness polling
                last = repr(error)
            time.sleep(0.025)
        raise RuntimeError(f'service {client.address}{path} not ready: {last!r}')

    def start_reader(self):
        process = self.spawn([
            sys.executable, '-B', str(PROJECT / 'http_service.py'), 'reader',
            '--source', self.capture_address,
            '--state', str(self.reader_state),
            '--ready', '--bind', '127.0.0.1', '--port', str(self.reader_port),
        ], 'reader.log')
        self.wait_http(self.reader, '/capabilities')
        self.log(f'original reader ready at {self.reader_address}')
        return process

    def start_capture(self, tag: str) -> subprocess.Popen:
        process = self.spawn([
            sys.executable, '-B', str(PROJECT / 'http_service.py'), 'capture',
            '--db', str(self.control_db),
            '--replica-volumes',
            str(self.volume_a), str(self.volume_b), str(self.volume_c),
            '--bind', '127.0.0.1', '--port', str(self.capture_port),
            '--readers', self.reader_address,
        ], f'capture-{tag}.log')
        self.wait_http(self.cap, '/status')
        self.log(f'capture [{tag}] ready at {self.capture_address}')
        return process

    def kill(self, process: subprocess.Popen, force: bool = True):
        if process.poll() is not None:
            return
        if force:
            process.kill()
        else:
            process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=10)
        try:
            self.processes.remove(process)
        except ValueError:
            pass

    def post_block(self, block_id: str, data: bytes, expected_receipt: dict | None = None):
        status, body = self.cap.post(f'/block/{block_id}', {'samples': data.hex()}, timeout=20)
        assert status == 200, (block_id, status, body)
        if expected_receipt is not None:
            assert body == expected_receipt, (block_id, body, expected_receipt)
        self.expected[block_id] = data
        return body

    def read_via_reader(self, block_id: str, expected: bytes | None = None, timeout: float = 20.0):
        status, body = self.reader.get(f'/samples/{block_id}', timeout=timeout)
        assert status == 200, ('reader', block_id, status, body)
        if expected is not None:
            assert body['samples'] == expected.hex(), ('reader waveform mismatch', block_id)
            assert body['generation'] in (0, 1, 2)
        return body

    def assert_reader_503(self, block_id: str):
        status, body = self.reader.get(f'/samples/{block_id}', timeout=10)
        assert status == 503, (block_id, status, body)

    def move_volume(self, source: Path, destination: Path):
        assert source.exists(), f'volume {source} does not exist'
        assert not destination.exists(), f'move destination {destination} already exists'
        os.rename(source, destination)
        self.log(f'pulled/moved {source.name}: {source} -> {destination}')

    def restore_volume(self, moved: Path, original: Path):
        assert moved.exists(), f'moved volume {moved} does not exist'
        if original.exists():
            raise AssertionError(f'original volume path already exists: {original}')
        os.rename(moved, original)
        self.log(f'restored {moved.name} -> {original}')

    def assert_disk_budget(self, stage: str):
        paths = {
            'control': self.control_dir,
            'A': self.volume_a,
            'B': self.volume_b,
            'C': self.volume_c,
        }
        totals = {}
        for name, path in paths.items():
            total = directory_bytes(path)
            totals[name] = total
            assert total <= DISK_BUDGET, (stage, name, total, DISK_BUDGET)
        aggregate = sum(totals.values())
        # The contractual per-directory bound is the primary assertion; keeping
        # the compact two-replica placement also stays under the same global
        # bound when an acceptance harness sums all accounted directories.
        assert aggregate <= DISK_BUDGET, (stage, aggregate, totals)
        inventory = {
            name: sorted(
                (entry.name, entry.stat().st_size)
                for entry in path.rglob('*') if entry.is_file()
            )
            for name, path in paths.items() if path.exists()
        }
        self.log(f'disk budget [{stage}] totals={totals} aggregate={aggregate}')
        for name, files in inventory.items():
            self.log(f'  {name}: {len(files)} ordinary files, largest={max((size for _, size in files), default=0)}')

    def run(self):
        self.log(f'run directory: {self.run_dir}')
        self.control_dir.mkdir(parents=True)
        self.volume_root.mkdir(parents=True)
        for volume in (self.volume_a, self.volume_b, self.volume_c):
            volume.mkdir()

        reader = self.start_reader()
        capture = self.start_capture('initial')

        # 1. Fill 1022 incompressible raw blocks at generation 0.
        for index, block_id in enumerate(self.raw_ids):
            data = incompressible(0x1000 + index)
            receipt = self.post_block(block_id, data, {'generation': 0, 'codec': 'raw'})
            assert receipt == {'generation': 0, 'codec': 'raw'}
        self.log(f'confirmed {RAW_COUNT} raw blocks')

        # 2. Activate zlib through the upgraded original reader and store one.
        status, activation = self.cap.post('/activate', {
            'codec': 'zlib', 'generation': 0,
        }, timeout=60)
        assert status == 200, (status, activation)
        assert activation == {'generation': 1, 'codec': 'zlib'}, activation
        self.post_block(self.zlib_id, self.zlib_data, {'generation': 1, 'codec': 'zlib'})
        zlib_read = self.read_via_reader(self.zlib_id, self.zlib_data)
        assert zlib_read['codec'] == 'zlib', zlib_read

        # 3. Return future writes to raw at generation 2.
        status, activation = self.cap.post('/activate', {
            'codec': 'raw', 'generation': 1,
        }, timeout=60)
        assert status == 200, (status, activation)
        assert activation == {'generation': 2, 'codec': 'raw'}, activation
        self.log('filled 1022 raw + 1 zlib and switched back to raw at generation 2')

        status, redundancy = self.cap.get('/redundancy')
        assert status == 200 and redundancy == {'protected': True}, (status, redundancy)
        self.log('initial three-volume placement is protected')

        # 4. Pull A and make attached C read-only; only B is writable.
        self.kill(capture, force=True)
        a_offline = self.run_dir / 'A-temporarily-moved-out'
        self.move_volume(self.volume_a, a_offline)
        os.chmod(self.volume_c, 0o555)
        self.log('C permissions set to read-only (0555)')

        capture = self.start_capture('degraded-cold-1')
        status, redundancy = self.cap.get('/redundancy')
        assert status == 200 and redundancy == {'protected': False}, (status, redundancy)

        # Every previous block is still available through the original reader.
        for block_id in self.raw_ids:
            self.read_via_reader(block_id, self.expected[block_id], timeout=20)
        self.read_via_reader(self.zlib_id, self.zlib_data)
        self.log('all 1023 previous blocks read through the original reader in degraded state')

        # A new block is confirmed with only B writable.
        b_receipt = {'generation': 2, 'codec': 'raw'}
        self.post_block(self.b_id, self.b_data, b_receipt)
        self.read_via_reader(self.b_id, self.b_data)
        assert (self.volume_b / f'{self.b_id}.wave').is_file()
        assert not (self.volume_c / f'{self.b_id}.wave').exists()
        assert not (a_offline / f'{self.b_id}.wave').exists()
        status, redundancy = self.cap.get('/redundancy')
        assert redundancy == {'protected': False}, redundancy
        self.log('new raw block b confirmed and read using only writable B')

        # 5. Force restart in the same failure state.
        self.kill(capture, force=True)
        capture = self.start_capture('degraded-cold-2')

        status, receipt = self.cap.post(f'/block/{self.b_id}', {'samples': self.b_data.hex()})
        assert status == 200 and receipt == b_receipt, (status, receipt)
        self.log('forced restart replayed b original receipt')

        other_b = incompressible(0xB00C)
        status, conflict = self.cap.post(f'/block/{self.b_id}', {'samples': other_b.hex()})
        assert status == 409, (status, conflict)
        self.log('same b id with different waveform returned 409')

        status, repair_body = self.cap.post('/redundancy/repair', {})
        assert status == 503, (status, repair_body)
        self.log('repair while A offline and C read-only returned 503')

        self.read_via_reader(self.b_id, self.b_data)
        status, unknown = self.cap.get('/block/never-confirmed')
        assert status == 404, (status, unknown)

        # 6. Reconnect A and restore C write permission, then cold reopen.
        self.kill(capture, force=True)
        self.restore_volume(a_offline, self.volume_a)
        os.chmod(self.volume_c, 0o755)
        capture = self.start_capture('reconnected-before-repair')

        self.read_via_reader(self.b_id, self.b_data)
        status, redundancy = self.cap.get('/redundancy')
        assert status == 200 and redundancy == {'protected': False}, (status, redundancy)
        self.log('after reconnect b is readable but global protection is still false')

        # Pull B live: b has only its B replica at this point.
        b_offline = self.run_dir / 'B-temporarily-moved-out'
        self.move_volume(self.volume_b, b_offline)
        self.assert_reader_503(self.b_id)
        self.log('pulling B before repair makes b return 503 through original reader')
        self.restore_volume(b_offline, self.volume_b)
        self.read_via_reader(self.b_id, self.b_data)
        self.log('B reconnected; b readable again')

        # 7. Active repair restores the missing second copy and protection.
        status, repair = self.cap.post('/redundancy/repair', {})
        assert status == 200 and repair == {'protected': True}, (status, repair)
        status, repair_again = self.cap.post('/redundancy/repair', {})
        assert status == 200 and repair_again == {'protected': True}, (status, repair_again)
        assert (self.volume_a / f'{self.b_id}.wave').is_file()
        assert (self.volume_b / f'{self.b_id}.wave').is_file()
        self.log('repair succeeded and is idempotent; b now has distinct replicas')

        self.assert_disk_budget('after-repair')

        # 8. Cold-start with each volume separately pulled and read representative
        #    blocks through the original reader.
        final_checks = [
            ('A', self.volume_a, self.run_dir / 'A-cold-off', self.raw_ids[0], self.expected[self.raw_ids[0]]),
            ('B', self.volume_b, self.run_dir / 'B-cold-off', self.zlib_id, self.zlib_data),
            ('C', self.volume_c, self.run_dir / 'C-cold-off', self.b_id, self.b_data),
        ]
        for name, volume, moved, block_id, expected in final_checks:
            self.kill(capture, force=True)
            self.move_volume(volume, moved)
            capture = self.start_capture(f'cold-pull-{name}')
            status, redundancy = self.cap.get('/redundancy')
            assert status == 200 and redundancy == {'protected': False}, (name, redundancy)
            self.read_via_reader(block_id, expected, timeout=30)
            self.log(f'cold pull {name}: original reader read {block_id} byte-for-byte')
            self.kill(capture, force=True)
            self.restore_volume(moved, volume)

        self.kill(reader, force=False)
        self.log('ACCEPTANCE PASSED')
        return 0

    def cleanup(self):
        for process in list(self.processes):
            self.kill(process, force=True)
        # The C read-only test directory must be writable before temporary-tree
        # cleanup by an external caller; the script intentionally leaves the
        # run directory for inspection unless the caller removes it.
        for path in (self.volume_c,):
            try:
                os.chmod(path, 0o755)
            except OSError:
                pass
        for handle in self.log_handles:
            try:
                handle.close()
            except OSError:
                pass


def main() -> int:
    acceptance = RedundancyAcceptance()
    try:
        return acceptance.run()
    except Exception:
        traceback.print_exc()
        print(f'run directory preserved at {acceptance.run_dir}', file=sys.stderr)
        return 1
    finally:
        acceptance.cleanup()


if __name__ == '__main__':
    raise SystemExit(main())
