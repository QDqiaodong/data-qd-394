#!/usr/bin/env python3
"""End-to-end operational acceptance for bounded recovery points.

Mirrors the incident replay contract exactly, using real subprocesses, TCP
sockets, a paused recovery-package download, a forced source restart, WAL
size accounting, an atomic restore into a fresh station, a held-tail upload
race with a concurrently confirmed ``resident`` block, a long-prefix upload
followed by SIGKILL, and idempotent/conflicting re-uploads::

    python3 -B recovery_acceptance.py
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import socket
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

RAW_PREFIX_COUNT = 2048
POST_ZLIB_ID = 'z0000'
RECOVERY_ID = 'rp-0001'
SWITCH_RAW_NEW_ID = 'p0000'
EXTRA_RAW_COUNT = 1024
SAMPLE_BYTES = 4096
WAL_BUDGET = 6 * 1024 * 1024
WRITE_DEADLINE = 2.0
PACKAGE_LIMIT = 80 * 1024 * 1024


def wave(sequence: int) -> bytes:
    """Deterministic, distinct, incompressible 4,096-byte signed-16 waveform."""
    out = bytearray()
    x = (sequence * 2654435761 + 0x9E3779B9) & 0xFFFFFFFF
    while len(out) < SAMPLE_BYTES:
        # xorshift32-ish mixing so zlib cannot shrink the payload.
        x ^= (x << 13) & 0xFFFFFFFF
        x ^= x >> 17
        x ^= (x << 5) & 0xFFFFFFFF
        x &= 0xFFFFFFFF
        out += struct.pack('<I', x)
    return bytes(out[:SAMPLE_BYTES])


class HttpClient:
    def __init__(self, address: str):
        self.address = address

    def request(self, method: str, path: str, body=None, timeout: float = 30.0,
                content_type: str = 'application/json'):
        if isinstance(body, (bytes, bytearray)):
            data = bytes(body)
        elif body is not None:
            data = json.dumps(body).encode()
        else:
            data = None
        headers = {'Content-Type': content_type} if data is not None else {}
        req = Request(f'http://{self.address}{path}', data=data, method=method,
                       headers=headers)
        try:
            with urlopen(req, timeout=timeout) as response:
                payload = response.read()
                return (response.status,
                        {k.lower(): v for k, v in response.headers.items()},
                        payload)
        except HTTPError as error:
            return (error.code,
                    {k.lower(): v for k, v in error.headers.items()},
                    error.read())

    def json(self, method: str, path: str, body=None, timeout: float = 30.0):
        status, _headers, payload = self.request(method, path, body, timeout)
        try:
            parsed = json.loads(payload.decode('utf-8')) if payload else None
        except json.JSONDecodeError:
            parsed = None
        return status, parsed

    def get(self, path, timeout=30.0):
        return self.json('GET', path, timeout=timeout)

    def post(self, path, body, timeout=30.0):
        return self.json('POST', path, body, timeout=timeout)

    def post_empty(self, path, timeout=30.0):
        return self.json('POST', path, None, timeout=timeout)

    def put_bytes(self, path, raw: bytes, timeout: float = 60.0):
        return self.request('PUT', path, raw, timeout=timeout,
                            content_type='application/x-ndjson')

    def put_package(self, path, raw: bytes, timeout: float = 60.0):
        status, _headers, payload = self.put_bytes(path, raw, timeout)
        try:
            parsed = json.loads(payload.decode('utf-8')) if payload else None
        except json.JSONDecodeError:
            parsed = None
        return status, parsed

    def get_bytes(self, path, timeout: float = 60.0):
        return self.request('GET', path, None, timeout=timeout)


class PausedDownload:
    """Raw socket GET that reads response headers then holds the body."""

    def __init__(self, address: str, path: str):
        host, port = address.split(':', 1)
        self.sock = socket.create_connection((host, int(port)), timeout=10)
        request = (
            f'GET {path} HTTP/1.1\r\nHost: {address}\r\n'
            'Connection: close\r\nAccept: application/x-ndjson\r\n\r\n'
        )
        self.sock.sendall(request.encode())
        self.header_bytes = self._read_headers()
        header_text = self.header_bytes.decode('iso-8859-1')
        status_line = header_text.split('\r\n', 1)[0]
        self.status = int(status_line.split(' ', 2)[1])
        self.headers = {}
        for line in header_text.split('\r\n')[1:]:
            if ':' in line:
                name, value = line.split(':', 1)
                self.headers[name.lower().strip()] = value.strip()
        self.declared_length = int(self.headers.get('content-length', 0))

    def _read_headers(self):
        buffer = b''
        while b'\r\n\r\n' not in buffer:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError('connection closed before headers arrived')
            buffer += chunk
        head, _, rest = buffer.partition(b'\r\n\r\n')
        self._pending = rest
        return head

    def read_all(self) -> bytes:
        chunks = [self._pending]
        self.sock.settimeout(30)
        while True:
            chunk = self.sock.recv(65536)
            if not chunk:
                break
            chunks.append(chunk)
        self.sock.close()
        return b''.join(chunks)

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass


class HeldUpload:
    """Raw socket PUT that sends a prefix and holds the remaining tail."""

    def __init__(self, address: str, path: str, body: bytes, prefix_length: int):
        host, port = address.split(':', 1)
        self.sock = socket.create_connection((host, int(port)), timeout=10)
        self.body = body
        self.prefix_length = prefix_length
        request = (
            f'PUT {path} HTTP/1.1\r\nHost: {address}\r\n'
            'Content-Type: application/x-ndjson; charset=utf-8\r\n'
            f'Content-Length: {len(body)}\r\n'
            'Connection: close\r\n\r\n'
        )
        self.sock.sendall(request.encode())
        self.sock.sendall(body[:prefix_length])
        self._sent_tail = False

    def send_tail(self):
        if not self._sent_tail:
            self.sock.sendall(self.body[self.prefix_length:])
            self._sent_tail = True

    def read_response(self, timeout: float = 30.0):
        self.sock.settimeout(timeout)
        chunks = []
        while True:
            try:
                chunk = self.sock.recv(65536)
            except socket.timeout:
                break
            if not chunk:
                break
            chunks.append(chunk)
        raw = b''.join(chunks)
        head, _, payload = raw.partition(b'\r\n\r\n')
        text = head.decode('iso-8859-1')
        status = int(text.split(' ', 2)[1])
        return status, payload

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass


class Acceptance:
    def __init__(self):
        self.run_dir = Path(tempfile.mkdtemp(prefix='wave-recovery-accept-'))
        self.source_dir = self.run_dir / 'source' / 'library'
        self.source_dir.mkdir(parents=True)
        self.source_db = self.source_dir / 'blocks.sqlite'
        self.source_port = self._free_port()
        self.reader_ports = [self._free_port(), self._free_port()]
        self.source_address = f'127.0.0.1:{self.source_port}'
        self.reader_addresses = [f'127.0.0.1:{p}' for p in self.reader_ports]
        self.client = HttpClient(self.source_address)
        self.processes: list[subprocess.Popen] = []
        # block id -> (original waveform bytes, receipt dict)
        self.blocks: dict[str, tuple[bytes, dict]] = {}
        self.max_wal = 0

    @staticmethod
    def _free_port() -> int:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind(('127.0.0.1', 0))
            return sock.getsockname()[1]

    def log(self, message: str):
        print(f'[recovery-accept] {message}', flush=True)

    def start_reader(self, index: int):
        address = self.reader_addresses[index]
        log = open(self.run_dir / f'reader-{index}.log', 'wb')
        command = [
            sys.executable, '-B', str(PROJECT / 'http_service.py'), 'reader',
            '--source', self.source_address,
            '--state', str(self.run_dir / f'reader-{index}-capability'),
            '--ready', '--bind', '127.0.0.1', '--port', str(self.reader_ports[index]),
        ]
        process = subprocess.Popen(command, cwd=str(PROJECT),
                                  stdout=log, stderr=subprocess.STDOUT)
        self.processes.append(process)
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            try:
                status, body = HttpClient(address).get('/capabilities', timeout=2.0)
                if status == 200 and 'zlib' in body['formats']:
                    self.log(f'reader {index} ready at {address}')
                    return
            except Exception:
                pass
            time.sleep(0.025)
        raise RuntimeError(f'reader {index} did not become ready')

    def start_source(self, tag: str, *, readers: bool = True):
        log = open(self.run_dir / f'source-{tag}.log', 'wb')
        command = [
            sys.executable, '-B', str(PROJECT / 'http_service.py'), 'capture',
            '--db', str(self.source_db),
            '--recovery-points',
            '--bind', '127.0.0.1', '--port', str(self.source_port),
        ]
        if readers:
            command += ['--readers', *self.reader_addresses]
        process = subprocess.Popen(command, cwd=str(PROJECT),
                                    stdout=log, stderr=subprocess.STDOUT)
        self.processes.append(process)
        self.wait_ready(self.client)
        self.log(f'source [{tag}] ready at {self.source_address}')
        return process

    def start_station(self, name: str):
        directory = self.run_dir / name / 'library'
        directory.mkdir(parents=True, exist_ok=True)
        db = directory / 'blocks.sqlite'
        port = self._free_port()
        address = f'127.0.0.1:{port}'
        log = open(self.run_dir / f'{name}.log', 'wb')
        process = subprocess.Popen(
            [sys.executable, '-B', str(PROJECT / 'http_service.py'), 'capture',
             '--db', str(db), '--recovery-points',
             '--bind', '127.0.0.1', '--port', str(port)],
            cwd=str(PROJECT), stdout=log, stderr=subprocess.STDOUT,
        )
        self.processes.append(process)
        client = HttpClient(address)
        self.wait_ready(client)
        self.log(f'station {name} ready at {address}')
        return process, client, address, directory

    def wait_ready(self, client: HttpClient, timeout: float = 20.0):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            try:
                status, body = client.get('/status', timeout=2.0)
                if status == 200:
                    return body
            except Exception as error:
                last = error
            time.sleep(0.025)
        raise RuntimeError(f'service did not become ready: {last!r}')

    def kill(self, process: subprocess.Popen):
        self.log(f'forcing SIGKILL pid={process.pid}')
        process.kill()
        process.wait(timeout=10)
        try:
            self.processes.remove(process)
        except ValueError:
            pass

    def terminate_all(self):
        for process in list(self.processes):
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)

    def wal_total(self, directory: Path) -> int:
        total = 0
        for entry in directory.rglob('*-wal'):
            if entry.is_file():
                total += entry.stat().st_size
        return total

    def write_block(self, client: HttpClient, block_id: str, data: bytes,
                    *, measure_wal: Path | None = None):
        started = time.perf_counter()
        status, body = client.post(f'/block/{block_id}', {'samples': data.hex()})
        elapsed = time.perf_counter() - started
        assert status == 200, (block_id, status, body)
        assert elapsed <= WRITE_DEADLINE, (block_id, elapsed)
        receipt = {'generation': body['generation'], 'codec': body['codec']}
        self.blocks[block_id] = (data, receipt)
        if measure_wal is not None:
            used = self.wal_total(measure_wal)
            self.max_wal = max(self.max_wal, used)
            assert used <= WAL_BUDGET, (
                f'{block_id}: -wal logical total {used} > {WAL_BUDGET}'
            )
        return receipt, elapsed

    def fetch_package(self, path: str):
        status, headers, payload = self.client.get_bytes(path)
        assert status == 200, (path, status, payload[:200])
        assert int(headers.get('content-length', -1)) == len(payload)
        assert headers.get('content-type', '').startswith('application/x-ndjson')
        return payload

    def verify_package(self, payload: bytes, descriptor: dict, expected_ids: set[str],
                       *, allow_extra: bool = False):
        assert len(payload) <= PACKAGE_LIMIT
        assert payload.endswith(b'\n')
        text = payload.decode('utf-8')
        lines = text.split('\n')
        assert lines[-1] == ''
        lines = lines[:-1]
        assert len(lines) == descriptor['count'] + 1, (len(lines), descriptor['count'])
        first = json.loads(lines[0])
        assert first == descriptor, (first, descriptor)
        seen = set()
        for line in lines[1:]:
            obj = json.loads(line)
            assert set(obj) == {'id', 'generation', 'codec', 'data', 'size', 'checksum'}, obj
            block_id = obj['id']
            assert block_id not in seen, f'duplicate {block_id}'
            seen.add(block_id)
            original = decode(obj['codec'], bytes.fromhex(obj['data']),
                              obj['size'], obj['checksum'])
            expected_wave, expected_receipt = self.blocks[block_id]
            assert original == expected_wave, f'waveform mismatch for {block_id}'
            assert (obj['generation'], obj['codec']) == (
                expected_receipt['generation'], expected_receipt['codec']
            ), (block_id, obj, expected_receipt)
            assert obj['generation'] <= descriptor['generation']
        if allow_extra:
            assert expected_ids <= seen
        else:
            assert seen == expected_ids, (len(seen), len(expected_ids))
        return seen

    def run_cli_exclusion_checks(self):
        self.log('checking --recovery-points mutual exclusion at CLI level')
        db = str(self.run_dir / 'cli-check.sqlite')
        bad_commands = [
            ['--relocate-to', str(self.run_dir / 'new.sqlite')],
            ['--replica-volumes', str(self.run_dir / 'A'), str(self.run_dir / 'B'),
             str(self.run_dir / 'C')],
            ['--archive', 'http://127.0.0.1:8090', '--pending-blocks', '2'],
            ['--window-blocks', '1024', '--pool-blocks', '1026'],
        ]
        for extra in bad_commands:
            result = subprocess.run(
                [sys.executable, '-B', str(PROJECT / 'http_service.py'), 'capture',
                 '--db', db, '--recovery-points', *extra],
                cwd=str(PROJECT), stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                timeout=20,
            )
            assert result.returncode == 2, (extra, result.returncode,
                                           result.stderr.decode(errors='replace'))
            assert b'recovery-points cannot combine' in result.stderr, result.stderr
        # The flag alone is accepted by argument parsing (the server would bind;
        # here we only verify help/parse path indirectly via the exclusion runs).
        self.log('CLI exclusions rejected with exit code 2')

    def run(self):
        self.log(f'run directory: {self.run_dir}')
        self.run_cli_exclusion_checks()

        # Readers first so the ordinary zlib activation gate behaves as usual.
        self.start_source('1', readers=True)
        for index in range(len(self.reader_addresses)):
            self.start_reader(index)
        status = self.wait_ready(self.client)
        assert status == {'generation': 0, 'codec': 'raw'}, status

        # 1. 2048 incompressible 4096-byte raw blocks at writer generation 0.
        raw_ids = {f'r{i:05d}' for i in range(RAW_PREFIX_COUNT)}
        for i in range(RAW_PREFIX_COUNT):
            block_id = f'r{i:05d}'
            receipt, _elapsed = self.write_block(self.client, block_id, wave(i))
            assert receipt == {'generation': 0, 'codec': 'raw'}, (block_id, receipt)
        self.log(f'confirmed {RAW_PREFIX_COUNT} raw blocks')

        # 2. Activate zlib (readers advertise the capability), confirm one zlib
        #    block at generation 1, then establish the recovery point.
        status, body = self.client.post('/activate', {'codec': 'zlib', 'generation': 0})
        assert status == 200 and body == {'generation': 1, 'codec': 'zlib'}, (status, body)
        z_wave = wave(900001)
        receipt, _ = self.write_block(self.client, POST_ZLIB_ID, z_wave)
        assert receipt == {'generation': 1, 'codec': 'zlib'}, receipt
        status, zblock = self.client.get(f'/block/{POST_ZLIB_ID}')
        assert status == 200
        assert decode(zblock['codec'], bytes.fromhex(zblock['data']),
                      zblock['size'], zblock['checksum']) == z_wave

        status, descriptor = self.client.post_empty(f'/recovery-point/{RECOVERY_ID}')
        assert status == 200, (status, descriptor)
        assert set(descriptor) == {'id', 'token', 'generation', 'codec', 'count'}, descriptor
        assert descriptor['id'] == RECOVERY_ID
        assert descriptor['generation'] == 1 and descriptor['codec'] == 'zlib'
        assert descriptor['count'] == RAW_PREFIX_COUNT + 1
        assert re.fullmatch(r'[0-9a-f]{32}', descriptor['token']), descriptor
        token = descriptor['token']
        # Same number re-POST returns the original description.
        status, replay = self.client.post_empty(f'/recovery-point/{RECOVERY_ID}')
        assert status == 200 and replay == descriptor, (status, replay)
        self.log(f'recovery point {RECOVERY_ID} created: {descriptor}')

        # 3. Switch back to raw (generation 2) and confirm one new number.
        status, body = self.client.post('/activate', {'codec': 'raw', 'generation': 1})
        assert status == 200 and body == {'generation': 2, 'codec': 'raw'}, (status, body)
        after_switch_wave = wave(910001)
        receipt, _ = self.write_block(self.client, SWITCH_RAW_NEW_ID, after_switch_wave)
        assert receipt == {'generation': 2, 'codec': 'raw'}, receipt

        # 4. Download the package headers, then pause the body.
        paused = PausedDownload(self.source_address, f'/recovery-point/{RECOVERY_ID}')
        assert paused.status == 200, paused.status
        assert paused.headers.get('content-type', '').startswith('application/x-ndjson')
        declared_length = paused.declared_length
        assert 0 < declared_length <= PACKAGE_LIMIT
        self.log(f'package headers received (Content-Length={declared_length}); pausing body')

        # An unknown recovery point is 404 even while the download is paused.
        status, _ = self.client.get('/recovery-point/ghost-point')
        assert status == 404, status

        # 5. While paused, confirm 1024 more incompressible raw new blocks,
        #    each within 2 s and with the source *-wal logical total <= 6 MiB.
        extra_ids = {f'q{i:05d}' for i in range(EXTRA_RAW_COUNT)}
        started_all = time.monotonic()
        for i in range(EXTRA_RAW_COUNT):
            block_id = f'q{i:05d}'
            self.write_block(self.client, block_id, wave(100000 + i),
                             measure_wal=self.source_dir)
            if (i + 1) % 256 == 0:
                self.log(f'  {i + 1}/{EXTRA_RAW_COUNT} extra blocks; '
                         f'peak -wal={self.max_wal} bytes')
        self.log(f'all {EXTRA_RAW_COUNT} paused-phase writes done; '
                 f'peak -wal logical size={self.max_wal} bytes '
                 f'({self.max_wal / 1048576:.2f} MiB); '
                 f'elapsed={time.monotonic() - started_all:.1f}s')
        assert self.max_wal <= WAL_BUDGET

        # The paused download is interrupted and the source is force-restarted.
        paused.close()
        source_process = self.processes[0]
        self.kill(source_process)
        self.start_source('2', readers=True)

        # 6. The same recovery point now serves the OLD zlib snapshot only:
        #    same descriptor/token, 2049 blocks, none of the post-point writes.
        status, replay_desc = self.client.post_empty(f'/recovery-point/{RECOVERY_ID}')
        assert status == 200 and replay_desc == descriptor, (status, replay_desc)
        pkg = self.fetch_package(f'/recovery-point/{RECOVERY_ID}')
        assert len(pkg) == declared_length, (len(pkg), declared_length)
        snapshot_ids = raw_ids | {POST_ZLIB_ID}
        seen = self.verify_package(pkg, descriptor, snapshot_ids)
        assert SWITCH_RAW_NEW_ID not in seen
        assert not (extra_ids & seen)
        status, _ = self.client.get(f'/recovery-point/unknown-after-restart')
        assert status == 404
        # Post-point numbers are of course still readable on the restarted source
        # (the source kept sampling); only the recovery package excludes them.
        status, body = self.client.get(f'/block/{SWITCH_RAW_NEW_ID}')
        assert status == 200 and body['generation'] == 2 and body['codec'] == 'raw'
        status, body = self.client.get('/block/q01023')
        assert status == 200 and body['generation'] == 2
        self.log('restarted source replays the exact pre-switch zlib recovery package')

        # 7. Restore the package into a brand-new replacement station A.
        station_a, client_a, addr_a, dir_a = self.start_station('station-a')
        status, desc_a = client_a.put_package(f'/restore/{token}', pkg)
        assert status == 200, (status, desc_a)
        assert desc_a == descriptor, (desc_a, descriptor)
        self.log(f'station A restored: {desc_a}')

        # Every original raw and zlib waveform plus receipt comes back.
        def verify_one(block_id: str):
            status, body = client_a.get(f'/block/{block_id}', timeout=30.0)
            assert status == 200, (block_id, status, body)
            expected_wave, expected_receipt = self.blocks[block_id]
            recovered = decode(body['codec'], bytes.fromhex(body['data']),
                                body['size'], body['checksum'])
            assert recovered == expected_wave, block_id
            assert (body['generation'], body['codec']) == (
                expected_receipt['generation'], expected_receipt['codec']
            ), block_id
            return block_id
        all_snapshot = sorted(snapshot_ids)
        with ThreadPoolExecutor(max_workers=16) as pool:
            checked = list(pool.map(verify_one, all_snapshot))
        assert len(checked) == RAW_PREFIX_COUNT + 1
        self.log('station A verified all 2049 restored waveforms and receipts')

        # The post-recovery source numbers are not present on the replacement.
        for missing in [SWITCH_RAW_NEW_ID] + sorted(extra_ids):
            status, _ = client_a.get(f'/block/{missing}')
            assert status == 404, (missing, status)
        self.log('all 1025 post-point source numbers are unreadable on station A')

        # Same-id re-captures replay the original receipts (raw gen 0, zlib gen 1).
        status, body = client_a.post(f'/block/r00000', {'samples': self.blocks['r00000'][0].hex()})
        assert status == 200 and body == {'generation': 0, 'codec': 'raw'}, (status, body)
        status, body = client_a.post(f'/block/{POST_ZLIB_ID}',
                                    {'samples': z_wave.hex()})
        assert status == 200 and body == {'generation': 1, 'codec': 'zlib'}, (status, body)
        status, _ = client_a.post(f'/block/r00000', {'samples': wave(424242).hex()})
        assert status == 409, status

        # New numbers are written from the restored write setting: zlib gen 1.
        new_z_wave = wave(700001)
        status, body = client_a.post('/block/new-zlib', {'samples': new_z_wave.hex()})
        assert status == 200 and body == {'generation': 1, 'codec': 'zlib'}, (status, body)
        status, got = client_a.get('/block/new-zlib')
        assert status == 200
        assert decode(got['codec'], bytes.fromhex(got['data']),
                      got['size'], got['checksum']) == new_z_wave

        # The operator switches the replacement back to raw after restore.
        status, body = client_a.post('/activate', {'codec': 'raw', 'generation': 1})
        assert status == 200 and body == {'generation': 2, 'codec': 'raw'}, (status, body)
        after_a_wave = wave(700002)
        status, body = client_a.post('/block/after-restore-raw',
                                    {'samples': after_a_wave.hex()})
        assert status == 200 and body == {'generation': 2, 'codec': 'raw'}, (status, body)

        # Forced restart of station A preserves restored results and the later
        # capture/switch.
        self.kill(station_a)
        station_a, client_a, addr_a, dir_a = self.start_station('station-a')
        status, status_body = client_a.get('/status')
        assert status == 200 and status_body == {'generation': 2, 'codec': 'raw'}, status_body
        status, got = client_a.get('/block/after-restore-raw')
        assert status == 200 and got['generation'] == 2 and got['codec'] == 'raw'
        assert decode(got['codec'], bytes.fromhex(got['data']),
                      got['size'], got['checksum']) == after_a_wave
        status, got = client_a.get('/block/new-zlib')
        assert status == 200 and (got['generation'], got['codec']) == (1, 'zlib')
        status, got = client_a.get(f'/block/{POST_ZLIB_ID}')
        assert status == 200 and (got['generation'], got['codec']) == (1, 'zlib')
        self.log('station A forced restart preserved restore, receipts and later switch')

        # Byte-identical package re-send returns the original descriptor and
        # keeps every post-restore capture and setting switch.
        status, desc_again = client_a.put_package(f'/restore/{token}', pkg)
        assert status == 200 and desc_again == descriptor, (status, desc_again)
        status, status_body = client_a.get('/status')
        assert status == 200 and status_body == {'generation': 2, 'codec': 'raw'}, status_body
        status, got = client_a.get('/block/after-restore-raw')
        assert status == 200 and decode(
            got['codec'], bytes.fromhex(got['data']), got['size'], got['checksum']
        ) == after_a_wave
        status, got = client_a.get('/block/new-zlib')
        assert status == 200 and (got['generation'], got['codec']) == (1, 'zlib')
        self.log('identical package re-send is idempotent and preserves post-restore state')

        # A different valid package (the source's newer gen-2 point) is 409 on
        # the already restored station, addressed by its own token.
        status, d2 = self.client.post_empty('/recovery-point/rp-0002')
        assert status == 200 and d2['count'] == RAW_PREFIX_COUNT + 1 + 1 + EXTRA_RAW_COUNT
        assert d2['generation'] == 2 and d2['codec'] == 'raw', d2
        pkg2 = self.fetch_package(f'/recovery-point/rp-0002')
        status, body = client_a.put_package(f'/restore/{d2["token"]}', pkg2)
        assert status == 409, (status, body)
        # Path/package token disagreement is 409 even with a valid package.
        status, body = client_a.put_package(f'/restore/{"c" * 32}', pkg)
        assert status == 409, (status, body)
        self.log('different valid package and token mismatch both return 409')

        # 8. Fresh station B: malformed packages are 400 and never apply.
        station_b, client_b, addr_b, dir_b = self.start_station('station-b')
        bad_uploads = [
            ('empty', f'/restore/{token}', b''),
            ('garbage', f'/restore/{token}', b'this is not an ndjson package\n'),
            ('truncated', f'/restore/{token}', pkg[:len(pkg) - 5000]),
        ]
        # Tamper one checksum in an otherwise valid package.
        tampered_lines = pkg.decode('utf-8').split('\n')
        block_line = json.loads(tampered_lines[1])
        block_line['checksum'] = '0' * 64
        tampered_lines[1] = json.dumps(block_line, separators=(',', ':'))
        tampered_pkg = ('\n'.join(tampered_lines)).encode('utf-8')
        bad_uploads.append(('bad-checksum', f'/restore/{token}', tampered_pkg))
        # Descriptor generation 0 but a block carrying generation 1 -> 400.
        small_wave = struct.pack('<hh', 1234, -1234)
        small_checksum = hashlib.sha256(small_wave).hexdigest()
        evil_desc = {'id': 'evil', 'token': 'd' * 32, 'generation': 0,
                     'codec': 'raw', 'count': 1}
        evil_block = {'id': 'evil-block', 'generation': 1, 'codec': 'raw',
                      'data': small_wave.hex(), 'size': len(small_wave),
                      'checksum': small_checksum}
        evil_pkg = (json.dumps(evil_desc, separators=(',', ':')) + '\n'
                    + json.dumps(evil_block, separators=(',', ':')) + '\n').encode()
        bad_uploads.append(('generation-too-high', f'/restore/{"d" * 32}', evil_pkg))
        # Valid package addressed with a mismatching path token -> 409.
        bad_uploads.append(('token-mismatch', f'/restore/{"e" * 32}', pkg))
        for label, path, raw in bad_uploads:
            status, _headers, payload = client_b.put_bytes(path, raw)
            expected = 409 if label == 'token-mismatch' else 400
            assert status == expected, (label, status, payload[:300])
            status, st = client_b.get('/status')
            assert status == 200 and st == {'generation': 0, 'codec': 'raw'}, (label, st)
            status, _ = client_b.get('/block/r00000')
            assert status == 404, (label, 'package block became readable after rejection')
        self.log('malformed/invalid packages rejected with 400; token mismatch 409; library stays empty')

        # 9. Held-tail race: upload the same package with its tail withheld;
        #    confirm ordinary block ``resident`` first; completing the upload
        #    must return 409 and leave resident readable with no package data.
        held = HeldUpload(addr_b, f'/restore/{token}', pkg, len(pkg) - 4096)
        time.sleep(0.5)  # let the server block reading the withheld tail
        resident_wave = wave(777001)
        status, body = client_b.post('/block/resident', {'samples': resident_wave.hex()})
        assert status == 200 and body == {'generation': 0, 'codec': 'raw'}, (status, body)
        status, got = client_b.get('/block/resident')
        assert status == 200
        assert decode(got['codec'], bytes.fromhex(got['data']),
                      got['size'], got['checksum']) == resident_wave
        held.send_tail()
        status_code, response_payload = held.read_response()
        held.close()
        assert status_code == 409, (status_code, response_payload[:300])
        error_body = json.loads(response_payload.decode('utf-8'))
        assert 'error' in error_body, error_body
        status, got = client_b.get('/block/resident')
        assert status == 200
        assert decode(got['codec'], bytes.fromhex(got['data']),
                      got['size'], got['checksum']) == resident_wave
        for package_id in ('r00000', 'r02047', POST_ZLIB_ID, SWITCH_RAW_NEW_ID):
            status, _ = client_b.get(f'/block/{package_id}')
            assert status == 404, (package_id, status)
        status, st = client_b.get('/status')
        assert st == {'generation': 0, 'codec': 'raw'}, st
        self.log('held-tail upload lost the freshness race: 409, resident kept, package absent')

        # 10. Long valid prefix upload then SIGKILL the replacement: reopen is
        #     still empty and usable.
        station_c, client_c, addr_c, dir_c = self.start_station('station-c')
        upload = HeldUpload(addr_c, f'/restore/{token}', pkg, 3_000_000)
        time.sleep(0.5)
        self.kill(station_c)
        upload.close()
        station_c, client_c, addr_c, dir_c = self.start_station('station-c')
        status, st = client_c.get('/status')
        assert status == 200 and st == {'generation': 0, 'codec': 'raw'}, st
        status, _ = client_c.get('/block/r00000')
        assert status == 404
        probe_wave = wave(888001)
        status, body = client_c.post('/block/probe-after-kill',
                                     {'samples': probe_wave.hex()})
        assert status == 200 and body == {'generation': 0, 'codec': 'raw'}, (status, body)
        status, got = client_c.get('/block/probe-after-kill')
        assert status == 200
        assert decode(got['codec'], bytes.fromhex(got['data']),
                      got['size'], got['checksum']) == probe_wave
        self.log('killed mid-prefix restore left the reopened station empty and writable')

        self.log('ACCEPTANCE PASSED')
        self.log(f'artifacts remain under {self.run_dir}')
        return 0

    def cleanup(self):
        self.terminate_all()


def main():
    parser = argparse.ArgumentParser()
    parser.parse_args()
    acceptance = Acceptance()
    try:
        return acceptance.run()
    except Exception:
        traceback.print_exc()
        print(f'run directory: {acceptance.run_dir}', file=sys.stderr)
        for log_path in sorted(acceptance.run_dir.rglob('*.log')):
            print(f'--- {log_path.relative_to(acceptance.run_dir)} ---', file=sys.stderr)
            print(log_path.read_text(errors='replace')[-12000:], file=sys.stderr)
        return 1
    finally:
        acceptance.cleanup()


if __name__ == '__main__':
    raise SystemExit(main())
