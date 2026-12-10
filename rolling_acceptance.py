#!/usr/bin/env python3
"""End-to-end operational acceptance for the scrolling capture window.

The sequence mirrors the rollout contract exactly, using real subprocesses,
TCP sockets, a forced capture restart, a download paused after its response
headers, per-request data-directory size accounting, and NDJSON verification:

    python3 -B rolling_acceptance.py
"""

from __future__ import annotations

import argparse
import json
import os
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

from blocks import decode  # noqa: E402

WINDOW = 1024
POOL = 1026
SAMPLE_BYTES = 4096
DISK_BUDGET = 12 * 1024 * 1024
WRITE_DEADLINE = 2.0
EXTRA_WRITES = 3200


def wave(sequence: int) -> bytes:
    """Deterministic, distinct 4,096-byte little-endian signed-16 waveform."""
    base = struct.pack('<hh', sequence & 0x7FFF, -(sequence & 0x7FFF))
    filler = struct.pack('<HH', (sequence * 7) & 0xFFFF, (sequence * 13) & 0xFFFF)
    out = bytearray()
    while len(out) < SAMPLE_BYTES:
        out += base + filler
    return bytes(out[:SAMPLE_BYTES])


class HttpClient:
    def __init__(self, address: str):
        self.address = address

    def request(self, method: str, path: str, body=None, timeout: float = 10.0):
        data = json.dumps(body).encode() if body is not None else None
        req = Request(f'http://{self.address}{path}', data=data, method=method,
                      headers={'Content-Type': 'application/json'})
        try:
            with urlopen(req, timeout=timeout) as response:
                payload = response.read()
                return response.status, json.loads(payload)
        except HTTPError as error:
            return error.code, json.loads(error.read().decode())

    def get(self, path, timeout=10.0):
        return self.request('GET', path, timeout=timeout)

    def post(self, path, body, timeout=10.0):
        return self.request('POST', path, body, timeout=timeout)

    def delete(self, path, timeout=10.0):
        return self.request('DELETE', path, timeout=timeout)


class PausedExport:
    """Raw socket client that reads response headers, then holds the body."""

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
        tokens = status_line.split(' ', 2)
        self.status = int(tokens[1])
        self.headers = {}
        for line in header_text.split('\r\n')[1:]:
            if ':' in line:
                name, value = line.split(':', 1)
                self.headers[name.lower().strip()] = value.strip()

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


class Acceptance:
    def __init__(self):
        self.run_dir = Path(tempfile.mkdtemp(prefix='wave-rolling-accept-'))
        self.data_dir = self.run_dir / 'library'
        self.data_dir.mkdir()
        self.db_path = self.data_dir / 'blocks.sqlite'
        self.capture_port = self._free_port()
        self.reader_ports = [self._free_port(), self._free_port()]
        self.address = f'127.0.0.1:{self.capture_port}'
        self.reader_addresses = [f'127.0.0.1:{port}' for port in self.reader_ports]
        self.client = HttpClient(self.address)
        self.processes: list[subprocess.Popen] = []
        # block_id -> list of version dicts in capture order
        self.versions: dict[str, list[dict]] = {}
        # review_id -> ordered list of version dicts frozen at open time
        self.frozen: dict[str, list[dict]] = {}
        self.sequence = 0

    @staticmethod
    def _free_port() -> int:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind(('127.0.0.1', 0))
            return sock.getsockname()[1]

    def log(self, message: str):
        print(f'[accept] {message}', flush=True)

    def start_reader(self, index: int):
        address = self.reader_addresses[index]
        log = open(self.run_dir / f'reader-{index}.log', 'wb')
        command = [
            sys.executable, '-B', str(PROJECT / 'http_service.py'), 'reader',
            '--source', self.address,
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

    def start_capture(self, tag: str):
        log = open(self.run_dir / f'capture-{tag}.log', 'wb')
        command = [
            sys.executable, '-B', str(PROJECT / 'http_service.py'), 'capture',
            '--db', str(self.db_path),
            '--window-blocks', str(WINDOW),
            '--pool-blocks', str(POOL),
            '--bind', '127.0.0.1', '--port', str(self.capture_port),
            '--readers', *self.reader_addresses,
        ]
        process = subprocess.Popen(command, cwd=str(PROJECT),
                                   stdout=log, stderr=subprocess.STDOUT)
        self.processes.append(process)
        self._wait_ready()
        self.log(f'capture [{tag}] ready at {self.address}')
        return process

    def _wait_ready(self, timeout: float = 20.0):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            try:
                status, body = self.client.get('/status', timeout=2.0)
                if status == 200:
                    return body
            except Exception as error:  # process still starting
                last = error
            time.sleep(0.025)
        raise RuntimeError(f'capture did not become ready: {last!r}')

    def kill_capture(self, process: subprocess.Popen):
        self.log(f'forcing SIGKILL pid={process.pid}')
        process.kill()
        process.wait(timeout=10)
        try:
            self.processes.remove(process)
        except ValueError:
            pass

    def block_id(self, index: int) -> str:
        return f'b{index:04d}'

    def current_block(self, block_id: str) -> dict:
        """Fetch the current /block payload for a window block."""
        status, body = self.client.get(f'/block/{block_id}')
        assert status == 200, (block_id, status, body)
        return body

    @staticmethod
    def original_waveform_hex(block: dict) -> str:
        """Recover the original sample bytes exactly as readers must."""
        raw = decode(block['codec'], bytes.fromhex(block['data']),
                     block['size'], block['checksum'])
        return raw.hex()

    def write(self, block_id: str, data: bytes | None = None, *, measure: bool = False):
        if data is None:
            data = wave(self.sequence)
            self.sequence += 1
        started = time.perf_counter()
        status, body = self.client.post(
            f'/block/{block_id}', {'samples': data.hex()}, timeout=10.0
        )
        elapsed = time.perf_counter() - started
        assert status == 200, (block_id, status, body)
        assert elapsed <= WRITE_DEADLINE, (block_id, elapsed)
        receipt = {'generation': body['generation'], 'codec': body['codec']}
        # A write either creates a new version or replays the current one; a
        # replay returns the same receipt and must not append a version.
        prior = self.versions.get(block_id)
        if not prior or prior[-1]['receipt'] != receipt or prior[-1]['hex'] != data.hex():
            self.versions.setdefault(block_id, []).append(
                {'hex': data.hex(), 'receipt': receipt}
            )
        if measure:
            self.assert_disk_budget()
        return receipt, elapsed

    def assert_disk_budget(self):
        total = 0
        for entry in self.data_dir.iterdir():
            if entry.is_file():
                total += entry.stat().st_size
        assert total <= DISK_BUDGET, f'data directory uses {total} bytes > {DISK_BUDGET}'
        return total

    def set_codec(self, codec: str, generation: int):
        status, body = self.client.post(
            '/activate', {'codec': codec, 'generation': generation}
        )
        assert status == 200, (codec, status, body)
        return body

    def run(self):
        self.log(f'run directory: {self.run_dir}')
        # Readers start first and report the zlib capability so format
        # activation inside the scrolling capture behaves exactly as before.
        self.start_capture('1')
        for index in range(len(self.reader_addresses)):
            self.start_reader(index)
        status = self._wait_ready()
        assert status == {'generation': 0, 'codec': 'raw',
                          'window_blocks': WINDOW, 'pool_blocks': POOL}, status

        # 1. Fill the W=1024 window, mixing raw and zlib block encodings.
        for index in range(WINDOW):
            block_id = self.block_id(index)
            if index == WINDOW // 2:
                activated = self.set_codec('zlib', 0)
                assert activated == {'generation': 1, 'codec': 'zlib'}, activated
            if index == WINDOW // 2 + 1:
                activated = self.set_codec('raw', 1)
                assert activated == {'generation': 2, 'codec': 'raw'}, activated
            self.write(block_id)
        assert len(self.versions) == WINDOW
        codecs = {version['receipt']['codec']
                  for versions in self.versions.values() for version in versions}
        assert codecs == {'raw', 'zlib'}, codecs
        self.log(f'filled window with {WINDOW} mixed raw/zlib blocks')

        earliest = self.block_id(0)

        # 2. Open full-window review "full" and earliest-only review "one".
        full_blocks = [self.block_id(i) for i in range(WINDOW)]
        # Snapshot the exact /block payloads at freeze time so the original
        # waveform (decoding zlib where needed) can be recomputed later.
        frozen_payloads = {b: self.current_block(b) for b in full_blocks}

        def freeze_entry(block_id):
            payload = frozen_payloads[block_id]
            return {
                'hex': self.original_waveform_hex(payload),
                'receipt': {'generation': payload['generation'],
                            'codec': payload['codec']},
            }

        status, body = self.client.post('/review/full', {'blocks': full_blocks})
        assert status == 200 and body == {'blocks': full_blocks}, (status, body)
        self.frozen['full'] = [freeze_entry(b) for b in full_blocks]

        status, body = self.client.post('/review/one', {'blocks': [earliest]})
        assert status == 200 and body == {'blocks': [earliest]}, (status, body)
        self.frozen['one'] = [freeze_entry(earliest)]

        # Retry semantics: identical list returns the original result even
        # after blocks leave the window; a different list conflicts.
        status, body = self.client.post('/review/full', {'blocks': full_blocks})
        assert status == 200 and body == {'blocks': full_blocks}
        status, body = self.client.post('/review/one', {'blocks': [self.block_id(1)]})
        assert status == 409, (status, body)
        # Validation and capacity rules.
        for bad in ({}, {'blocks': []}, {'blocks': 'x'}, {'blocks': [1]},
                    {'blocks': [earliest, earliest]}, {'blocks': ['bad id']}):
            status, _ = self.client.post('/review/bad', bad)
            assert status == 400, (bad, status)
        status, _ = self.client.post('/review/missing',
                                     {'blocks': ['never-written-xyz']})
        assert status == 404, status
        # Four open reviews is the hard limit: full + one already hold two
        # slots, so exactly two more fit and the fifth attempt conflicts.
        for extra in ('r2', 'r3'):
            status, _ = self.client.post(f'/review/{extra}',
                                         {'blocks': [self.block_id(2)]})
            assert status == 200, (extra, status)
        status, _ = self.client.post('/review/r4',
                                     {'blocks': [self.block_id(2)]})
        assert status == 409, status
        for extra in ('r2', 'r3'):
            status, _ = self.client.delete(f'/review/{extra}')
            assert status == 200, (extra, status)
        self.log('review open/retry/validation/limit protocol verified')

        # 3. Two more writes scroll the two earliest blocks out of the window.
        self.write(self.block_id(WINDOW))
        self.write(self.block_id(WINDOW + 1))
        for gone in (earliest, self.block_id(1)):
            status, _ = self.client.get(f'/block/{gone}')
            assert status == 404, (gone, status)
            status, _ = self.client.get(f'/samples/{gone}')
            assert status == 404, (gone, status)
        # Reviews still return the frozen original waveform.
        status, body = self.client.get(f'/review/full/{earliest}')
        assert status == 200, status
        assert self.original_waveform_hex(body) == self.frozen['full'][0]['hex']
        status, body = self.client.get(f'/review/one/{earliest}')
        assert status == 200, status
        assert self.original_waveform_hex(body) == self.frozen['one'][0]['hex']
        status, _ = self.client.get(f'/review/one/{self.block_id(1)}')
        assert status == 404, status
        self.log('window eviction hides blocks while frozen reviews stay readable')

        # 4. Reusing the earliest ID must fail with 507: its evicted version
        #    is still pinned by both reviews, so the pool would exceed C.
        replacement = wave(900000)
        status, body = self.client.post(
            f'/block/{earliest}', {'samples': replacement.hex()}
        )
        assert status == 507, (status, body)
        # Nothing changed: the window order and receipts are intact.
        status, current = self.client.get(f'/block/{self.block_id(2)}')
        assert status == 200, status
        assert self.original_waveform_hex(current) == self.original_waveform_hex(
            frozen_payloads[self.block_id(2)])
        status, body = self.client.get(f'/review/one/{earliest}')
        assert self.original_waveform_hex(body) == self.frozen['one'][0]['hex']
        self.log('reusing the review-pinned earliest ID correctly returned 507')

        # 5. Forced restart recovers the window, open reviews and the 507 verdict.
        capture = self.processes[0]
        self.kill_capture(capture)
        self.start_capture('2')
        status, body = self.client.post(
            f'/block/{earliest}', {'samples': replacement.hex()}
        )
        assert status == 507, (status, body)
        for review_id, block in (('full', earliest), ('one', earliest),
                                 ('full', self.block_id(WINDOW - 1))):
            status, got = self.client.get(f'/review/{review_id}/{block}')
            assert status == 200, (review_id, block, status)
            assert self.original_waveform_hex(got) == self.original_waveform_hex(
                frozen_payloads[block])
            assert (got['generation'], got['codec']) == (
                frozen_payloads[block]['generation'],
                frozen_payloads[block]['codec'])
        self.log('forced restart preserved window, reviews and the same 507 result')

        # 6. Start the full export and pause immediately after response headers.
        paused = PausedExport(self.address, '/export/full')
        assert paused.status == 200, paused.status
        assert paused.headers.get('content-type', '').startswith('application/x-ndjson')
        declared_length = int(paused.headers['content-length'])
        self.log(f'export headers received (content-length={declared_length}); pausing body')

        # Only one download at a time.
        status, body = self.client.get('/export/one', timeout=10.0)
        assert status == 409, (status, body)
        status, body = self.client.get('/export/full', timeout=10.0)
        assert status == 409, (status, body)
        # Unknown review cannot be exported.
        paused.close()  # release slot only for this negative probe, then reopen
        status, body = self.client.get('/export/ghost')
        assert status == 404, (status, body)
        paused = PausedExport(self.address, '/export/full')
        assert paused.status == 200

        # 7. Closing full releases its pool-C references immediately; the
        #    paused download keeps no capacity of its own.
        status, body = self.client.delete('/review/full')
        assert status == 200 and body == {'closed': True}, (status, body)
        status, body = self.client.delete('/review/full')  # repeatable
        assert status == 200 and body == {'closed': True}, (status, body)
        status, _ = self.client.get(f'/review/full/{earliest}')
        assert status == 404, status

        # 8. The rejected reuse now succeeds, followed by 3,200 distinct new
        #    4,096-byte blocks, each acknowledged within two seconds while the
        #    download body stays paused and the directory stays under 12 MiB.
        receipt, _ = self.write(earliest, replacement, measure=True)
        assert receipt == {'generation': 2, 'codec': 'raw'}, receipt
        # While the reused ID is still inside the window, the ordinary read
        # endpoints must already serve its new waveform.
        status, body = self.client.get(f'/block/{earliest}')
        assert status == 200 and body['data'] == replacement.hex(), status
        assert (body['generation'], body['codec']) == (2, 'raw')
        for reader in self.reader_addresses:
            status, got = HttpClient(reader).get(f'/samples/{earliest}', timeout=5.0)
            assert status == 200 and got['samples'] == replacement.hex(), (reader, status)
            assert (got['generation'], got['codec']) == (2, 'raw')
            # The block that scrolled out before the reuse stays unreadable.
            status, _ = HttpClient(reader).get(f'/samples/{self.block_id(1)}', timeout=5.0)
            assert status == 404, (reader, status)
        for offset in range(EXTRA_WRITES):
            new_id = f'n{offset:05d}'
            self.write(new_id, measure=True)
            if (offset + 1) % 400 == 0:
                used = self.assert_disk_budget()
                self.log(f'  {offset + 1}/{EXTRA_WRITES} extra blocks; disk={used} bytes')
        final_used = self.assert_disk_budget()
        self.log(f'all extra writes succeeded within budget; final disk={final_used} bytes')

        # 9. Release the paused download and verify every frozen NDJSON row.
        payload = paused.read_all()
        assert len(payload) == declared_length, (len(payload), declared_length)
        lines = payload.decode('utf-8').splitlines()
        assert len(lines) == len(self.frozen['full']) == WINDOW
        for line, expected_block, frozen in zip(lines, full_blocks, self.frozen['full']):
            row = json.loads(line)
            assert set(row) == {'id', 'samples', 'codec', 'generation'}, row
            assert row['id'] == expected_block
            assert row['samples'] == frozen['hex']
            assert row['codec'] == frozen['receipt']['codec']
            assert row['generation'] == frozen['receipt']['generation']
        self.log('paused export delivered every original waveform, order and generation')

        # 10. "one" still serves the original earliest block even though that
        #     block ID has been reused and both its versions left the window.
        status, body = self.client.get(f'/review/one/{earliest}')
        assert status == 200, status
        assert self.original_waveform_hex(body) == self.frozen['one'][0]['hex']
        # The reused version has itself scrolled out by now, so the ordinary
        # read endpoint correctly reports 404 for the ID.
        status, _ = self.client.get(f'/block/{earliest}')
        assert status == 404, status

        # Closed review numbers are reusable: select a block that is still in
        # the window right now (the last of the extra writes).
        reusable_block = f'n{EXTRA_WRITES - 1:05d}'
        status, body = self.client.post('/review/full',
                                        {'blocks': [reusable_block]})
        assert status == 200 and body == {'blocks': [reusable_block]}, (status, body)
        status, body = self.client.get(f'/review/full/{reusable_block}')
        assert status == 200 and body['id'] == reusable_block

        self.log('ACCEPTANCE PASSED')
        self.log(f'artifacts remain under {self.run_dir}')
        return 0

    def cleanup(self):
        for process in list(self.processes):
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)


def main():
    parser = argparse.ArgumentParser()
    parser.parse_args()
    acceptance = Acceptance()
    try:
        return acceptance.run()
    except Exception:
        traceback.print_exc()
        print(f'run directory: {acceptance.run_dir}', file=sys.stderr)
        for log_path in sorted(acceptance.run_dir.glob('capture-*.log')):
            print(f'--- {log_path.name} ---', file=sys.stderr)
            print(log_path.read_text(errors='replace')[-12000:], file=sys.stderr)
        return 1
    finally:
        acceptance.cleanup()


if __name__ == '__main__':
    raise SystemExit(main())
