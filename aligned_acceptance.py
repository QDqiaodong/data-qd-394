#!/usr/bin/env python3
"""End-to-end operational acceptance for two-lane aligned capture.

Rehearses the incident contract from the task specification with real
subprocesses, TCP, forced SIGKILL restarts and an independent reference
mapping::

    * two lanes each confirm 2048 contiguous 4096-byte raw blocks with their
      own sampling ticks;
    * a candidate clock rolls lane ``a`` back by two samples and lane ``b`` by
      one inside their respective last blocks;
    * the tail six-point window is queried under the starting clock;
    * lane ``a`` is completed with a zlib suffix block (after the ordinary
      codec rollout behind a ready reader) while lane ``b`` is still missing,
      so activating the original candidate returns ``409 {"error":"gap"}``;
    * a forced restart preserves the candidate and the zlib setting; lane
      ``b``'s zlib suffix is then completed and the original candidate number
      is activated while capture and window reads continue;
    * rollback overlap tie-breaking (largest local index wins), lane
      separation, every original block/receipt and the old reader path are
      verified;
    * after a second forced restart the capture process's ``rchar`` from cold
      start through the first complete aligned window response stays at or
      below 14 MiB.

    python3 -B aligned_acceptance.py
"""

from __future__ import annotations

import argparse
import bisect
import json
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

BLOCKS_PER_LANE = 2048
SAMPLE_BYTES = 4096
SAMPLES_PER_BLOCK = SAMPLE_BYTES // 2          # 2048 signed-16 samples
TICK_STEP = SAMPLES_PER_BLOCK
LAST_BLOCK_TICK = (BLOCKS_PER_LANE - 1) * TICK_STEP   # 4192256
LAST_LOCAL = BLOCKS_PER_LANE * TICK_STEP - 1          # 4194303
SUFFIX_TICK = BLOCKS_PER_LANE * TICK_STEP            # 4194304
WINDOW_START = LAST_LOCAL - 4                        # 4194299 ("four before end")
WINDOW_COUNT = 6
OVERLAP_START = LAST_BLOCK_TICK - 3                  # 4192253, covers the overlap
OVERLAP_COUNT = 5
CAL_ID = 'cal-0001'
PENDING_ID = 'cal-0002'
RCHAR_BUDGET = 14 * 1024 * 1024
WRITE_DEADLINE = 5.0

CALIBRATION = {
    # The last segment starts at each lane's final bulk block and shifts the
    # whole last block (and any later suffix) back by two / one public samples.
    'a': [[0, 0], [LAST_BLOCK_TICK, -2]],
    'b': [[0, 0], [LAST_BLOCK_TICK, -1]],
}


def wave(sequence: int) -> bytes:
    """Deterministic, distinct, incompressible 4,096-byte signed-16 waveform."""
    out = bytearray()
    x = (sequence * 2654435761 + 0x9E3779B9) & 0xFFFFFFFF
    while len(out) < SAMPLE_BYTES:
        x ^= (x << 13) & 0xFFFFFFFF
        x ^= x >> 17
        x ^= (x << 5) & 0xFFFFFFFF
        x &= 0xFFFFFFFF
        out += struct.pack('<I', x)
    return bytes(out[:SAMPLE_BYTES])


def reference_window(lane_blocks, segments, start, count):
    """Independent oracle: piecewise translation with max-local tie-break.

    ``lane_blocks`` is a sorted list of ``(tick, raw_sample_bytes)`` covering
    that lane's confirmed intervals.  Returns the expected raw sample bytes for
    public positions ``start .. start+count-1``.
    """
    ticks = [tick for tick, _data in lane_blocks]
    segment_starts = [item[0] for item in segments]
    result = bytearray()
    for public in range(start, start + count):
        best = None  # (local_index, two sample bytes)
        for index, (segment_start, offset) in enumerate(segments):
            local = public - offset
            if local < 0 or local > (1 << 31) - 1:
                continue
            if local < segment_start:
                continue
            if index + 1 < len(segments) and local >= segment_starts[index + 1]:
                continue
            position = bisect.bisect_right(ticks, local) - 1
            if position < 0:
                continue
            tick, data = lane_blocks[position]
            sample_count = len(data) // 2
            if not tick <= local < tick + sample_count:
                continue
            offset_in_block = local - tick
            chunk = data[offset_in_block * 2:offset_in_block * 2 + 2]
            if best is None or local > best[0]:
                best = (local, chunk)
        assert best is not None, f'oracle found a gap at public position {public}'
        result.extend(best[1])
    return bytes(result)


def read_rchar(pid: int):
    try:
        with open(f'/proc/{pid}/io', 'r', encoding='ascii') as handle:
            for line in handle:
                if line.startswith('rchar:'):
                    return int(line.split()[1])
    except FileNotFoundError:
        return None
    return None


class HttpClient:
    def __init__(self, address: str):
        self.address = address

    def json(self, method, path, body=None, timeout=60.0):
        if body is not None:
            data = json.dumps(body).encode()
            headers = {'Content-Type': 'application/json'}
        else:
            data = None
            headers = {}
        request = Request(
            f'http://{self.address}{path}', data=data, method=method, headers=headers
        )
        try:
            with urlopen(request, timeout=timeout) as response:
                payload = response.read()
                status = response.status
        except HTTPError as error:
            payload = error.read()
            status = error.code
        try:
            parsed = json.loads(payload.decode('utf-8')) if payload else None
        except json.JSONDecodeError:
            parsed = None
        return status, parsed, payload


class Acceptance:
    def __init__(self):
        self.run_dir = Path(tempfile.mkdtemp(prefix='wave-aligned-accept-'))
        self.library_dir = self.run_dir / 'library'
        self.library_dir.mkdir(parents=True)
        self.db = self.library_dir / 'blocks.sqlite'
        self.port = self._free_port()
        self.reader_port = self._free_port()
        self.address = f'127.0.0.1:{self.port}'
        self.reader_address = f'127.0.0.1:{self.reader_port}'
        self.client = HttpClient(self.address)
        self.processes: list[subprocess.Popen] = []
        # lane -> list of (tick, wave bytes) in confirmation order.
        self.lane_data: dict[str, list[tuple[int, bytes]]] = {'a': [], 'b': []}
        self.receipts: dict[str, dict] = {}

    @staticmethod
    def _free_port() -> int:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind(('127.0.0.1', 0))
            return sock.getsockname()[1]

    def log(self, message: str):
        print(f'[aligned-accept] {message}', flush=True)

    def start_reader(self):
        log = open(self.run_dir / 'reader.log', 'wb')
        process = subprocess.Popen(
            [sys.executable, '-B', str(PROJECT / 'http_service.py'), 'reader',
             '--source', self.address,
             '--state', str(self.run_dir / 'reader-capability'),
             '--ready', '--bind', '127.0.0.1', '--port', str(self.reader_port)],
            cwd=str(PROJECT), stdout=log, stderr=subprocess.STDOUT,
        )
        self.processes.append(process)
        deadline = time.monotonic() + 20
        reader_client = HttpClient(self.reader_address)
        while time.monotonic() < deadline:
            try:
                status, body, _ = reader_client.json('GET', '/capabilities', timeout=2)
                if status == 200 and 'zlib' in body['formats']:
                    self.log(f'old reader ready at {self.reader_address}')
                    return process
            except Exception:
                pass
            time.sleep(0.025)
        raise RuntimeError('reader did not become ready')

    def start_capture(self, tag: str) -> subprocess.Popen:
        log = open(self.run_dir / f'capture-{tag}.log', 'wb')
        process = subprocess.Popen(
            [sys.executable, '-B', str(PROJECT / 'http_service.py'), 'capture',
             '--db', str(self.db), '--aligned',
             '--readers', self.reader_address,
             '--bind', '127.0.0.1', '--port', str(self.port)],
            cwd=str(PROJECT), stdout=log, stderr=subprocess.STDOUT,
        )
        self.processes.append(process)
        self.wait_ready()
        self.log(f'aligned capture [{tag}] ready pid={process.pid} at {self.address}')
        return process

    def wait_ready(self, timeout: float = 30.0):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            try:
                status, body, _ = self.client.json('GET', '/status', timeout=2)
                if status == 200:
                    return body
            except Exception as error:  # connection refused while booting
                last = error
            time.sleep(0.025)
        raise RuntimeError(f'capture did not become ready: {last!r}')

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

    def paired_write(self, block_id, data: bytes, lane: str, tick: int,
                     *, expect_status: int = 200):
        started = time.perf_counter()
        status, body, _ = self.client.json(
            'POST', f'/block/{block_id}',
            {'samples': data.hex(), 'lane': lane, 'tick': tick},
            timeout=WRITE_DEADLINE,
        )
        elapsed = time.perf_counter() - started
        assert status == expect_status, (block_id, lane, tick, status, body)
        if status == 200:
            assert set(body) == {'generation', 'codec'}, (block_id, body)
            assert elapsed <= WRITE_DEADLINE, (block_id, elapsed)
            self.receipts[block_id] = dict(body)
            self.lane_data[lane].append((tick, data))
        return body, elapsed

    def assert_window(self, start: int, count: int, clock: str | None,
                     calibration: dict | None, *, expected_status: int = 200):
        status, body, raw = self.client.json(
            'GET', f'/aligned?start={start}&count={count}', timeout=30
        )
        if expected_status != 200:
            assert status == expected_status, (start, count, status, raw[:200])
            return body
        assert status == 200, (start, count, status, raw[:300])
        assert set(body) == {'clock', 'a', 'b'}, body
        if clock is not None:
            assert body['clock'] == clock, body
        assert len(body['a']) == count * 4 and len(body['b']) == count * 4, body
        if calibration is not None:
            for lane, key in (('a', 'a'), ('b', 'b')):
                expected = reference_window(
                    self.lane_data[lane], calibration[lane], start, count
                )
                actual = bytes.fromhex(body[key])
                assert actual == expected, (
                    f'lane {lane} window start={start} count={count} mismatch'
                )
        return body

    def run_cli_exclusion_checks(self):
        self.log('checking --aligned mutual exclusion at CLI level')
        db = str(self.run_dir / 'cli-check.sqlite')
        volume_a = str(self.run_dir / 'vol-a')
        volume_b = str(self.run_dir / 'vol-b')
        volume_c = str(self.run_dir / 'vol-c')
        bad_commands = [
            ['--recovery-points'],
            ['--replica-volumes', volume_a, volume_b, volume_c],
            ['--archive', 'http://127.0.0.1:8090', '--pending-blocks', '2'],
            ['--window-blocks', '1024', '--pool-blocks', '1026'],
            ['--relocate-to', str(self.run_dir / 'relocated.sqlite')],
        ]
        for extra in bad_commands:
            result = subprocess.run(
                [sys.executable, '-B', str(PROJECT / 'http_service.py'), 'capture',
                 '--db', db, '--aligned', *extra],
                cwd=str(PROJECT), stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                timeout=20,
            )
            assert result.returncode == 2, (extra, result.returncode,
                                             result.stderr.decode(errors='replace'))
            assert b'--aligned cannot combine' in result.stderr, result.stderr
        # --aligned alone parses far enough to fail only on the busy port? It
        # binds successfully on an ephemeral port via --port 0; just check the
        # help-adjacent parse path is accepted by starting the real run below.
        self.log('CLI exclusions rejected with exit code 2')

    def run(self):
        self.log(f'run directory: {self.run_dir}')
        self.run_cli_exclusion_checks()
        self.start_reader()
        capture = self.start_capture('1')

        status = self.wait_ready()
        assert status == {'generation': 0, 'codec': 'raw'}, status

        # 1. Two lanes, each 2048 contiguous 4096-byte raw blocks.
        started = time.monotonic()
        for lane in ('a', 'b'):
            for i in range(BLOCKS_PER_LANE):
                block_id = f'{lane}{i:05d}'
                data = wave(100000 + i + (0 if lane == 'a' else 500000))
                receipt, _elapsed = self.paired_write(
                    block_id, data, lane, i * TICK_STEP
                )
                assert receipt == {'generation': 0, 'codec': 'raw'}, (block_id, receipt)
            self.log(f'lane {lane}: {BLOCKS_PER_LANE} raw paired blocks confirmed')
        self.log(f'bulk confirmation elapsed {time.monotonic() - started:.1f}s')
        assert len(self.lane_data['a']) == BLOCKS_PER_LANE
        assert len(self.lane_data['b']) == BLOCKS_PER_LANE

        # Original read paths still return the raw samples and generation.
        for block_id, lane, index in [('a00000', 'a', 0), ('a02047', 'a', 2047),
                                      ('b02047', 'b', 2047)]:
            status, body, _ = self.client.json('GET', f'/block/{block_id}')
            assert status == 200 and body['codec'] == 'raw' and body['generation'] == 0
            expected = self.lane_data[lane][index][1]
            assert decode(body['codec'], bytes.fromhex(body['data']),
                          body['size'], body['checksum']) == expected
            rstatus, rbody, _ = HttpClient(self.reader_address).json(
                'GET', f'/samples/{block_id}'
            )
            assert rstatus == 200, (block_id, rstatus, rbody)
            assert rbody == {'samples': expected.hex(), 'codec': 'raw',
                             'generation': 0}, (block_id, rbody)
        self.log('old /block and reader /samples paths return original raw receipts')

        # Same-number replay with identical coordinates and waveform.
        replay_wave = self.lane_data['a'][2047][1]
        status, body, _ = self.client.json(
            'POST', '/block/a02047',
            {'samples': replay_wave.hex(), 'lane': 'a', 'tick': LAST_BLOCK_TICK},
        )
        assert status == 200 and body == {'generation': 0, 'codec': 'raw'}, body
        # Same number, different content / coordinates -> 409.
        status, body, _ = self.client.json(
            'POST', '/block/a02047',
            {'samples': wave(424242).hex(), 'lane': 'a', 'tick': LAST_BLOCK_TICK},
        )
        assert status == 409, (status, body)
        status, body, _ = self.client.json(
            'POST', '/block/a02047',
            {'samples': replay_wave.hex(), 'lane': 'a', 'tick': LAST_BLOCK_TICK + 1},
        )
        assert status == 409, (status, body)
        # Invalid paired fields -> 400.
        status, body, _ = self.client.json(
            'POST', '/block/bad-field',
            {'samples': packed_two().hex(), 'lane': 'x', 'tick': 0},
        )
        assert status == 400, (status, body)

        # 2. Register the candidate calibration (rollback -2 / -1 in the last
        #    block of each lane).
        status, body, _ = self.client.json('PUT', f'/clock/{CAL_ID}', CALIBRATION)
        assert status == 200 and body == {'clock': CAL_ID}, (status, body)
        status, body, _ = self.client.json('PUT', f'/clock/{CAL_ID}', CALIBRATION)
        assert status == 200 and body == {'clock': CAL_ID}, (status, body)
        changed = dict(CALIBRATION)
        changed['a'] = [[0, 0], [LAST_BLOCK_TICK, -3]]
        status, body, _ = self.client.json('PUT', f'/clock/{CAL_ID}', changed)
        assert status == 409, (status, body)
        bad_cal = {'a': [[1, 0]], 'b': [[0, 0]]}  # first segment start must be 0
        status, body, _ = self.client.json('PUT', '/clock/bad-cal', bad_cal)
        assert status == 400, (status, body)
        bad_offset = {'a': [[0, 70000]], 'b': [[0, 0]]}  # offset out of range
        status, body, _ = self.client.json('PUT', '/clock/bad-cal-2', bad_offset)
        assert status == 400, (status, body)
        self.log(f'candidate {CAL_ID} registered with rollback calibration')

        # The last six local samples form a fully covered clock-0 window.
        base_start = LAST_LOCAL - 5
        base_window = self.assert_window(
            base_start, 6, '0', {'a': [[0, 0]], 'b': [[0, 0]]}
        )
        self.log(f'clock-0 tail window verified: {base_window["clock"]}')
        # The narrative six-point window starting four before the end reaches
        # one public position past the raw-only tail under the starting clock.
        status, body, _ = self.client.json(
            'GET', f'/aligned?start={WINDOW_START}&count={WINDOW_COUNT}'
        )
        assert status == 409 and body == {'error': 'gap'}, (status, body)

        # 3. Ordinary zlib rollout behind the ready reader, then complete lane
        #    a's zlib suffix.
        status, body, _ = self.client.json(
            'POST', '/activate', {'codec': 'zlib', 'generation': 0}
        )
        assert status == 200 and body == {'generation': 1, 'codec': 'zlib'}, (status, body)
        a_suffix_wave = wave(700001)
        self.paired_write('a-suf0', a_suffix_wave, 'a', SUFFIX_TICK)
        status, body, _ = self.client.json('GET', '/block/a-suf0')
        assert status == 200 and body['codec'] == 'zlib' and body['generation'] == 1
        rstatus, rbody, _ = HttpClient(self.reader_address).json(
            'GET', '/samples/a-suf0'
        )
        assert rstatus == 200 and rbody['codec'] == 'zlib'
        assert rbody['samples'] == a_suffix_wave.hex()
        self.log('lane a zlib suffix confirmed and readable through the old reader')

        # 4. b is still missing its suffix: activating the original candidate
        #    with the tail window must report gap and leave both clocks fixed.
        status, body, _ = self.client.json(
            'POST', f'/clock/{CAL_ID}/activate',
            {'start': WINDOW_START, 'count': WINDOW_COUNT},
        )
        assert status == 409 and body == {'error': 'gap'}, (status, body)
        status, body, _ = self.client.json('GET', '/status')
        assert body == {'generation': 1, 'codec': 'zlib'}, body
        status, body, _ = self.client.json('PUT', f'/clock/{CAL_ID}', CALIBRATION)
        assert status == 200 and body == {'clock': CAL_ID}, 'candidate lost after gap'
        status, body, _ = self.client.json(
            'POST', f'/clock/{CAL_ID}/activate',
            {'start': WINDOW_START, 'count': 0},
        )
        assert status == 400, (status, body)
        status, body, _ = self.client.json(
            'POST', '/clock/ghost/activate', {'start': 0, 'count': 1}
        )
        assert status == 404, (status, body)
        self.log('gap activation rejected with {"error":"gap"}; candidate intact')

        # 5. Forced restart #1: persistence of blocks, zlib setting and the
        #    pending candidate.
        self.kill(capture)
        capture = self.start_capture('2')
        status = self.wait_ready()
        assert status == {'generation': 1, 'codec': 'zlib'}, status
        status, body, _ = self.client.json('PUT', f'/clock/{CAL_ID}', CALIBRATION)
        assert status == 200 and body == {'clock': CAL_ID}, (status, body)
        status, body, _ = self.client.json('GET', '/block/a02047')
        assert status == 200 and body['codec'] == 'raw' and body['generation'] == 0
        status, body, _ = self.client.json('GET', '/block/a-suf0')
        assert status == 200 and body['codec'] == 'zlib'
        self.log('restart #1 recovered raw blocks, zlib setting and candidate')

        # Complete lane b's zlib suffix after the restart.
        b_suffix_wave = wave(700002)
        self.paired_write('b-suf0', b_suffix_wave, 'b', SUFFIX_TICK)

        # 6. Activate the original candidate while capture writes and window
        #    reads are in flight.  Extra disjoint blocks extend both lanes
        #    past the suffixes; reader threads exercise both clock generations
        #    around the commit.
        extra_plans = {
            'a': [(f'a-x{k}', SUFFIX_TICK + SAMPLES_PER_BLOCK + k * TICK_STEP,
                   wave(800000 + k)) for k in range(4)],
            'b': [(f'b-x{k}', SUFFIX_TICK + SAMPLES_PER_BLOCK + k * TICK_STEP,
                   wave(810000 + k)) for k in range(4)],
        }

        def extra_writer(lane, plans):
            for block_id, tick, data in plans:
                body, _elapsed = self.paired_write(block_id, data, lane, tick)
                assert body == {'generation': 1, 'codec': 'zlib'}, (block_id, body)

        stop_readers = {'stop': False}
        reader_deadline = time.monotonic() + 8.0

        def window_reader():
            # Bounded loop so the rehearsal always joins promptly even if an
            # assertion path leaves the activation phase early.
            while not stop_readers['stop'] and time.monotonic() < reader_deadline:
                status, body, _ = self.client.json(
                    'GET', f'/aligned?start={OVERLAP_START}&count={OVERLAP_COUNT}',
                    timeout=10,
                )
                assert status == 200, (status, body)
                assert len(body['a']) == OVERLAP_COUNT * 4

        with ThreadPoolExecutor(max_workers=6) as pool:
            writers = [pool.submit(extra_writer, lane, plans)
                       for lane, plans in extra_plans.items()]
            readers = [pool.submit(window_reader) for _ in range(3)]
            time.sleep(0.2)
            status, body, _ = self.client.json(
                'POST', f'/clock/{CAL_ID}/activate',
                {'start': WINDOW_START, 'count': WINDOW_COUNT},
            )
            assert status == 200 and body == {'clock': CAL_ID}, (status, body)
            for writer in writers:
                writer.result(timeout=60)
            stop_readers['stop'] = True
            for reader in readers:
                reader.result(timeout=30)
        self.log('candidate activated under concurrent capture and window reads')

        # Active-number retry with a legal window replays the success.
        status, body, _ = self.client.json(
            'POST', f'/clock/{CAL_ID}/activate', {'start': 0, 'count': 128}
        )
        assert status == 200 and body == {'clock': CAL_ID}, (status, body)

        # 7. Verify the tail window byte-for-byte against the independent
        #    reference under the activated candidate (raw bulk + zlib suffix).
        window = self.assert_window(
            WINDOW_START, WINDOW_COUNT, CAL_ID, CALIBRATION
        )
        self.log('tail six-point window matches the reference mapping')

        # 8. Verify the rollback overlap tie-break explicitly: at the two a
        #    overlap positions and the single b overlap position the sample
        #    with the largest local index (the last block's head) must win.
        overlap = self.assert_window(
            OVERLAP_START, OVERLAP_COUNT, CAL_ID, CALIBRATION
        )
        a_overlap = bytes.fromhex(overlap['a'])
        b_overlap = bytes.fromhex(overlap['b'])
        a_last = self.lane_data['a'][2047][1]
        b_last = self.lane_data['b'][2047][1]
        # Public 4192254 (window offset 1): a candidates t=4192254 (block
        # a2046 tail) and t=4192256 (a2047 sample 0) -> latter wins.
        assert a_overlap[2:4] == a_last[0:2], a_overlap.hex()
        # Public 4192255 (window offset 2): winner a2047 sample 1.
        assert a_overlap[4:6] == a_last[2:4], a_overlap.hex()
        # Public 4192255 (window offset 2 in the b window): b2047 sample 0.
        assert b_overlap[4:6] == b_last[0:2], b_overlap.hex()
        self.log('rollback overlap resolves to the latest local samples')

        # Lane separation: every returned pair is explained by that lane's own
        # blocks via the oracle (assert_window already did this); additionally
        # the a and b windows are not byte-identical across the overlap span.
        assert overlap['a'] != overlap['b']

        # 9. Every original bulk block still reads back with its exact waveform
        #    and original raw generation-0 receipt (concurrent verification).
        all_bulk = [
            (f'{lane}{i:05d}', lane, i)
            for lane in ('a', 'b') for i in range(BLOCKS_PER_LANE)
        ]

        def verify_bulk(item):
            block_id, lane, index = item
            status, body, _ = self.client.json('GET', f'/block/{block_id}', timeout=30)
            assert status == 200, (block_id, status)
            expected_wave = self.lane_data[lane][index][1]
            recovered = decode(body['codec'], bytes.fromhex(body['data']),
                               body['size'], body['checksum'])
            assert recovered == expected_wave, block_id
            assert (body['generation'], body['codec']) == (0, 'raw'), block_id
            return block_id

        with ThreadPoolExecutor(max_workers=16) as pool:
            checked = list(pool.map(verify_bulk, all_bulk))
        assert len(checked) == 2 * BLOCKS_PER_LANE
        self.log(f'all {len(checked)} original raw blocks verified with receipts')

        # The suffix blocks keep their zlib generation-1 receipts and the
        # reader still serves them.
        for block_id, lane, wave_data in [
            ('a-suf0', 'a', a_suffix_wave), ('b-suf0', 'b', b_suffix_wave),
        ]:
            status, body, _ = self.client.json('GET', f'/block/{block_id}')
            assert status == 200 and (body['generation'], body['codec']) == (1, 'zlib')
            assert decode(body['codec'], bytes.fromhex(body['data']),
                          body['size'], body['checksum']) == wave_data
            rstatus, rbody, _ = HttpClient(self.reader_address).json(
                'GET', f'/samples/{block_id}'
            )
            assert rstatus == 200 and rbody['samples'] == wave_data.hex(), block_id
        self.log('zlib suffix blocks and reader reads verified')

        # Register a fresh pending candidate so the final restart also proves
        # pending calibration persistence.
        zero_cal = {'a': [[0, 0]], 'b': [[0, 0]]}
        status, body, _ = self.client.json('PUT', f'/clock/{PENDING_ID}', zero_cal)
        assert status == 200 and body == {'clock': PENDING_ID}, (status, body)

        # 10. Second forced restart: cold start and the rchar budget measured
        #     through the first complete aligned window response.
        self.kill(capture)
        capture = self.start_capture('3-rchar')
        pid = capture.pid
        rchar_ready = read_rchar(pid)
        assert rchar_ready is not None
        started = time.monotonic()
        window = self.assert_window(WINDOW_START, WINDOW_COUNT, CAL_ID, CALIBRATION)
        elapsed = time.monotonic() - started
        rchar_done = read_rchar(pid)
        self.log(
            f'cold-start first aligned window: {elapsed * 1000:.1f}ms; '
            f'rchar ready={rchar_ready} ({rchar_ready / 1048576:.2f} MiB), '
            f'after response={rchar_done} ({rchar_done / 1048576:.2f} MiB), '
            f'budget={RCHAR_BUDGET / 1048576:.0f} MiB'
        )
        assert rchar_done <= RCHAR_BUDGET, (
            f'capture rchar {rchar_done} exceeds 14 MiB'
        )
        assert window['clock'] == CAL_ID
        # The pending candidate survived the second forced restart.
        status, body, _ = self.client.json('PUT', f'/clock/{PENDING_ID}', zero_cal)
        assert status == 200 and body == {'clock': PENDING_ID}, (status, body)
        # Current calibration still serves the overlap tie-break after cold boot.
        self.assert_window(OVERLAP_START, OVERLAP_COUNT, CAL_ID, CALIBRATION)
        # A representative original block is readable cold.
        status, body, _ = self.client.json('GET', '/block/a02047')
        assert status == 200 and body['codec'] == 'raw'
        self.log('ACCEPTANCE PASSED')
        self.log(f'artifacts remain under {self.run_dir}')
        return 0


def packed_two() -> bytes:
    return struct.pack('<hh', 1, -1)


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
        acceptance.terminate_all()


if __name__ == '__main__':
    raise SystemExit(main())
