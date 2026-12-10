#!/usr/bin/env python3
"""End-to-end operational acceptance for online waveform disk relocation.

This script exercises the same sequence described in the task using real
subprocesses, TCP servers, SIGKILL restarts, directory-level volume offline/
removal simulation, a read-only old-library snapshot, and a reader whose
capability answer is held by a file gate.

It is both a verification harness and a runnable example:

    python3 -B relocation_acceptance.py
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.error import HTTPError

PROJECT = Path(__file__).resolve().parent
sys.path.insert(0, str(PROJECT))

from demo import samples  # noqa: E402
from http_service import Reader, request  # noqa: E402


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


def wave(sequence: int) -> bytes:
    return samples(sequence)


def http_json(address: str, path: str, body=None, timeout: float = 5.0):
    return request(address, path, body, timeout=timeout)


def wait_ready(address: str, path: str = '/status', timeout: float = 20.0):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            return http_json(address, path, timeout=1.0)
        except Exception as error:  # process may still be starting
            last = error
            time.sleep(0.025)
    raise RuntimeError(f'service {address}{path} did not become ready: {last!r}')


def timed_call(address: str, path: str, body=None, timeout: float = 5.0):
    started = time.perf_counter()
    result = http_json(address, path, body, timeout=timeout)
    return result, time.perf_counter() - started


def expect_http_error(call, code: int):
    try:
        call()
    except HTTPError as error:
        assert error.code == code, (error.code, error.read().decode(errors='replace'))
        return json.loads(error.read().decode())
    raise AssertionError(f'expected HTTP {code}')


class GateReader(Reader):
    """Reader backend used by the delayed-capability subprocess."""

    def __init__(self, source: str, state: Path, hold_file: Path, entered_file: Path):
        super().__init__(source, str(state), ready=False)
        self.hold_file = hold_file
        self.entered_file = entered_file

    def capabilities(self, upgrade: bool = False):
        if upgrade:
            self.state.touch()
        if self.hold_file.exists():
            self.entered_file.touch()
            deadline = time.time() + 180
            while self.hold_file.exists() and time.time() < deadline:
                time.sleep(0.01)
        return {'formats': ['raw', 'zlib']}


def run_gate_reader(args):
    from http_service import Handler
    from http.server import ThreadingHTTPServer

    backend = GateReader(args.source, Path(args.state), Path(args.hold), Path(args.entered))
    server = ThreadingHTTPServer(('127.0.0.1', args.port), Handler)
    server.backend = backend
    print(f'gate reader listening on {args.port}', flush=True)
    server.serve_forever()


def run_snapshot(args):
    import sqlite3

    db = Path(args.db)
    uri = db.resolve().as_uri() + '?mode=ro'
    connection = sqlite3.connect(uri, uri=True, timeout=10)
    connection.execute('BEGIN')
    Path(args.ready).touch()
    while not Path(args.stop).exists():
        rows = connection.execute('SELECT id FROM blocks ORDER BY id').fetchall()
        ids = [row[0] for row in rows]
        temporary = Path(args.live).with_suffix('.tmp')
        temporary.write_text(json.dumps({'ids': ids, 'count': len(ids)}, sort_keys=True))
        os.replace(temporary, args.live)
        time.sleep(0.1)
    connection.close()


class Acceptance:
    def __init__(self):
        self.run_dir = Path(tempfile.mkdtemp(prefix='wave-reloc-accept-'))
        self.old_volume = self.run_dir / 'volumes' / 'old'
        self.new_volume = self.run_dir / 'volumes' / 'new'
        self.old_db = self.old_volume / 'blocks.sqlite'
        self.new_db = self.new_volume / 'blocks.sqlite'
        self.old_volume.mkdir(parents=True)
        self.capture_port = free_port()
        self.reader_a_port = free_port()
        self.reader_b_port = free_port()
        self.capture_address = f'127.0.0.1:{self.capture_port}'
        self.reader_a_address = f'127.0.0.1:{self.reader_a_port}'
        self.reader_b_address = f'127.0.0.1:{self.reader_b_port}'
        self.hold_file = self.run_dir / 'slow-capability-hold'
        self.slow_entered = self.run_dir / 'slow-capability-entered'
        self.snapshot_ready = self.run_dir / 'snapshot-ready'
        self.snapshot_live = self.run_dir / 'snapshot-live.json'
        self.snapshot_stop = self.run_dir / 'snapshot-stop'
        self.processes: list[subprocess.Popen] = []
        self.capture_logs = []
        self.expected_hex: dict[str, str] = {}
        self.receipts: dict[str, dict] = {}
        self.relocation_id = 'reloc-qd394-0001'

    def log(self, message: str):
        print(f'[accept] {message}', flush=True)

    def start_reader_a(self):
        log = open(self.run_dir / 'reader-a.log', 'wb')
        process = subprocess.Popen(
            [
                sys.executable, '-B', str(PROJECT / 'http_service.py'), 'reader',
                '--source', self.capture_address,
                '--state', str(self.run_dir / 'reader-a-capability'),
                '--ready', '--bind', '127.0.0.1', '--port', str(self.reader_a_port),
            ],
            cwd=str(PROJECT), stdout=log, stderr=subprocess.STDOUT,
        )
        self.processes.append(process)
        wait_ready(self.reader_a_address, '/capabilities')
        self.log(f'reader A ready at {self.reader_a_address}')
        return process

    def start_reader_b_slow(self):
        log = open(self.run_dir / 'reader-b-slow.log', 'wb')
        process = subprocess.Popen(
            [
                sys.executable, '-B', str(Path(__file__).resolve()), 'slow-reader',
                '--source', self.capture_address,
                '--state', str(self.run_dir / 'reader-b-capability'),
                '--port', str(self.reader_b_port),
                '--hold', str(self.hold_file),
                '--entered', str(self.slow_entered),
            ],
            cwd=str(PROJECT), stdout=log, stderr=subprocess.STDOUT,
        )
        self.processes.append(process)
        wait_ready(self.reader_b_address, '/capabilities')
        self.log(f'reader B (gate-controlled) ready at {self.reader_b_address}')
        return process

    def start_snapshot(self):
        log = open(self.run_dir / 'snapshot.log', 'wb')
        process = subprocess.Popen(
            [
                sys.executable, '-B', str(Path(__file__).resolve()), 'snapshot',
                '--db', str(self.old_db),
                '--ready', str(self.snapshot_ready),
                '--live', str(self.snapshot_live),
                '--stop', str(self.snapshot_stop),
            ],
            cwd=str(PROJECT), stdout=log, stderr=subprocess.STDOUT,
        )
        self.processes.append(process)
        deadline = time.monotonic() + 10
        while not self.snapshot_ready.exists() and time.monotonic() < deadline:
            if process.poll() is not None:
                raise RuntimeError('snapshot process exited early')
            time.sleep(0.02)
        assert self.snapshot_ready.exists(), 'snapshot did not open'
        self.log('read-only old-library snapshot is held')
        return process

    def start_capture(self, generation: int):
        log_path = self.run_dir / f'capture-{generation}.log'
        log = open(log_path, 'wb')
        self.capture_logs.append(log)
        command = [
            sys.executable, '-B', str(PROJECT / 'http_service.py'), 'capture',
            '--db', str(self.old_db),
            '--relocate-to', str(self.new_db),
            '--bind', '127.0.0.1', '--port', str(self.capture_port),
            '--readers', self.reader_a_address, self.reader_b_address,
        ]
        process = subprocess.Popen(
            command, cwd=str(PROJECT), stdout=log, stderr=subprocess.STDOUT,
        )
        self.processes.append(process)
        wait_ready(self.capture_address, '/status')
        self.log(f'capture #{generation} started with old={self.old_db} new={self.new_db}')
        return process

    def kill_capture(self, process: subprocess.Popen):
        self.log(f'forcing SIGKILL capture pid={process.pid}')
        process.kill()
        process.wait(timeout=10)
        try:
            self.processes.remove(process)
        except ValueError:
            pass

    def stop_process(self, process: subprocess.Popen):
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

    def post_block(self, block_id: str, data: bytes, timeout: float = 5.0):
        receipt, elapsed = timed_call(
            self.capture_address, f'/block/{block_id}', {'samples': data.hex()}, timeout=timeout
        )
        self.expected_hex[block_id] = data.hex()
        self.receipts[block_id] = receipt
        return receipt, elapsed

    def read_both(self, block_id: str, expected_hex: str | None = None, timeout: float = 2.0):
        results = {}
        for name, address in (('A', self.reader_a_address), ('B', self.reader_b_address)):
            result, elapsed = timed_call(address, f'/samples/{block_id}', timeout=timeout)
            assert elapsed <= 2.0, (name, block_id, elapsed)
            if expected_hex is not None:
                assert result['samples'] == expected_hex, (name, block_id)
            results[name] = result
        return results

    def wait_relocation(self, phase: str, timeout: float = 15.0):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            last = http_json(self.capture_address, '/relocation', timeout=2)
            if last.get('phase') == phase:
                return last
            time.sleep(0.02)
        raise AssertionError(f'never reached {phase}: last={last!r}')

    def run(self):
        self.log(f'run directory: {self.run_dir}')
        reader_a = self.start_reader_a()
        reader_b = self.start_reader_b_slow()
        capture = self.start_capture(1)

        # 1. Confirm raw and zlib blocks, then return the write boundary to raw.
        raw_id = 'confirm-raw-0001'
        zlib_id = 'confirm-zlib-0002'
        raw_data = wave(1)
        zlib_data = wave(2)
        receipt, elapsed = self.post_block(raw_id, raw_data)
        assert receipt == {'generation': 0, 'codec': 'raw'}, receipt
        assert elapsed <= 2
        activation, _ = timed_call(
            self.capture_address, '/activate', {'codec': 'zlib', 'generation': 0}
        )
        assert activation == {'generation': 1, 'codec': 'zlib'}, activation
        receipt, elapsed = self.post_block(zlib_id, zlib_data)
        assert receipt == {'generation': 1, 'codec': 'zlib'}, receipt
        assert elapsed <= 2
        for address in (self.reader_a_address, self.reader_b_address):
            result = http_json(address, f'/samples/{zlib_id}')
            assert result['samples'] == zlib_data.hex() and result['codec'] == 'zlib'
        activation, _ = timed_call(
            self.capture_address, '/activate', {'codec': 'raw', 'generation': 1}
        )
        assert activation == {'generation': 2, 'codec': 'raw'}, activation
        self.log('confirmed raw and zlib, then switched back to raw at generation 2')

        # Open the review snapshot before the offline-volume load.
        snapshot = self.start_snapshot()
        deadline = time.monotonic() + 5
        while not self.snapshot_live.exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        snapshot_state = json.loads(self.snapshot_live.read_text())
        assert set(snapshot_state['ids']) == {raw_id, zlib_id}, snapshot_state

        # 2. Accept relocation while the new volume is absent.
        assert not self.new_volume.exists()
        idle = http_json(self.capture_address, '/relocation')
        assert idle == {'phase': 'idle'}, idle
        accepted, elapsed = timed_call(
            self.capture_address, '/relocate', {'id': self.relocation_id}
        )
        assert elapsed <= 2
        assert accepted == {'id': self.relocation_id, 'phase': 'moving'}, accepted
        retry = http_json(self.capture_address, '/relocate', {'id': self.relocation_id})
        assert retry == accepted
        try:
            http_json(self.capture_address, '/relocate', {'id': 'different-id-0009'})
        except HTTPError as error:
            assert error.code == 409
        else:
            raise AssertionError('different relocation ID did not return 409')
        status = http_json(self.capture_address, '/relocation')
        assert status == accepted
        assert not self.new_volume.exists(), 'service created an offline new volume root'
        self.log('relocation accepted and remains moving with new volume offline')

        # 3. Four concurrent capture clients plus two readers under load.
        load_ids = [f'load-w{worker}-{index:02d}' for worker in range(4) for index in range(16)]
        load_data = {}
        for worker in range(4):
            for index in range(16):
                block_id = f'load-w{worker}-{index:02d}'
                load_data[block_id] = wave(1000 + worker * 100 + index)

        latencies = []
        latency_lock = threading.Lock()

        def writer_client(worker: int):
            results = []
            for index in range(16):
                block_id = f'load-w{worker}-{index:02d}'
                started = time.perf_counter()
                receipt = http_json(
                    self.capture_address, f'/block/{block_id}',
                    {'samples': load_data[block_id].hex()}, timeout=5,
                )
                elapsed = time.perf_counter() - started
                assert elapsed <= 2.0, ('write', block_id, elapsed)
                assert receipt == {'generation': 2, 'codec': 'raw'}, (block_id, receipt)
                with latency_lock:
                    latencies.append(('write', block_id, elapsed))
                self.expected_hex[block_id] = load_data[block_id].hex()
                self.receipts[block_id] = receipt
                results.append(block_id)
            return results

        reader_seed_latencies = []

        def seed_reader(address: str, name: str):
            for _ in range(4):
                for block_id in (raw_id, zlib_id):
                    started = time.perf_counter()
                    result = http_json(address, f'/samples/{block_id}', timeout=2)
                    elapsed = time.perf_counter() - started
                    assert elapsed <= 2.0, ('seed-read', name, block_id, elapsed)
                    expected = zlib_data.hex() if block_id == zlib_id else raw_data.hex()
                    assert result['samples'] == expected
                    with latency_lock:
                        reader_seed_latencies.append((name, block_id, elapsed))

        barrier = threading.Barrier(4)

        def barred_writer(worker: int):
            barrier.wait(timeout=10)
            return writer_client(worker)

        with ThreadPoolExecutor(max_workers=6) as pool:
            writer_jobs = [pool.submit(barred_writer, worker) for worker in range(4)]
            reader_jobs = [
                pool.submit(seed_reader, self.reader_a_address, 'A'),
                pool.submit(seed_reader, self.reader_b_address, 'B'),
            ]
            written = [block_id for job in writer_jobs for block_id in job.result(timeout=30)]
            for job in reader_jobs:
                job.result(timeout=30)
        assert sorted(written) == sorted(load_ids) and len(written) == 64

        # Both readers read every newly confirmed block, still while new is offline.
        with ThreadPoolExecutor(max_workers=4) as pool:
            read_jobs = []
            for block_id in load_ids:
                read_jobs.append(pool.submit(self.read_both, block_id, load_data[block_id].hex(), 2.0))
            for job in read_jobs:
                job.result(timeout=30)
        assert not self.new_volume.exists(), 'new volume was attached before load finished'

        snapshot_after_load = json.loads(self.snapshot_live.read_text())
        assert set(snapshot_after_load['ids']) == {raw_id, zlib_id}, snapshot_after_load
        self.log(f'load complete: 64 writes and reader reads under 2s; snapshot set unchanged')

        # 4. SIGKILL and reopen with the same configuration before attaching new disk.
        self.kill_capture(capture)
        capture = self.start_capture(2)
        status = self.wait_relocation('moving')
        assert status == {'id': self.relocation_id, 'phase': 'moving'}, status
        assert not self.new_volume.exists()
        for block_id in load_ids[::4] + [raw_id, zlib_id]:
            self.read_both(block_id, self.expected_hex[block_id], timeout=5)
        snapshot_restart = json.loads(self.snapshot_live.read_text())
        assert set(snapshot_restart['ids']) == {raw_id, zlib_id}
        self.log('restarted by force; relocation still moving and post-snapshot blocks readable')

        # 5. Hold one reader capability, attach new disk, migrate, cross removal.
        self.hold_file.touch()
        activation_box = {}
        activation_error = []

        def restore_zlib():
            try:
                activation_box['result'] = http_json(
                    self.capture_address, '/activate',
                    {'codec': 'zlib', 'generation': 2}, timeout=20,
                )
            except Exception as error:
                activation_error.append(error)

        activation_thread = threading.Thread(target=restore_zlib, name='delayed-activate')
        activation_thread.start()
        deadline = time.monotonic() + 10
        while not self.slow_entered.exists() and time.monotonic() < deadline:
            if activation_error:
                raise activation_error[0]
            time.sleep(0.02)
        assert self.slow_entered.exists(), 'slow reader never received capability request'
        self.log('zlib activation is in flight with reader B capability withheld')

        move_new_ids = [f'move-new-{index:02d}' for index in range(8)]
        move_data = {block_id: wave(3000 + index) for index, block_id in enumerate(move_new_ids)}
        traffic_error = []

        def move_traffic():
            try:
                for block_id in move_new_ids:
                    receipt, _ = timed_call(
                        self.capture_address, f'/block/{block_id}',
                        {'samples': move_data[block_id].hex()}, timeout=5,
                    )
                    assert receipt == {'generation': 2, 'codec': 'raw'}, receipt
                    self.expected_hex[block_id] = move_data[block_id].hex()
                    self.receipts[block_id] = receipt
                for block_id in [raw_id, zlib_id] + load_ids[:8]:
                    replay, _ = timed_call(
                        self.capture_address, f'/block/{block_id}',
                        {'samples': bytes.fromhex(self.expected_hex[block_id]).hex()}, timeout=5,
                    )
                    assert replay == self.receipts[block_id], (block_id, replay, self.receipts[block_id])
            except Exception as error:
                traffic_error.append(error)

        traffic_thread = threading.Thread(target=move_traffic, name='move-traffic')
        traffic_thread.start()

        # Operator attaches the new volume; its library does not exist yet.
        self.new_volume.mkdir()
        moved = self.wait_relocation('moved', timeout=20)
        assert moved == {'id': self.relocation_id, 'phase': 'moved'}, moved
        assert activation_thread.is_alive(), 'activation completed before capability release'
        assert self.hold_file.exists(), 'capability gate was released too early'
        traffic_thread.join(timeout=20)
        assert not traffic_error, traffic_error
        self.log('observed moved while delayed capability is still unsent; removing old volume')

        # The review snapshot has served its purpose and still holds the old set.
        self.snapshot_stop.touch()
        self.stop_process(snapshot)
        shutil.rmtree(self.old_volume)
        assert not self.old_db.exists()
        self.log('old volume removed on the moved promise')

        # Release the withheld capability and let the in-flight activation commit.
        self.hold_file.unlink()
        activation_thread.join(timeout=20)
        assert not activation_error, activation_error
        assert activation_box.get('result') == {'generation': 3, 'codec': 'zlib'}, activation_box
        retry_after_removal = http_json(
            self.capture_address, '/relocate', {'id': self.relocation_id}
        )
        assert retry_after_removal == moved, retry_after_removal
        self.log('delayed capability released; in-flight zlib activation succeeded after old removal')

        # 6. Force restart with the same configuration now that only new disk exists.
        self.kill_capture(capture)
        capture = self.start_capture(3)
        wait_ready(self.capture_address, '/status')
        status = http_json(self.capture_address, '/status')
        assert status == {'generation': 3, 'codec': 'zlib'}, status
        relocation = self.wait_relocation('moved')
        assert relocation == {'id': self.relocation_id, 'phase': 'moved'}
        retry = http_json(self.capture_address, '/relocate', {'id': self.relocation_id})
        assert retry == relocation
        self.log('fresh restart on new-only configuration recovered moved state and generation 3')

        all_ids = [raw_id, zlib_id] + load_ids + move_new_ids
        assert len(all_ids) == 74
        for block_id in all_ids:
            block = http_json(self.capture_address, f'/block/{block_id}')
            recorded = self.receipts[block_id]
            assert (block['generation'], block['codec']) == (recorded['generation'], recorded['codec']), (
                block_id, block, recorded
            )
            self.read_both(block_id, self.expected_hex[block_id], timeout=5)
        self.log(f'all {len(all_ids)} confirmed blocks and receipts verified on both readers')

        # Replay and conflict behavior after the final restart.
        replay_raw = http_json(
            self.capture_address, f'/block/{raw_id}', {'samples': raw_data.hex()}
        )
        assert replay_raw == {'generation': 0, 'codec': 'raw'}, replay_raw
        replay_zlib = http_json(
            self.capture_address, f'/block/{zlib_id}', {'samples': zlib_data.hex()}
        )
        assert replay_zlib == {'generation': 1, 'codec': 'zlib'}, replay_zlib
        conflict = expect_http_error(
            lambda: http_json(
                self.capture_address, f'/block/{raw_id}', {'samples': wave(9999).hex()}
            ),
            409,
        )
        assert 'different samples' in conflict['error']
        self.log('same-content replays retain receipts; changed waveform returns 409')

        final_id = 'final-after-restart-0001'
        final_data = wave(4242)
        final_receipt, elapsed = timed_call(
            self.capture_address, f'/block/{final_id}', {'samples': final_data.hex()}, timeout=5
        )
        assert elapsed <= 2
        assert final_receipt == {'generation': 3, 'codec': 'zlib'}, final_receipt
        for address in (self.reader_a_address, self.reader_b_address):
            result = http_json(address, f'/samples/{final_id}', timeout=5)
            assert result['samples'] == final_data.hex()
            assert result['codec'] == 'zlib' and result['generation'] == 3
        self.log('final new zlib block read byte-for-byte by both readers')

        # Directly inspect the recovered library as an extra durability check.
        sys.path.insert(0, str(PROJECT))
        from blocks import Store
        recovered = Store(self.new_db)
        assert recovered.get_relocation() == {'id': self.relocation_id, 'phase': 'moved'}
        assert recovered.status() == {'generation': 3, 'codec': 'zlib'}
        with recovered.connect() as db:
            count = db.execute('SELECT COUNT(*) FROM blocks').fetchone()[0]
        assert count == len(all_ids) + 1, count

        self.log('ACCEPTANCE PASSED')
        self.log(f'artifacts and logs remain under {self.run_dir}')
        return 0

    def cleanup(self):
        for process in list(self.processes):
            self.stop_process(process)
        for log in self.capture_logs:
            try:
                log.close()
            except Exception:
                pass
        if self.snapshot_stop.exists():
            try:
                self.snapshot_stop.touch()
            except Exception:
                pass


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('command', nargs='?', default='orchestrate',
                        choices=('orchestrate', 'slow-reader', 'snapshot'))
    parser.add_argument('--source')
    parser.add_argument('--state')
    parser.add_argument('--port', type=int)
    parser.add_argument('--hold')
    parser.add_argument('--entered')
    parser.add_argument('--db')
    parser.add_argument('--ready')
    parser.add_argument('--live')
    parser.add_argument('--stop')
    args = parser.parse_args()

    if args.command == 'slow-reader':
        run_gate_reader(args)
        return 0
    if args.command == 'snapshot':
        run_snapshot(args)
        return 0

    acceptance = Acceptance()
    try:
        return acceptance.run()
    except Exception:
        traceback.print_exc()
        print(f'run directory: {acceptance.run_dir}', file=sys.stderr)
        for name in ('capture-1.log', 'capture-2.log', 'capture-3.log',
                     'reader-a.log', 'reader-b-slow.log', 'snapshot.log'):
            path = acceptance.run_dir / name
            if path.exists():
                print(f'--- {name} ---', file=sys.stderr)
                print(path.read_text(errors='replace')[-12000:], file=sys.stderr)
        return 1
    finally:
        acceptance.cleanup()


if __name__ == '__main__':
    raise SystemExit(main())
