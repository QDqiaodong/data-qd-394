"""Trusted-network capture and independent reader services."""

import argparse
import json
import os
import sqlite3
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.error import URLError
from urllib.request import Request, urlopen

from blocks import (
    Conflict,
    FORMATS,
    CapacityExceeded,
    RollingStore,
    Store,
    decode,
    validate_id,
)
from aligned import AlignedStore
from relocation import RelocationManager
from archive import (
    ArchiveCaptureStore,
    ArchiveClient,
    ArchiveCoordinator,
    ArchiveLibrary,
    ArchiveReadFailure,
)
from redundancy import RedundancyUnavailable, ReplicaStore
from recovery import MAX_PACKAGE_BYTES, RecoveryStore


class ExportStream:
    """A frozen NDJSON review export streamed after its headers are sent."""

    content_type = 'application/x-ndjson; charset=utf-8'

    def __init__(self, review_id, payload, on_done):
        self.review_id = review_id
        self._payload = payload
        self._on_done = on_done

    def send(self, write):
        # The response headers are already committed, so a closed review or a
        # reused block ID can no longer affect delivery: write the complete
        # frozen snapshot in chunks.
        view = memoryview(self._payload)
        for offset in range(0, len(view), 65536):
            write(view[offset:offset + 65536])

    def finish(self):
        self._on_done(self.review_id)


class RecoveryPackageStream:
    """A stored recovery NDJSON package served after its success headers."""

    content_type = 'application/x-ndjson; charset=utf-8'

    def __init__(self, payload):
        self._payload = payload

    def send(self, write):
        # The complete package was snapshotted (and for source recovery points
        # stored verbatim) before headers; pausing the client never holds a
        # database transaction or a store lock.
        view = memoryview(self._payload)
        for offset in range(0, len(view), 65536):
            write(view[offset:offset + 65536])

    def finish(self):
        pass


def request(address, path, body=None, timeout=4):
    data = json.dumps(body).encode() if body is not None else None
    query = Request(f'http://{address}{path}', data=data, headers={'Content-Type': 'application/json'})
    with urlopen(query, timeout=timeout) as response:
        return json.load(response)


# Marks an optional paired-block field that was absent from the request.
UNSET = object()


class Reader:
    def __init__(self, source, state, ready=False):
        self.source = source
        self.state = Path(state)
        self.ready = ready

    def capabilities(self, upgrade=False):
        if upgrade:
            self.state.touch()
        return {'formats': list(FORMATS if self.ready or self.state.is_file() else ('raw',))}

    def read(self, block_id):
        validate_id(block_id)
        block = request(self.source, f'/block/{block_id}')
        if block['codec'] not in self.capabilities()['formats']:
            raise Conflict('encoding unavailable on this reader')
        raw = decode(block['codec'], bytes.fromhex(block['data']), block['size'], block['checksum'])
        return {'samples': raw.hex(), 'codec': block['codec'], 'generation': block['generation']}


class Capture:
    def __init__(self, store, readers, relocation=None):
        self._store = store
        self.readers = readers
        self.relocation = relocation
        self.rolling = isinstance(store, RollingStore)
        # Only one in-flight download per review set, and one download at a
        # time overall.  The snapshot is taken and the review's pool-C
        # reference is independent of this registry: closing the review never
        # interrupts a download whose headers were already sent.
        self._export_lock = threading.Lock()
        self._active_exports = set()

    @property
    def store(self):
        if self.relocation is not None:
            return self.relocation.active
        return self._store

    def _commit(self, operation):
        if self.relocation is None:
            return operation(self.store)
        return self.relocation.commit_write(operation)

    def capture_block(self, block_id, samples_hex, lane=UNSET, tick=UNSET):
        validate_id(block_id)
        if lane is not UNSET or tick is not UNSET:
            # Coordinate-bearing posts are only served by the --aligned store;
            # every other deployment keeps the original request contract.
            raise ValueError('lane/tick pairing requires the --aligned capture mode')
        if not isinstance(samples_hex, str):
            raise ValueError('expected hex samples')
        try:
            samples = bytes.fromhex(samples_hex)
        except ValueError as error:
            raise ValueError('expected hex samples') from error
        return self._commit(lambda store: store.capture(block_id, samples))

    def open_review(self, review_id, message):
        return self._commit(lambda store: store.open_review(review_id, message))

    def review_block(self, review_id, block_id):
        return self.store.review_fetch(review_id, block_id)

    def close_review(self, review_id):
        return self._commit(lambda store: store.close_review(review_id))

    def begin_export(self, review_id):
        """Reserve the single global download slot and snapshot the review."""
        with self._export_lock:
            # Only one download at a time, regardless of which review it
            # serves; any concurrent request gets 409 before headers are sent.
            if self._active_exports:
                raise Conflict('another review download is already in progress')
            # Snapshot while holding the slot reservation so the review's
            # frozen bytes are fixed before the success headers are sent.
            payload = self.store.export_review(review_id)
            self._active_exports.add(review_id)
        return ExportStream(review_id, payload, self.end_export)

    def end_export(self, review_id):
        with self._export_lock:
            self._active_exports.discard(review_id)

    def relocate(self, message):
        if self.relocation is None:
            raise ValueError('relocation target was not configured')
        return self.relocation.accept(message)

    def relocation_status(self):
        if self.relocation is None:
            return {'phase': 'idle'}
        return self.relocation.status()

    def redundancy_status(self):
        status = getattr(self.store, 'redundancy_status', None)
        if status is None:
            raise KeyError('/redundancy is only available in --replica-volumes mode')
        return status()

    def repair_redundancy(self):
        repair = getattr(self.store, 'repair_redundancy', None)
        if repair is None:
            raise KeyError('/redundancy/repair is only available in --replica-volumes mode')
        return repair()

    def activate(self, message):
        codec, generation = message.get('codec'), message.get('generation')
        if codec not in FORMATS or type(generation) is not int:
            raise ValueError('invalid format activation')
        if codec != 'raw' and (not self.readers or any(
                codec not in request(reader, '/capabilities', timeout=60)['formats']
                for reader in self.readers)):
            raise Conflict('reader compatibility check failed')
        return self._commit(lambda store: store.activate(generation, codec))

    def fetch_block(self, block_id):
        return self.store.fetch(block_id)

    def archive_status(self, block_id):
        raise KeyError(block_id)


class ArchiveCaptureBackend(Capture):
    """Capture running with --archive URL --pending-blocks N."""

    def __init__(self, store, coordinator, readers=None):
        super().__init__(store, readers or [])
        self.coordinator = coordinator
        # The store asks the coordinator to re-read verified archived blocks.
        store.archived_fetcher = coordinator.fetch_archived

    def capture_block(self, block_id, samples_hex, lane=UNSET, tick=UNSET):
        receipt = super().capture_block(block_id, samples_hex, lane, tick)
        # Delivery is asynchronous and never part of confirmation; kick the
        # event-driven worker immediately (the dispatcher also rescans).
        self.coordinator.submit(block_id)
        self.coordinator.kick()
        return receipt

    def archive_status(self, block_id):
        return self.store.archive_status(block_id)

    def close_archive(self):
        self.coordinator.close()


class ArchiveServerBackend:
    """Independent long-term archive process: archive --db PATH."""

    def __init__(self, db_path):
        self.library = ArchiveLibrary(db_path)

    def status(self):
        return {'mode': 'archive', 'blocks': self.library.count()}

    def put_archive(self, block_id, body):
        return self.library.put(block_id, body)

    def get_archive(self, block_id):
        return self.library.get(block_id)

    def close(self):
        pass


class RecoveryCapture(Capture):
    """Capture running with ``--recovery-points``."""

    recovery_enabled = True

    def create_recovery_point(self, recovery_id):
        return self._commit(lambda store: store.create_recovery_point(recovery_id))

    def recovery_package(self, recovery_id):
        return RecoveryPackageStream(self._store.get_recovery_package(recovery_id))

    def restore_package(self, token, raw):
        return self._commit(lambda store: store.restore_package(token, raw))


class AlignedCapture(Capture):
    """Ordinary single-library capture with two-lane tick alignment."""

    aligned_enabled = True

    def capture_block(self, block_id, samples_hex, lane=UNSET, tick=UNSET):
        if lane is UNSET and tick is UNSET:
            # The original capture request shape keeps working unchanged.
            return super().capture_block(block_id, samples_hex)
        if lane is UNSET or tick is UNSET:
            raise ValueError('paired block requires both lane and tick')
        if not isinstance(samples_hex, str):
            raise ValueError('expected hex samples')
        try:
            samples = bytes.fromhex(samples_hex)
        except ValueError as error:
            raise ValueError('expected hex samples') from error
        return self._commit(
            lambda store: store.capture_aligned(block_id, samples, lane, tick)
        )

    def put_clock(self, clock_id, message):
        return self._commit(lambda store: store.put_clock(clock_id, message))

    def activate_clock(self, clock_id, message):
        return self._commit(lambda store: store.activate_clock(clock_id, message))

    def aligned_window(self, request_path):
        # Read-only snapshot; no write serialization is needed beyond the
        # store's single read transaction.
        return self.store.aligned_window(request_path)


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        self.respond()

    def do_POST(self):
        self.respond()

    def do_PUT(self):
        self.respond()

    def do_DELETE(self):
        self.respond()

    def respond(self):
        try:
            data = self.route()
            code = 200
        except KeyError:
            code, data = 404, {'error': 'capture or endpoint not found'}
        except CapacityExceeded as problem:
            code, data = 507, {'error': str(problem)}
        except Conflict as problem:
            code, data = 409, {'error': str(problem)}
        except ArchiveReadFailure as problem:
            code, data = 503, {'error': str(problem)}
        except RedundancyUnavailable as problem:
            code, data = 503, {'error': str(problem)}
        except (ValueError, RecursionError) as problem:
            code, data = 400, {'error': str(problem)}
        except sqlite3.Error:
            code, data = 500, {'error': 'capture library is unavailable'}
        except (URLError, TimeoutError) as problem:
            code = 404 if getattr(problem, 'code', None) == 404 else 503
            if hasattr(problem, 'close'):
                problem.close()
            data = {'error': 'upstream block not found' if code == 404 else 'upstream unavailable'}
        if isinstance(data, (ExportStream, RecoveryPackageStream)):
            stream = data
            body = stream._payload
            self.send_response(code)
            self.send_header('Content-Type', stream.content_type)
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            try:
                stream.send(self.wfile.write)
            except (BrokenPipeError, ConnectionResetError):
                # The downloader may pause or disconnect; the frozen snapshot
                # stays valid for a fresh request once the slot is released.
                pass
            finally:
                stream.finish()
            return
        body = json.dumps(data).encode()
        self.send_response(code)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def body(self, max_size=10000):
        size = int(self.headers.get('Content-Length', 0))
        if not 1 <= size <= max_size:
            raise ValueError('invalid request size')
        obj = json.loads(self.rfile.read(size))
        if not isinstance(obj, dict):
            raise ValueError('request must be an object')
        return obj

    def raw_body(self, max_size):
        """Read exactly the declared raw body, bounded and fully materialized.

        A short read (peer closed mid-upload) is a 400; callers parse and
        validate before touching the database, so an interrupted upload leaves
        the target library untouched.
        """
        try:
            size = int(self.headers.get('Content-Length', 0))
        except (TypeError, ValueError) as error:
            raise ValueError('invalid request size') from error
        if not isinstance(size, int) or size <= 0 or size > max_size:
            raise ValueError('invalid request size')
        body = self.rfile.read(size)
        if len(body) != size:
            raise ValueError('request body is incomplete')
        return body

    def discard_small_body(self, max_size=65536):
        """Consume an optional small request body so keep-alive stays framed.

        Recovery-point creation is contracted to an empty body; clients that
        nevertheless send a tiny JSON object are tolerated rather than leaving
        unread bytes on the connection.
        """
        try:
            size = int(self.headers.get('Content-Length', 0))
        except (TypeError, ValueError):
            return
        if 0 < size <= max_size:
            self.rfile.read(size)

    def route(self):
        backend = self.server.backend
        path = self.path
        if isinstance(backend, ArchiveServerBackend):
            if self.command == 'GET' and path == '/status':
                return backend.status()
            if path.startswith('/archive/'):
                block_id = path.removeprefix('/archive/')
                if self.command == 'PUT':
                    return backend.put_archive(block_id, self.body(max_size=65536))
                if self.command == 'GET':
                    return backend.get_archive(block_id)
            raise KeyError(path)
        if isinstance(backend, Reader):
            if self.command == 'GET' and path == '/capabilities':
                return backend.capabilities()
            if self.command == 'POST' and path == '/upgrade':
                return backend.capabilities(upgrade=True)
            if self.command == 'GET' and path.startswith('/samples/'):
                return backend.read(path.removeprefix('/samples/'))
        else:
            if self.command == 'GET' and path == '/status':
                return backend.store.status()
            if getattr(backend, 'recovery_enabled', False):
                if self.command == 'POST' and path.startswith('/recovery-point/'):
                    # The contract is an empty body; do not run the JSON body
                    # parser (which rejects Content-Length: 0).
                    self.discard_small_body()
                    return backend.create_recovery_point(
                        path.removeprefix('/recovery-point/')
                    )
                if self.command == 'GET' and path.startswith('/recovery-point/'):
                    return backend.recovery_package(
                        path.removeprefix('/recovery-point/')
                    )
                if self.command == 'PUT' and path.startswith('/restore/'):
                    token = path.removeprefix('/restore/')
                    package = self.raw_body(MAX_PACKAGE_BYTES)
                    return backend.restore_package(token, package)
            if self.command == 'GET' and path == '/redundancy':
                return backend.redundancy_status()
            if self.command == 'POST' and path == '/redundancy/repair':
                return backend.repair_redundancy()
            if self.command == 'GET' and path == '/relocation':
                return backend.relocation_status()
            if self.command == 'POST' and path == '/relocate':
                return backend.relocate(self.body())
            if self.command == 'GET' and path.startswith('/archive-status/'):
                return backend.archive_status(path.removeprefix('/archive-status/'))
            if getattr(backend, 'aligned_enabled', False):
                route_path = self.path.split('?', 1)[0]
                if self.command == 'PUT' and route_path.startswith('/clock/'):
                    clock_id = route_path.removeprefix('/clock/')
                    return backend.put_clock(clock_id, self.body(max_size=65536))
                if (self.command == 'POST' and route_path.startswith('/clock/')
                        and route_path.endswith('/activate')):
                    clock_id = route_path[len('/clock/'):-len('/activate')]
                    return backend.activate_clock(clock_id, self.body())
                if self.command == 'GET' and route_path == '/aligned':
                    return backend.aligned_window(self.path)
            if self.command == 'GET' and path.startswith('/export/'):
                return backend.begin_export(path.removeprefix('/export/'))
            if self.command == 'GET' and path.startswith('/block/'):
                return backend.fetch_block(path.removeprefix('/block/'))
            if self.command == 'POST' and path == '/activate':
                return backend.activate(self.body())
            if self.command == 'POST' and path.startswith('/review/'):
                suffix = path.removeprefix('/review/')
                return backend.open_review(suffix, self.body(max_size=65536))
            if self.command == 'DELETE' and path.startswith('/review/'):
                return backend.close_review(path.removeprefix('/review/'))
            if self.command == 'GET' and path.startswith('/review/'):
                review_id, _, block_id = path.removeprefix('/review/').partition('/')
                if not block_id:
                    raise KeyError(path)
                return backend.review_block(review_id, block_id)
            if self.command == 'POST' and path.startswith('/block/'):
                payload = self.body(max_size=16384)
                lane = payload['lane'] if 'lane' in payload else UNSET
                tick = payload['tick'] if 'tick' in payload else UNSET
                return backend.capture_block(
                    path.removeprefix('/block/'), payload.get('samples'), lane, tick
                )
        raise KeyError(path)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('mode', choices=('capture', 'reader', 'archive'))
    parser.add_argument('--port', type=int, default=8080)
    parser.add_argument('--bind', default='127.0.0.1')
    parser.add_argument('--db')
    parser.add_argument('--relocate-to', dest='relocate_to',
                        help='library path on the independent new volume used by online relocation')
    parser.add_argument('--replica-volumes', nargs='+', default=None,
                        metavar='VOLUME',
                        help='enable three-volume waveform replication using exactly three distinct directories')
    parser.add_argument('--readers', nargs='*', default=[])
    parser.add_argument('--source')
    parser.add_argument('--state')
    parser.add_argument('--ready', action='store_true')
    parser.add_argument('--window-blocks', type=int, default=None,
                        help='enable scrolling mode retaining the most recent W blocks')
    parser.add_argument('--pool-blocks', type=int, default=None,
                        help='scrolling mode capacity C shared by the window and open reviews')
    parser.add_argument('--archive', default=None,
                        help='long-term archive base URL, e.g. http://127.0.0.1:8090')
    parser.add_argument('--pending-blocks', type=int, default=None,
                        help='archive handoff local slot count N (1 <= N <= 64)')
    parser.add_argument('--recovery-points', action='store_true',
                        help='enable bounded durable recovery points and /restore support')
    parser.add_argument('--aligned', action='store_true',
                        help='enable two-lane tick pairing, clock calibration and /aligned on the plain single library')
    args = parser.parse_args()
    replica_volumes = None
    if args.replica_volumes is not None:
        replica_volumes = []
        for raw_volume in args.replica_volumes:
            # Also tolerate a comma-separated single --replica-volumes=A,B,C.
            replica_volumes.extend(part for part in raw_volume.split(',') if part)
        replica_keys = [os.path.normcase(os.path.abspath(path)) for path in replica_volumes]
        if len(replica_volumes) != 3 or len(set(replica_keys)) != 3:
            parser.error('--replica-volumes requires exactly three distinct volume directories')

    if args.mode == 'archive':
        if not args.db:
            parser.error('archive needs --db')
        backend = ArchiveServerBackend(args.db)
    elif args.mode == 'capture':
        if not args.db:
            parser.error('capture needs --db')
        archive_mode = args.archive is not None or args.pending_blocks is not None
        if args.aligned:
            # Aligned pairing is the plain single SQLite/WAL deployment plus
            # lane coordinates and clock state; every other topology keeps
            # its own behaviour and must not share this flag.
            if args.recovery_points:
                parser.error('--aligned cannot combine with --recovery-points')
            if replica_volumes is not None:
                parser.error('--aligned cannot combine with --replica-volumes')
            if archive_mode:
                parser.error('--aligned cannot combine with --archive/--pending-blocks')
            if args.window_blocks is not None or args.pool_blocks is not None:
                parser.error('--aligned cannot combine with scrolling windows')
            if args.relocate_to:
                parser.error('--aligned cannot combine with --relocate-to')
            store = AlignedStore(args.db)
            backend = AlignedCapture(store, args.readers)
        elif args.recovery_points:
            # Recovery-points mode is the plain single-library deployment plus
            # snapshots; it must stay mutually exclusive with every other
            # storage topology.
            if replica_volumes is not None:
                parser.error('--recovery-points cannot combine with --replica-volumes')
            if archive_mode:
                parser.error('--recovery-points cannot combine with --archive/--pending-blocks')
            if args.window_blocks is not None or args.pool_blocks is not None:
                parser.error('--recovery-points cannot combine with scrolling windows')
            if args.relocate_to:
                parser.error('--recovery-points cannot combine with --relocate-to')
            store = RecoveryStore(args.db)
            backend = RecoveryCapture(store, args.readers)
        elif replica_volumes is not None:
            if archive_mode:
                parser.error('--replica-volumes cannot combine with --archive/--pending-blocks')
            if args.window_blocks is not None or args.pool_blocks is not None:
                parser.error('--replica-volumes cannot combine with scrolling windows')
            if args.relocate_to:
                parser.error('--replica-volumes cannot combine with --relocate-to')
            store = ReplicaStore(args.db, replica_volumes)
            backend = Capture(store, args.readers)
        elif archive_mode:
            if args.archive is None or args.pending_blocks is None:
                parser.error('--archive and --pending-blocks must be provided together')
            if not 1 <= args.pending_blocks <= 64:
                parser.error('--pending-blocks must satisfy 1 <= N <= 64')
            if args.window_blocks is not None or args.pool_blocks is not None:
                parser.error('archive handoff mode cannot combine with scrolling windows')
            if args.relocate_to:
                parser.error('archive handoff mode cannot combine with relocation')
            store = ArchiveCaptureStore(args.db, args.archive, args.pending_blocks)
            coordinator = ArchiveCoordinator(store, ArchiveClient(store.archive_url))
            coordinator.start()
            backend = ArchiveCaptureBackend(store, coordinator, args.readers)
        elif args.window_blocks is not None or args.pool_blocks is not None:
            rolling = True
            if args.window_blocks is None or args.pool_blocks is None:
                parser.error('scrolling mode needs both --window-blocks and --pool-blocks')
            if not 1 <= args.window_blocks <= 1024:
                parser.error('--window-blocks must satisfy 1 <= W <= 1024')
            if not args.window_blocks <= args.pool_blocks <= 1026:
                parser.error('--pool-blocks must satisfy W <= C <= 1026')
            if args.relocate_to:
                parser.error('scrolling mode runs on a single volume and cannot relocate')
            # RollingStore itself revalidates the pair and rejects a library
            # previously opened with a different configuration.
            store = RollingStore(args.db, args.window_blocks, args.pool_blocks)
            relocation = None
            backend = Capture(store, args.readers, relocation)
        elif args.relocate_to:
            # The manager must perform recovery before opening --db, so a
            # removed old volume cannot make the restart fail or create an
            # empty replacement library.
            relocation = RelocationManager(args.db, args.relocate_to)
            store = relocation.bootstrap()
            backend = Capture(store, args.readers, relocation)
        else:
            relocation = None
            store = Store(args.db)
            backend = Capture(store, args.readers, relocation)
    else:
        if not args.source or not args.state:
            parser.error('reader needs --source and --state')
        backend = Reader(args.source, args.state, args.ready)
    with ThreadingHTTPServer((args.bind, args.port), Handler) as server:
        server.backend = backend
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            close = getattr(backend, 'close_archive', None) or getattr(backend, 'close', None)
            if callable(close):
                close()


if __name__ == '__main__':
    main()
