"""Trusted-network capture and independent reader services."""

import argparse
import json
import sqlite3
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.error import URLError
from urllib.request import Request, urlopen

from blocks import Conflict, FORMATS, Store, decode, validate_id
from relocation import RelocationManager


def request(address, path, body=None, timeout=4):
    data = json.dumps(body).encode() if body is not None else None
    query = Request(f'http://{address}{path}', data=data, headers={'Content-Type': 'application/json'})
    with urlopen(query, timeout=timeout) as response:
        return json.load(response)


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

    @property
    def store(self):
        if self.relocation is not None:
            return self.relocation.active
        return self._store

    def _commit(self, operation):
        if self.relocation is None:
            return operation(self.store)
        return self.relocation.commit_write(operation)

    def capture_block(self, block_id, samples_hex):
        validate_id(block_id)
        if not isinstance(samples_hex, str):
            raise ValueError('expected hex samples')
        try:
            samples = bytes.fromhex(samples_hex)
        except ValueError as error:
            raise ValueError('expected hex samples') from error
        return self._commit(lambda store: store.capture(block_id, samples))

    def relocate(self, message):
        if self.relocation is None:
            raise ValueError('relocation target was not configured')
        return self.relocation.accept(message)

    def relocation_status(self):
        if self.relocation is None:
            return {'phase': 'idle'}
        return self.relocation.status()

    def activate(self, message):
        codec, generation = message.get('codec'), message.get('generation')
        if codec not in FORMATS or type(generation) is not int:
            raise ValueError('invalid format activation')
        if codec != 'raw' and (not self.readers or any(
                codec not in request(reader, '/capabilities', timeout=60)['formats']
                for reader in self.readers)):
            raise Conflict('reader compatibility check failed')
        return self._commit(lambda store: store.activate(generation, codec))


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        self.respond()

    def do_POST(self):
        self.respond()

    def respond(self):
        try:
            data = self.route()
            code = 200
        except KeyError:
            code, data = 404, {'error': 'capture or endpoint not found'}
        except Conflict as problem:
            code, data = 409, {'error': str(problem)}
        except (ValueError, RecursionError) as problem:
            code, data = 400, {'error': str(problem)}
        except sqlite3.Error:
            code, data = 500, {'error': 'capture library is unavailable'}
        except (URLError, TimeoutError) as problem:
            code = 404 if getattr(problem, 'code', None) == 404 else 503
            if hasattr(problem, 'close'):
                problem.close()
            data = {'error': 'upstream block not found' if code == 404 else 'upstream unavailable'}
        body = json.dumps(data).encode()
        self.send_response(code)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def body(self):
        size = int(self.headers.get('Content-Length', 0))
        if not 1 <= size <= 10000:
            raise ValueError('invalid request size')
        obj = json.loads(self.rfile.read(size))
        if not isinstance(obj, dict):
            raise ValueError('request must be an object')
        return obj

    def route(self):
        backend = self.server.backend
        path = self.path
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
            if self.command == 'GET' and path == '/relocation':
                return backend.relocation_status()
            if self.command == 'POST' and path == '/relocate':
                return backend.relocate(self.body())
            if self.command == 'GET' and path.startswith('/block/'):
                return backend.store.fetch(path.removeprefix('/block/'))
            if self.command == 'POST' and path == '/activate':
                return backend.activate(self.body())
            if self.command == 'POST' and path.startswith('/block/'):
                payload = self.body()
                return backend.capture_block(
                    path.removeprefix('/block/'), payload.get('samples')
                )
        raise KeyError(path)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('mode', choices=('capture', 'reader'))
    parser.add_argument('--port', type=int, default=8080)
    parser.add_argument('--bind', default='127.0.0.1')
    parser.add_argument('--db')
    parser.add_argument('--relocate-to', dest='relocate_to',
                        help='library path on the independent new volume used by online relocation')
    parser.add_argument('--readers', nargs='*', default=[])
    parser.add_argument('--source')
    parser.add_argument('--state')
    parser.add_argument('--ready', action='store_true')
    args = parser.parse_args()
    if args.mode == 'capture':
        if not args.db:
            parser.error('capture needs --db')
        relocation = None
        if args.relocate_to:
            # The manager must perform recovery before opening --db, so a
            # removed old volume cannot make the restart fail or create an
            # empty replacement library.
            relocation = RelocationManager(args.db, args.relocate_to)
            store = relocation.bootstrap()
        else:
            store = Store(args.db)
        backend = Capture(store, args.readers, relocation)
    else:
        if not args.source or not args.state:
            parser.error('reader needs --source and --state')
        backend = Reader(args.source, args.state, args.ready)
    with ThreadingHTTPServer((args.bind, args.port), Handler) as server:
        server.backend = backend
        server.serve_forever()


if __name__ == '__main__':
    main()
