"""Trusted-network capture and independent reader services."""

import argparse
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.error import URLError
from urllib.request import Request, urlopen

from blocks import Conflict, FORMATS, Store, decode, validate_id


def request(address, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    query = Request(f'http://{address}{path}', data=data, headers={'Content-Type': 'application/json'})
    with urlopen(query, timeout=4) as response:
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
    def __init__(self, store, readers):
        self.store = store
        self.readers = readers

    def activate(self, message):
        codec, generation = message.get('codec'), message.get('generation')
        if codec not in FORMATS or type(generation) is not int:
            raise ValueError('invalid format activation')
        if codec != 'raw' and (not self.readers or any(
                codec not in request(reader, '/capabilities')['formats'] for reader in self.readers)):
            raise Conflict('reader compatibility check failed')
        return self.store.activate(generation, codec)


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
            if self.command == 'GET' and path.startswith('/block/'):
                return backend.store.fetch(path.removeprefix('/block/'))
            if self.command == 'POST' and path == '/activate':
                return backend.activate(self.body())
            if self.command == 'POST' and path.startswith('/block/'):
                samples = self.body().get('samples')
                if not isinstance(samples, str):
                    raise ValueError('expected hex samples')
                return backend.store.capture(path.removeprefix('/block/'), bytes.fromhex(samples))
        raise KeyError(path)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('mode', choices=('capture', 'reader'))
    parser.add_argument('--port', type=int, default=8080)
    parser.add_argument('--bind', default='127.0.0.1')
    parser.add_argument('--db')
    parser.add_argument('--readers', nargs='*', default=[])
    parser.add_argument('--source')
    parser.add_argument('--state')
    parser.add_argument('--ready', action='store_true')
    args = parser.parse_args()
    if args.mode == 'capture':
        if not args.db:
            parser.error('capture needs --db')
        backend = Capture(Store(args.db), args.readers)
    else:
        if not args.source or not args.state:
            parser.error('reader needs --source and --state')
        backend = Reader(args.source, args.state, args.ready)
    with ThreadingHTTPServer((args.bind, args.port), Handler) as server:
        server.backend = backend
        server.serve_forever()


if __name__ == '__main__':
    main()
