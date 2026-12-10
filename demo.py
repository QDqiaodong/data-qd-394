import struct
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from http.server import ThreadingHTTPServer
from pathlib import Path
from threading import Barrier, Thread
from urllib.error import HTTPError, URLError

from blocks import Store
from http_service import Capture, Handler, Reader, request


def samples(index):
    return struct.pack('<hh', index, -index) * 48


def rejected(call):
    try:
        call()
    except HTTPError as error:
        with error:
            assert error.code == 409
    else:
        raise AssertionError('conflicting operation unexpectedly succeeded')


def wait(address, path):
    deadline = time.monotonic() + 8
    while True:
        try:
            request(address, path)
            return
        except (URLError, TimeoutError):
            if time.monotonic() >= deadline:
                raise
            time.sleep(.05)


def scenario(source, readers):
    wait(source, '/status')
    for reader in readers:
        wait(reader, '/capabilities')
    def write(index, raw=None):
        data = samples(index) if raw is None else raw
        return request(source, f'/block/capture-{index}', {'samples': data.hex()})
    def activate():
        return request(source, '/activate', {'codec': 'zlib', 'generation': 0})
    receipts = {0: write(0)}
    assert receipts[0] == {'codec': 'raw', 'generation': 0}
    rejected(activate)
    assert request(source, '/status') == receipts[0]
    print('Reader compatibility rejected zlib before second upgrade; capture stayed raw')
    assert request(readers[1], '/upgrade', {}) == {'formats': ['raw', 'zlib']}

    start = Barrier(5, timeout=6)
    def client(worker):
        before = 1 + worker * 10
        written = {before: write(before)}
        start.wait()
        for index in range(before + 1, before + 10):
            written[index] = write(index)
        return written
    with ThreadPoolExecutor(max_workers=4) as pool:
        jobs = [pool.submit(client, worker) for worker in range(4)]
        start.wait()
        assert activate() == {'codec': 'zlib', 'generation': 1}
        for job in jobs:
            receipts.update(job.result(timeout=16))
    receipts[41] = write(41)
    assert receipts[41] == {'codec': 'zlib', 'generation': 1}
    assert len(receipts) == 42
    assert write(0) == receipts[0]
    rejected(lambda: write(0, samples(100)))
    rejected(activate)
    for reader in readers:
        for index, receipt in receipts.items():
            result = request(reader, f'/samples/capture-{index}')
            assert result == {**receipt, 'samples': samples(index).hex()}
    assert len(request(source, '/block/capture-41')['data']) < len(samples(41).hex())
    print('All 42 acknowledged captures decoded byte-for-byte on both readers; original receipt replayed')


@contextmanager
def local(backend):
    with ThreadingHTTPServer(('127.0.0.1', 0), Handler) as server:
        server.backend = backend
        thread = Thread(target=server.serve_forever, kwargs={'poll_interval': .02})
        thread.start()
        try:
            yield f'127.0.0.1:{server.server_port}'
        finally:
            server.shutdown()
            thread.join()


def main(addresses=()):
    if len(addresses) == 3:
        scenario(addresses[0], addresses[1:])
    elif not addresses:
        with tempfile.TemporaryDirectory() as temp, ExitStack() as stack:
            root = Path(temp)
            capture = Capture(Store(root / 'capture.sqlite'), [])
            source = stack.enter_context(local(capture))
            capture.readers = [stack.enter_context(local(Reader(source, root / str(n), ready=n == 0))) for n in range(2)]
            scenario(source, capture.readers)
    else:
        raise SystemExit('usage: demo.py [CAPTURE READER_A READER_B]')


if __name__ == '__main__':
    main(sys.argv[1:])
