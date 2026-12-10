"""SQLite capture store with a transactional write-format boundary."""

import hashlib
import re
import sqlite3
import zlib
from contextlib import closing, contextmanager

MAX_BYTES = 4096
FORMATS = ('raw', 'zlib')


class Conflict(ValueError):
    pass


def validate_id(block_id):
    if not re.fullmatch(r'[a-zA-Z0-9_-]{1,40}', block_id):
        raise ValueError('invalid block ID')


def validate_samples(data):
    if not 2 <= len(data) <= MAX_BYTES or len(data) % 2:
        raise ValueError('expected 1–2048 signed 16-bit samples')


def decode(codec, encoded, size, checksum):
    if type(size) is not int or not 2 <= size <= MAX_BYTES or size % 2:
        raise ValueError('invalid block size')
    if codec == 'raw':
        data = encoded
    elif codec == 'zlib':
        stream = zlib.decompressobj()
        try:
            data = stream.decompress(encoded, size + 1)
        except zlib.error as error:
            raise ValueError('invalid zlib block') from error
        if not stream.eof or stream.unused_data or stream.unconsumed_tail:
            raise ValueError('incomplete or overlong zlib block')
    else:
        raise ValueError('unsupported block encoding')
    if len(data) != size or hashlib.sha256(data).hexdigest() != checksum:
        raise ValueError('block integrity check failed')
    return data


class Store:
    def __init__(self, path):
        self.path = path
        with closing(self.connect()) as db:
            if db.execute('PRAGMA journal_mode=WAL').fetchone()[0] != 'wal':
                raise RuntimeError('requires SQLite WAL')
            db.executescript('''
                CREATE TABLE IF NOT EXISTS settings (
                    id INTEGER PRIMARY KEY CHECK (id = 1), generation INTEGER, codec TEXT
                );
                INSERT OR IGNORE INTO settings VALUES (1, 0, 'raw');
                CREATE TABLE IF NOT EXISTS blocks (
                    id TEXT PRIMARY KEY, generation INTEGER, codec TEXT, data BLOB, size INTEGER, checksum TEXT
                );
            ''')

    def connect(self):
        db = sqlite3.connect(self.path, timeout=5)
        db.execute('PRAGMA synchronous=FULL')
        return db

    @contextmanager
    def writer(self):
        with closing(self.connect()) as db, db:
            db.execute('BEGIN IMMEDIATE')
            yield db

    @staticmethod
    def setting(db):
        generation, codec = db.execute('SELECT generation, codec FROM settings').fetchone()
        return {'generation': generation, 'codec': codec}

    def status(self):
        with closing(self.connect()) as db:
            return self.setting(db)

    def activate(self, expected, codec):
        if type(expected) is not int or codec not in FORMATS:
            raise ValueError('invalid format activation')
        with self.writer() as db:
            current = self.setting(db)
            if current['generation'] != expected:
                raise Conflict('stale writer generation')
            if current['codec'] != codec:
                db.execute('UPDATE settings SET generation = generation + 1, codec = ?', (codec,))
            return self.setting(db)

    @staticmethod
    def block(db, block_id):
        row = db.execute('SELECT generation, codec, data, size, checksum FROM blocks WHERE id = ?', (block_id,)).fetchone()
        if row is None:
            raise KeyError(block_id)
        return dict(zip(('generation', 'codec', 'data', 'size', 'checksum'), row))

    def fetch(self, block_id):
        validate_id(block_id)
        with closing(self.connect()) as db:
            result = self.block(db, block_id)
        return {**result, 'data': result['data'].hex()}

    def capture(self, block_id, samples):
        validate_id(block_id)
        validate_samples(samples)
        with self.writer() as db:
            try:
                prior = self.block(db, block_id)
            except KeyError:
                current = self.setting(db)
                codec = current['codec']
                encoded = zlib.compress(samples) if codec == 'zlib' else samples
                db.execute('INSERT INTO blocks VALUES (?, ?, ?, ?, ?, ?)', (
                    block_id, current['generation'], codec, encoded, len(samples), hashlib.sha256(samples).hexdigest()))
                return current
            if decode(prior['codec'], prior['data'], prior['size'], prior['checksum']) != samples:
                raise Conflict('block ID already bound to different samples')
            return {'generation': prior['generation'], 'codec': prior['codec']}
