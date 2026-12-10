"""SQLite capture store with a transactional write-format boundary."""

import hashlib
import json
import re
import sqlite3
import zlib
from contextlib import closing, contextmanager

MAX_BYTES = 4096
FORMATS = ('raw', 'zlib')
MAX_WINDOW_BLOCKS = 1024
MAX_POOL_BLOCKS = 1026
MAX_OPEN_REVIEWS = 4


class Conflict(ValueError):
    pass


class CapacityExceeded(Exception):
    """Raised when a write would grow the retained version pool past C."""


def validate_id(block_id):
    if not isinstance(block_id, str) or not re.fullmatch(r'[a-zA-Z0-9_-]{1,40}', block_id):
        raise ValueError('invalid block or relocation ID')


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
            # executescript() commits any pending transaction, so the default
            # setting is inserted afterwards with its own explicit commit.
            db.executescript('''
                CREATE TABLE IF NOT EXISTS settings (
                    id INTEGER PRIMARY KEY CHECK (id = 1), generation INTEGER, codec TEXT
                );
                CREATE TABLE IF NOT EXISTS blocks (
                    id TEXT PRIMARY KEY, generation INTEGER, codec TEXT, data BLOB, size INTEGER, checksum TEXT
                );
                CREATE TABLE IF NOT EXISTS relocations (
                    id TEXT PRIMARY KEY,
                    phase TEXT NOT NULL CHECK (phase IN ('moving', 'moved')),
                    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
                    updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
                );
            ''')
            if db.execute('SELECT COUNT(*) FROM settings').fetchone()[0] == 0:
                db.execute("INSERT INTO settings VALUES (1, 0, 'raw')")
                db.commit()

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

    def get_relocation(self):
        with closing(self.connect()) as db:
            row = db.execute(
                'SELECT id, phase FROM relocations ORDER BY rowid LIMIT 1'
            ).fetchone()
        return None if row is None else {'id': row[0], 'phase': row[1]}

    def insert_relocation(self, relocation_id):
        validate_id(relocation_id)
        with self.writer() as db:
            db.execute("INSERT INTO relocations (id, phase) VALUES (?, 'moving')", (relocation_id,))
        return {'id': relocation_id, 'phase': 'moving'}

    def set_relocation_phase(self, relocation_id, phase):
        if phase not in ('moving', 'moved'):
            raise ValueError('invalid relocation phase')
        with self.writer() as db:
            cursor = db.execute(
                '''UPDATE relocations
                   SET phase = ?, updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
                   WHERE id = ?''',
                (phase, relocation_id),
            )
            if cursor.rowcount != 1:
                raise KeyError(relocation_id)
        return {'id': relocation_id, 'phase': phase}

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


class RollingStore:
    """Fixed-capacity scrolling capture library.

    Two retention sets share one physical pool of distinct write versions:

    * the window: the most recently confirmed W blocks, kept in first
      confirmation order;
    * open reviews: frozen selections of window blocks that keep their
      exact write versions alive even after the blocks leave the window.

    A block ID can be re-captured once its current version has left the
    window, producing a new independent version.  Every distinct version in
    the union of the two sets occupies one slot of the C-slot pool; the same
    write referenced by several reviews still occupies a single slot.
    """

    def __init__(self, path, window_blocks, pool_blocks):
        if (type(window_blocks) is not int or type(pool_blocks) is not int
                or not 1 <= window_blocks <= MAX_WINDOW_BLOCKS
                or not window_blocks <= pool_blocks <= MAX_POOL_BLOCKS):
            raise ValueError('invalid rolling window configuration')
        self.path = path
        self.window_blocks = window_blocks
        self.pool_blocks = pool_blocks
        with closing(self.connect()) as db:
            if db.execute('PRAGMA journal_mode=WAL').fetchone()[0] != 'wal':
                raise RuntimeError('requires SQLite WAL')
            db.executescript('''
                CREATE TABLE IF NOT EXISTS settings (
                    id INTEGER PRIMARY KEY CHECK (id = 1), generation INTEGER, codec TEXT
                );
                INSERT OR IGNORE INTO settings VALUES (1, 0, 'raw');
                CREATE TABLE IF NOT EXISTS rolling_meta (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    window_blocks INTEGER NOT NULL,
                    pool_blocks INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS rolling_versions (
                    version_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    block_id TEXT NOT NULL,
                    generation INTEGER NOT NULL,
                    codec TEXT NOT NULL,
                    data BLOB NOT NULL,
                    size INTEGER NOT NULL,
                    checksum TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS rolling_window (
                    position INTEGER PRIMARY KEY,
                    version_id INTEGER NOT NULL UNIQUE
                        REFERENCES rolling_versions(version_id)
                );
                CREATE TABLE IF NOT EXISTS reviews (
                    review_id TEXT PRIMARY KEY,
                    state TEXT NOT NULL CHECK (state IN ('open', 'closed')),
                    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
                );
                CREATE TABLE IF NOT EXISTS review_entries (
                    review_id TEXT NOT NULL REFERENCES reviews(review_id),
                    position INTEGER NOT NULL,
                    version_id INTEGER NOT NULL REFERENCES rolling_versions(version_id),
                    block_id TEXT NOT NULL,
                    PRIMARY KEY (review_id, position)
                );
            ''')
            # executescript() commits any open transaction, so the
            # configuration record below needs its own explicit commit to
            # survive the process restart that enforces same-config reopen.
            row = db.execute(
                'SELECT window_blocks, pool_blocks FROM rolling_meta WHERE id = 1'
            ).fetchone()
            if row is None:
                db.execute(
                    'INSERT INTO rolling_meta (id, window_blocks, pool_blocks) VALUES (1, ?, ?)',
                    (window_blocks, pool_blocks),
                )
                db.commit()
            elif row[0] != window_blocks or row[1] != pool_blocks:
                raise Conflict(
                    f'library was opened with --window-blocks {row[0]} --pool-blocks {row[1]}'
                )

    def connect(self):
        db = sqlite3.connect(self.path, timeout=30)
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
            return {
                **self.setting(db),
                'window_blocks': self.window_blocks,
                'pool_blocks': self.pool_blocks,
            }

    @staticmethod
    def _version_row(db, version_id):
        row = db.execute(
            'SELECT block_id, generation, codec, data, size, checksum '
            'FROM rolling_versions WHERE version_id = ?',
            (version_id,),
        ).fetchone()
        if row is None:
            raise KeyError(version_id)
        return dict(zip(('id', 'generation', 'codec', 'data', 'size', 'checksum'), row))

    def _block_payload(self, row):
        return {
            'id': row['id'],
            'generation': row['generation'],
            'codec': row['codec'],
            'data': row['data'].hex(),
            'size': row['size'],
            'checksum': row['checksum'],
        }

    def fetch(self, block_id):
        """The everyday read endpoint: only current window blocks are visible."""
        validate_id(block_id)
        with closing(self.connect()) as db:
            row = db.execute(
                '''SELECT v.version_id
                   FROM rolling_versions v
                   JOIN rolling_window w ON w.version_id = v.version_id
                   WHERE v.block_id = ?
                   ORDER BY w.position DESC LIMIT 1''',
                (block_id,),
            ).fetchone()
            if row is None:
                raise KeyError(block_id)
            return self._block_payload(self._version_row(db, row[0]))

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

    def capture(self, block_id, samples):
        validate_id(block_id)
        validate_samples(samples)
        with self.writer() as db:
            current_version = db.execute(
                '''SELECT v.version_id, v.generation, v.codec, v.data, v.size, v.checksum
                   FROM rolling_versions v
                   JOIN rolling_window w ON w.version_id = v.version_id
                   WHERE v.block_id = ?
                   ORDER BY w.position DESC LIMIT 1''',
                (block_id,),
            ).fetchone()
            if current_version is not None:
                prior = dict(zip(
                    ('version_id', 'generation', 'codec', 'data', 'size', 'checksum'),
                    current_version,
                ))
                # Same ID and same waveform: replay the original receipt and
                # leave window order and every retained version untouched.
                if decode(prior['codec'], prior['data'], prior['size'],
                          prior['checksum']) == samples:
                    return {'generation': prior['generation'], 'codec': prior['codec']}
                # A different waveform on a block still inside the window is a
                # conflict; the ID becomes reusable only once it scrolls out.
                raise Conflict('block ID already bound to different samples')

            setting = self.setting(db)
            codec = setting['codec']
            encoded = zlib.compress(samples) if codec == 'zlib' else samples
            cursor = db.execute(
                'INSERT INTO rolling_versions '
                '(block_id, generation, codec, data, size, checksum) '
                'VALUES (?, ?, ?, ?, ?, ?)',
                (block_id, setting['generation'], codec, encoded,
                 len(samples), hashlib.sha256(samples).hexdigest()),
            )
            version_id = cursor.lastrowid
            max_position = db.execute(
                'SELECT COALESCE(MAX(position), -1) FROM rolling_window'
            ).fetchone()[0]
            db.execute(
                'INSERT INTO rolling_window (position, version_id) VALUES (?, ?)',
                (max_position + 1, version_id),
            )

            # Evict the oldest window entries until the window holds W blocks.
            db.execute(
                '''DELETE FROM rolling_window
                   WHERE position IN (
                       SELECT position FROM rolling_window
                       ORDER BY position ASC
                       LIMIT (SELECT MAX(0, COUNT(*) - ?) FROM rolling_window)
                   )''',
                (self.window_blocks,),
            )
            # Compact positions so first-confirmation order stays gap-free.
            window_ids = [
                row[0]
                for row in db.execute(
                    'SELECT version_id FROM rolling_window ORDER BY position ASC'
                ).fetchall()
            ]
            db.execute('DELETE FROM rolling_window')
            db.executemany(
                'INSERT INTO rolling_window (position, version_id) VALUES (?, ?)',
                enumerate(window_ids),
            )

            # Enforce the shared C-slot pool before garbage collection: the
            # union counts every version referenced by the window OR an open
            # review, so a review-pinned evicted version still occupies a slot.
            # The whole transaction rolls back (raising 507) when the pool
            # cannot fit, leaving the window, order, reviews and receipts
            # unchanged.  All columns are explicitly qualified because an
            # unqualified name would bind to the inner subquery's table.
            retained = db.execute(
                '''SELECT COUNT(*) FROM rolling_versions AS rv
                   WHERE rv.version_id IN (
                       SELECT rw.version_id FROM rolling_window AS rw
                   ) OR rv.version_id IN (
                       SELECT re.version_id FROM review_entries AS re
                       JOIN reviews AS rs ON rs.review_id = re.review_id
                       WHERE rs.state = 'open'
                   )'''
            ).fetchone()[0]
            if retained > self.pool_blocks:
                raise CapacityExceeded(
                    f'retained version pool {retained} exceeds capacity {self.pool_blocks}'
                )

            # The write fits: drop versions that neither the window nor any
            # open review still references (e.g. versions released by a review
            # close since the previous write).
            db.execute(
                '''DELETE FROM rolling_versions AS rv
                   WHERE rv.version_id NOT IN (
                       SELECT rw.version_id FROM rolling_window AS rw
                   ) AND rv.version_id NOT IN (
                       SELECT re.version_id FROM review_entries AS re
                       JOIN reviews AS rs ON rs.review_id = re.review_id
                       WHERE rs.state = 'open'
                   )'''
            )
            return dict(setting)

    @staticmethod
    def _parse_block_list(message):
        if not isinstance(message, dict) or 'blocks' not in message:
            raise ValueError('request must include a blocks list')
        blocks = message['blocks']
        if not isinstance(blocks, list) or not blocks:
            raise ValueError('blocks must be a non-empty list')
        if not all(isinstance(block_id, str) for block_id in blocks):
            raise ValueError('every block ID must be a string')
        for block_id in blocks:
            validate_id(block_id)
        if len(set(blocks)) != len(blocks):
            raise ValueError('blocks must not repeat within one review')
        return blocks

    def open_review(self, review_id, message):
        validate_id(review_id)
        blocks = self._parse_block_list(message)
        with self.writer() as db:
            existing = db.execute(
                'SELECT state FROM reviews WHERE review_id = ?', (review_id,)
            ).fetchone()
            if existing is not None:
                if existing[0] == 'closed':
                    # Closed review numbers are reusable for a fresh review.
                    db.execute('DELETE FROM review_entries WHERE review_id = ?', (review_id,))
                    db.execute('DELETE FROM reviews WHERE review_id = ?', (review_id,))
                else:
                    prior = [
                        row[0]
                        for row in db.execute(
                            'SELECT block_id FROM review_entries WHERE review_id = ? '
                            'ORDER BY position ASC',
                            (review_id,),
                        ).fetchall()
                    ]
                    if prior == blocks:
                        return {'blocks': prior}
                    raise Conflict('review ID already bound to a different block list')

            open_count = db.execute(
                "SELECT COUNT(*) FROM reviews WHERE state = 'open'"
            ).fetchone()[0]
            if open_count >= MAX_OPEN_REVIEWS:
                raise Conflict('too many open reviews')
            if len(blocks) > self.window_blocks:
                raise ValueError('review cannot select more blocks than the window holds')

            selections = []
            for position, block_id in enumerate(blocks):
                row = db.execute(
                    '''SELECT v.version_id
                       FROM rolling_versions v
                       JOIN rolling_window w ON w.version_id = v.version_id
                       WHERE v.block_id = ?
                       ORDER BY w.position DESC LIMIT 1''',
                    (block_id,),
                ).fetchone()
                if row is None:
                    # Any missing block rejects the whole order; nothing was
                    # inserted yet, so the rollback leaves all state intact.
                    raise KeyError(block_id)
                selections.append((position, row[0], block_id))

            db.execute(
                "INSERT INTO reviews (review_id, state) VALUES (?, 'open')", (review_id,)
            )
            db.executemany(
                'INSERT INTO review_entries (review_id, position, version_id, block_id) '
                'VALUES (?, ?, ?, ?)',
                [(review_id, position, version_id, block_id)
                 for position, version_id, block_id in selections],
            )
            return {'blocks': blocks}

    def review_fetch(self, review_id, block_id):
        validate_id(review_id)
        validate_id(block_id)
        with closing(self.connect()) as db:
            state = db.execute(
                'SELECT state FROM reviews WHERE review_id = ?', (review_id,)
            ).fetchone()
            if state is None or state[0] != 'open':
                raise KeyError(review_id)
            row = db.execute(
                '''SELECT v.version_id
                   FROM review_entries e
                   JOIN rolling_versions v ON v.version_id = e.version_id
                   WHERE e.review_id = ? AND e.block_id = ?
                   ORDER BY e.position ASC LIMIT 1''',
                (review_id, block_id),
            ).fetchone()
            if row is None:
                raise KeyError(block_id)
            return self._block_payload(self._version_row(db, row[0]))

    def close_review(self, review_id):
        validate_id(review_id)
        with self.writer() as db:
            existing = db.execute(
                'SELECT state FROM reviews WHERE review_id = ?', (review_id,)
            ).fetchone()
            if existing is None:
                raise KeyError(review_id)
            if existing[0] == 'open':
                db.execute(
                    "UPDATE reviews SET state = 'closed' WHERE review_id = ?", (review_id,)
                )
                # Releasing the review immediately frees its pool-C references.
                db.execute(
                    'DELETE FROM review_entries WHERE review_id = ?', (review_id,)
                )
                db.execute(
                    '''DELETE FROM rolling_versions AS rv
                       WHERE rv.version_id NOT IN (
                           SELECT rw.version_id FROM rolling_window AS rw
                       ) AND rv.version_id NOT IN (
                           SELECT re.version_id FROM review_entries AS re
                           JOIN reviews AS rs ON rs.review_id = re.review_id
                           WHERE rs.state = 'open'
                       )'''
                )
        return {'closed': True}

    def export_review(self, review_id):
        """Snapshot a frozen review as NDJSON rows, in freeze order."""
        validate_id(review_id)
        with closing(self.connect()) as db:
            state = db.execute(
                'SELECT state FROM reviews WHERE review_id = ?', (review_id,)
            ).fetchone()
            if state is None or state[0] != 'open':
                raise KeyError(review_id)
            rows = db.execute(
                '''SELECT v.block_id, v.codec, v.data, v.size, v.checksum, v.generation
                   FROM review_entries e
                   JOIN rolling_versions v ON v.version_id = e.version_id
                   WHERE e.review_id = ?
                   ORDER BY e.position ASC''',
                (review_id,),
            ).fetchall()
        lines = []
        for block_id, codec, encoded, size, checksum, generation in rows:
            # Recover the original waveform bytes: raw blocks store them
            # directly, zlib blocks are decompressed and integrity-checked.
            original = decode(codec, encoded, size, checksum)
            lines.append(json.dumps(
                {'id': block_id, 'samples': original.hex(),
                 'codec': codec, 'generation': generation},
                ensure_ascii=False, separators=(',', ':'),
            ))
        return ('\n'.join(lines) + ('\n' if lines else '')).encode('utf-8')
