"""Durable recovery points and independent station restore.

A capture station started with ``--recovery-points`` keeps the ordinary single
SQLite/WAL library (same ``blocks``/``settings`` tables, same receipts and read
endpoints) and additionally records at most ``MAX_RECOVERY_POINTS`` recovery
points.  Each recovery point is one atomic, internally consistent NDJSON
snapshot of *every* confirmed block and the active write setting at the
serialization instant of ``POST /recovery-point/{id}``.  The rendered package
is stored verbatim, so a forced restart replays the exact same package even
after the source has switched encoding and confirmed many newer blocks.

A replacement station is a fresh ``--recovery-points`` library.
``PUT /restore/{token}`` accepts the whole NDJSON package: every line is
strictly parsed and waveform-verified before any database change, and the
blocks plus the descriptor write setting are applied in one transaction.
Only a library that has never captured, switched setting, created a recovery
point or been restored can receive a package; a byte-identical re-send is the
single idempotent replay and preserves everything done after the restore.
"""

from __future__ import annotations

import hashlib
import json
import re
import secrets
import sqlite3
import zlib
from contextlib import closing

from blocks import (
    Conflict,
    CapacityExceeded,
    FORMATS,
    decode,
    validate_id,
    validate_samples,
    Store,
)

MAX_RECOVERY_BLOCKS = 8192
MAX_RECOVERY_POINTS = 8
MAX_PACKAGE_BYTES = 80 * 1024 * 1024

TOKEN_RE = re.compile(r'^[0-9a-f]{32}$')
DESCRIPTOR_KEYS = frozenset(('id', 'token', 'generation', 'codec', 'count'))
BLOCK_LINE_KEYS = frozenset(('id', 'generation', 'codec', 'data', 'size', 'checksum'))
DEFAULT_SETTING = {'generation': 0, 'codec': 'raw'}


def new_token() -> str:
    """A cross-library unique 32-character lowercase hex token (128 bits)."""
    return secrets.token_hex(16)


def descriptor_json(descriptor: dict) -> bytes:
    return json.dumps(
        descriptor, ensure_ascii=False, separators=(',', ':')
    ).encode('utf-8')


def render_package(descriptor: dict, block_rows) -> bytes:
    """Render the canonical UTF-8 NDJSON recovery package.

    The first line is the descriptor; every following line is the original
    ``GET /block/{id}`` object (``generation``/``codec``/hex ``data``/
    ``size``/``checksum``) plus its ``id``.  Every line, including the last,
    is terminated by LF.  ``block_rows`` is an iterable of mappings with keys
    ``id, generation, codec, data`` (bytes), ``size, checksum`` in confirmation
    order.
    """
    lines = [descriptor_json(descriptor).decode('utf-8')]
    for row in block_rows:
        line = {
            'id': row['id'],
            'generation': row['generation'],
            'codec': row['codec'],
            'data': bytes(row['data']).hex(),
            'size': row['size'],
            'checksum': row['checksum'],
        }
        lines.append(json.dumps(line, ensure_ascii=False, separators=(',', ':')))
    return ('\n'.join(lines) + '\n').encode('utf-8')


def _nonneg_int(value) -> bool:
    return type(value) is int and not isinstance(value, bool) and value >= 0


def parse_package(raw: bytes, path_token: str | None = None):
    """Parse and fully validate a recovery package.

    Returns ``(descriptor, blocks)`` where ``blocks`` is a list of tuples
    ``(block_id, generation, codec, encoded_bytes, size, checksum)`` in file
    order.  Structural/integrity problems raise ``ValueError`` (HTTP 400); a
    path/package token mismatch raises ``Conflict`` (HTTP 409).  Nothing here
    touches the database, so a rejected upload can never partially apply.
    """
    if not isinstance(raw, (bytes, bytearray)) or len(raw) == 0:
        raise ValueError('recovery package is empty')
    if len(raw) > MAX_PACKAGE_BYTES:
        raise ValueError('recovery package exceeds the 80 MiB limit')
    try:
        text = bytes(raw).decode('utf-8')
    except UnicodeDecodeError as error:
        raise ValueError('recovery package is not valid UTF-8') from error

    # Canonical packages terminate every line with LF; a final LF produces a
    # trailing empty split element which is the expected terminator.  A
    # missing final LF is tolerated for hand-built senders, but blank lines
    # and other line-shape problems are rejected.
    parts = text.split('\n')
    if parts and parts[-1] == '':
        lines = parts[:-1]
    else:
        lines = parts
    if not lines or any(line == '' for line in lines):
        raise ValueError('recovery package must be non-empty NDJSON with one object per line')

    try:
        descriptor = json.loads(lines[0])
    except json.JSONDecodeError as error:
        raise ValueError(f'invalid recovery descriptor line: {error.msg}') from error
    if not isinstance(descriptor, dict) or frozenset(descriptor) != DESCRIPTOR_KEYS:
        raise ValueError('recovery descriptor must contain exactly id, token, generation, codec and count')
    recovery_id = descriptor['id']
    token = descriptor['token']
    generation = descriptor['generation']
    codec = descriptor['codec']
    count = descriptor['count']
    validate_id(recovery_id)
    if not isinstance(token, str) or not TOKEN_RE.fullmatch(token):
        raise ValueError('recovery token must be 32 lowercase hex characters')
    if not _nonneg_int(generation):
        raise ValueError('descriptor generation must be a non-negative integer')
    if codec not in FORMATS:
        raise ValueError('descriptor codec is unsupported')
    if not _nonneg_int(count):
        raise ValueError('descriptor count must be a non-negative integer')

    # The path token is the restore addressing key and must name exactly the
    # package being uploaded; this is a 409, not a malformed-package 400.
    if path_token is not None and path_token != token:
        raise Conflict('restore path token does not match the recovery package token')

    block_lines = lines[1:]
    if len(block_lines) != count:
        raise ValueError(
            f'recovery package declares count={count} but contains {len(block_lines)} block lines'
        )

    blocks = []
    seen_ids = set()
    for position, line in enumerate(block_lines, start=1):
        try:
            obj = json.loads(line)
        except json.JSONDecodeError as error:
            raise ValueError(f'recovery block line {position} is not valid JSON') from error
        if not isinstance(obj, dict) or frozenset(obj) != BLOCK_LINE_KEYS:
            raise ValueError(f'recovery block line {position} has an invalid object shape')
        block_id = obj['id']
        validate_id(block_id)
        if block_id in seen_ids:
            raise ValueError(f'recovery package repeats block id {block_id!r}')
        seen_ids.add(block_id)

        block_generation = obj['generation']
        if not _nonneg_int(block_generation):
            raise ValueError(f'block {block_id!r} has an invalid generation')
        # Every snapshot block was written at or before the descriptor's write
        # setting generation; a newer write generation means the package does
        # not match its descriptor and must be refused.
        if block_generation > generation:
            raise ValueError(
                f'block {block_id!r} write generation {block_generation} '
                f'exceeds descriptor generation {generation}'
            )
        block_codec = obj['codec']
        if block_codec not in FORMATS:
            raise ValueError(f'block {block_id!r} uses an unsupported codec')
        data_hex = obj['data']
        if not isinstance(data_hex, str):
            raise ValueError(f'block {block_id!r} data must be hex encoded')
        try:
            encoded = bytes.fromhex(data_hex)
        except ValueError as error:
            raise ValueError(f'block {block_id!r} data is not valid hex') from error
        size = obj['size']
        checksum = obj['checksum']
        if not isinstance(checksum, str):
            raise ValueError(f'block {block_id!r} checksum must be a string')
        checksum = checksum.lower()
        # Full waveform verification: size range/parity, codec stream and the
        # SHA-256 of the recovered original samples.
        try:
            decode(block_codec, encoded, size, checksum)
        except ValueError as error:
            raise ValueError(f'block {block_id!r} failed waveform verification: {error}') from error
        blocks.append((block_id, block_generation, block_codec, encoded, size, checksum))

    return {
        'id': recovery_id,
        'token': token,
        'generation': generation,
        'codec': codec,
        'count': count,
    }, blocks


class RecoveryStore(Store):
    """Single-library capture with bounded durable recovery points.

    The ordinary ``blocks``/``settings`` schema and capture semantics are
    inherited unchanged; this layer adds the 8192-distinct-ID admission cap,
    the 8-recovery-point cap, verbatim package storage and the one-shot
    restore state machine.
    """

    def __init__(self, path):
        self.path = path
        # Test indirection: production uses the contractual constants; unit
        # tests lower these to exercise the 507 limits quickly.
        self.max_blocks = MAX_RECOVERY_BLOCKS
        self.max_points = MAX_RECOVERY_POINTS
        super().__init__(path)
        with closing(self.connect()) as db:
            if db.execute('PRAGMA journal_mode=WAL').fetchone()[0] != 'wal':
                raise RuntimeError('requires SQLite WAL')
            db.executescript('''
                CREATE TABLE IF NOT EXISTS recovery_meta (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    mode TEXT NOT NULL,
                    max_blocks INTEGER NOT NULL,
                    max_points INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS recovery_points (
                    id TEXT PRIMARY KEY,
                    token TEXT NOT NULL UNIQUE,
                    generation INTEGER NOT NULL,
                    codec TEXT NOT NULL,
                    count INTEGER NOT NULL,
                    package BLOB NOT NULL,
                    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
                );
                CREATE TABLE IF NOT EXISTS restore_state (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    token TEXT NOT NULL,
                    package BLOB NOT NULL,
                    descriptor TEXT NOT NULL,
                    restored_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
                );
            ''')
            meta = db.execute(
                'SELECT mode, max_blocks, max_points FROM recovery_meta WHERE id = 1'
            ).fetchone()
            if meta is None:
                # Enablement is restricted to an empty library or a reopen of a
                # library already stamped with this configuration.
                block_count = db.execute('SELECT COUNT(*) FROM blocks').fetchone()[0]
                point_count = db.execute('SELECT COUNT(*) FROM recovery_points').fetchone()[0]
                restored = db.execute('SELECT COUNT(*) FROM restore_state').fetchone()[0]
                if block_count != 0 or point_count != 0 or restored != 0:
                    raise Conflict(
                        '--recovery-points can only enable on an empty library or '
                        'reopen a library already created with --recovery-points'
                    )
                db.execute(
                    'INSERT INTO recovery_meta (id, mode, max_blocks, max_points) '
                    "VALUES (1, 'recovery-points', ?, ?)",
                    (self.max_blocks, self.max_points),
                )
                db.commit()
            elif meta[0] != 'recovery-points' or meta[1] != self.max_blocks or meta[2] != self.max_points:
                raise Conflict(
                    f'library was opened with a different recovery configuration '
                    f'(mode={meta[0]}, max_blocks={meta[1]}, max_points={meta[2]})'
                )

    def connect(self):
        db = sqlite3.connect(self.path, timeout=30)
        db.execute('PRAGMA synchronous=FULL')
        return db

    def checkpoint_truncate(self):
        """Checkpoint and truncate the WAL so its logical size stays bounded.

        The recovery package is a large row; without an explicit truncate the
        WAL high-water mark would otherwise remain around the package size and
        could violate the per-receipt ``*-wal`` budget during later sampling.
        A busy checkpoint (e.g. a concurrent reader) is harmless: the commit
        is already durable and the next write's autocheckpoint still bounds
        the WAL.
        """
        try:
            with closing(self.connect()) as db:
                db.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchall()
        except sqlite3.Error:
            pass

    def capture(self, block_id, samples):
        validate_id(block_id)
        validate_samples(samples)
        with self.writer() as db:
            try:
                prior = self.block(db, block_id)
            except KeyError:
                distinct = db.execute('SELECT COUNT(*) FROM blocks').fetchone()[0]
                if distinct >= self.max_blocks:
                    raise CapacityExceeded(
                        f'recovery library confirms at most {self.max_blocks} distinct block IDs'
                    )
                current = self.setting(db)
                codec = current['codec']
                encoded = zlib.compress(samples) if codec == 'zlib' else samples
                db.execute('INSERT INTO blocks VALUES (?, ?, ?, ?, ?, ?)', (
                    block_id, current['generation'], codec, encoded,
                    len(samples), hashlib.sha256(samples).hexdigest(),
                ))
                receipt = dict(current)
            else:
                if decode(prior['codec'], prior['data'], prior['size'], prior['checksum']) != samples:
                    raise Conflict('block ID already bound to different samples')
                receipt = {'generation': prior['generation'], 'codec': prior['codec']}
        # Keep the -wal logical size at the last transaction's frames before
        # the HTTP receipt is returned; the 6 MiB acceptance budget is then a
        # hard property rather than a timing-dependent autocheckpoint estimate.
        self.checkpoint_truncate()
        return receipt

    @staticmethod
    def _descriptor_row(row):
        return {
            'id': row[0],
            'token': row[1],
            'generation': row[2],
            'codec': row[3],
            'count': row[4],
        }

    def create_recovery_point(self, recovery_id):
        """Create (or replay) the durable snapshot named ``recovery_id``."""
        validate_id(recovery_id)
        token = new_token()
        with self.writer() as db:
            existing = db.execute(
                'SELECT id, token, generation, codec, count FROM recovery_points WHERE id = ?',
                (recovery_id,),
            ).fetchone()
            if existing is not None:
                # Same number re-POST returns the original description, also
                # after a forced restart because the row is durable.
                return self._descriptor_row(existing)

            point_count = db.execute('SELECT COUNT(*) FROM recovery_points').fetchone()[0]
            if point_count >= self.max_points:
                raise CapacityExceeded(
                    f'at most {self.max_points} recovery points may be established per library'
                )

            setting = self.setting(db)
            rows = db.execute(
                'SELECT id, generation, codec, data, size, checksum '
                'FROM blocks ORDER BY rowid ASC'
            ).fetchall()
            block_rows = [
                dict(zip(('id', 'generation', 'codec', 'data', 'size', 'checksum'), row))
                for row in rows
            ]
            descriptor = {
                'id': recovery_id,
                'token': token,
                'generation': setting['generation'],
                'codec': setting['codec'],
                'count': len(block_rows),
            }
            package = render_package(descriptor, block_rows)
            if len(package) > MAX_PACKAGE_BYTES:
                raise ValueError('recovery package exceeds the 80 MiB limit')
            # The descriptor and the complete package commit in one transaction
            # with the snapshot read above, so the first line and every block
            # share one serialization point.
            db.execute(
                'INSERT INTO recovery_points (id, token, generation, codec, count, package) '
                'VALUES (?, ?, ?, ?, ?, ?)',
                (recovery_id, token, descriptor['generation'], descriptor['codec'],
                 descriptor['count'], package),
            )
        self.checkpoint_truncate()
        return descriptor

    def get_recovery_package(self, recovery_id) -> bytes:
        validate_id(recovery_id)
        with closing(self.connect()) as db:
            row = db.execute(
                'SELECT package FROM recovery_points WHERE id = ?', (recovery_id,)
            ).fetchone()
        if row is None:
            raise KeyError(recovery_id)
        return bytes(row[0])

    def get_recovery_descriptor(self, recovery_id) -> dict:
        validate_id(recovery_id)
        with closing(self.connect()) as db:
            row = db.execute(
                'SELECT id, token, generation, codec, count FROM recovery_points WHERE id = ?',
                (recovery_id,),
            ).fetchone()
        if row is None:
            raise KeyError(recovery_id)
        return self._descriptor_row(row)

    def restore_package(self, path_token, raw):
        """Validate and atomically apply a package to a fresh replacement library."""
        descriptor, blocks = parse_package(raw, path_token=path_token)
        raw_bytes = bytes(raw)
        applied = False
        with self.writer() as db:
            state = db.execute(
                'SELECT token, package FROM restore_state WHERE id = 1'
            ).fetchone()
            if state is not None:
                stored_token, stored_package = state[0], bytes(state[1])
                if stored_token == descriptor['token'] and stored_package == raw_bytes:
                    # Byte-identical re-send: return the original descriptor and
                    # leave every post-restore capture and setting switch alone.
                    return dict(descriptor)
                raise Conflict('this library was already restored from a different recovery package')

            block_count = db.execute('SELECT COUNT(*) FROM blocks').fetchone()[0]
            point_count = db.execute('SELECT COUNT(*) FROM recovery_points').fetchone()[0]
            setting = self.setting(db)
            if (block_count != 0 or point_count != 0
                    or setting != DEFAULT_SETTING):
                # A capture (e.g. the racing ``resident`` block), a setting
                # switch or a recovery point already exists: refuse the whole
                # package.  The transaction rolls back; nothing is partial.
                raise Conflict('restore target is not a fresh, never-used recovery library')

            # Apply all package records and the descriptor write setting in
            # the single transaction; the connection's context commits only
            # after every row is written.
            db.executemany(
                'INSERT INTO blocks (id, generation, codec, data, size, checksum) '
                'VALUES (?, ?, ?, ?, ?, ?)',
                [
                    (block_id, generation, codec, encoded, size, checksum)
                    for block_id, generation, codec, encoded, size, checksum in blocks
                ],
            )
            db.execute(
                'UPDATE settings SET generation = ?, codec = ? WHERE id = 1',
                (descriptor['generation'], descriptor['codec']),
            )
            db.execute(
                'INSERT INTO restore_state (id, token, package, descriptor) VALUES (1, ?, ?, ?)',
                (descriptor['token'], raw_bytes, json.dumps(descriptor, separators=(',', ':'))),
            )
            applied = True
        if applied:
            self.checkpoint_truncate()
        return dict(descriptor)
