"""Long-term archive handoff for the small-field capture station.

Two independent processes share this module:

* the archive server (``http_service.py archive --db PATH``) owns a durable
  ``ArchiveLibrary`` that accepts the exact block object originally returned by
  the capture ``GET /block/{id}``.  Every PUT is validated against the original
  waveform, byte size and SHA-256 checksum; identical resends are idempotent and
  same-id/different-content (or different receipt) is a permanent 409.

* the capture station runs an ``ArchiveCaptureStore`` plus an
  ``ArchiveCoordinator``.  A confirmed block always commits locally first and
  occupies one of ``--pending-blocks N`` slots until a *matching* durable
  archive proof is observed.  Only then is the local waveform BLOB removed and
  the slot released; the receipt/checksum metadata stays forever so replays
  and the 4096-distinct-ID cap survive restarts.

All persistence is SQLite/WAL inside the parent directory of the configured
``--db``; no spool files live elsewhere.
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
import sqlite3
import threading
import time
import zlib
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from blocks import (
    Conflict,
    CapacityExceeded,
    FORMATS,
    MAX_BYTES,
    decode,
    validate_id,
    validate_samples,
)

log = logging.getLogger('waveform.archive')

MAX_PENDING_BLOCKS = 64
MAX_CONFIRMED_IDS = 4096
POLL_INTERVAL = 0.02
HTTP_TIMEOUT = 10.0


class ArchiveInvalid(ValueError):
    """A PUT body that does not carry a valid verified block object -> 400."""


class ArchiveConflict(Conflict):
    """Same archive id already holds different content or a different receipt."""


class ArchiveReadFailure(Exception):
    """An archived block cannot be fetched/verified from the archive -> 503."""


class ArchiveUnreachable(ArchiveReadFailure):
    """The archive endpoint could not be contacted."""


def normalize_archive_url(url):
    """Accept either ``http://host:port`` or a bare ``host:port``."""
    if not isinstance(url, str) or not url.strip():
        raise ValueError('archive URL is required')
    normalized = url.strip().rstrip('/')
    if not re.match(r'^https?://', normalized):
        normalized = 'http://' + normalized
    return normalized


def canonical_object(generation, codec, encoded, size, checksum):
    """Build the exact ``/block/{id}`` object shape used on the wire."""
    return {
        'generation': generation,
        'codec': codec,
        'data': bytes(encoded).hex(),
        'size': size,
        'checksum': checksum,
    }


def parse_block_object(body):
    """Validate a received block object and recover its canonical form.

    The waveform is decoded and its exact original length and SHA-256 checked,
    so malformed encoding, truncated streams and tampered digests are rejected
    with ``ArchiveInvalid`` (HTTP 400) before anything is stored.
    """
    if not isinstance(body, dict):
        raise ArchiveInvalid('block object must be a JSON object')
    try:
        generation = body['generation']
        codec = body['codec']
        data_hex = body['data']
        size = body['size']
        checksum = body['checksum']
    except KeyError as error:
        raise ArchiveInvalid(f'missing block field: {error.args[0]}') from error

    if type(generation) is not int or isinstance(generation, bool) or generation < 0:
        raise ArchiveInvalid('generation must be a non-negative integer')
    if codec not in FORMATS:
        raise ArchiveInvalid('unsupported block encoding')
    if type(size) is not int or isinstance(size, bool) or not 2 <= size <= MAX_BYTES or size % 2:
        raise ArchiveInvalid('invalid block size')
    if not isinstance(data_hex, str):
        raise ArchiveInvalid('block data must be hex encoded')
    try:
        encoded = bytes.fromhex(data_hex)
    except ValueError as error:
        raise ArchiveInvalid('block data is not valid hex') from error
    if not isinstance(checksum, str) or not re.fullmatch(r'[0-9a-fA-F]{64}', checksum):
        raise ArchiveInvalid('invalid block checksum')
    checksum = checksum.lower()
    # Raises ValueError on bad codec stream, length or digest mismatch; normalize
    # to ArchiveInvalid so every malformed/unverifiable PUT is a 400.
    try:
        decode(codec, encoded, size, checksum)
    except ValueError as error:
        raise ArchiveInvalid(str(error)) from error
    return canonical_object(generation, codec, encoded, size, checksum)


def objects_equal(stored, incoming):
    """Full identity comparison: content bytes plus the write receipt."""
    return (
        stored['generation'] == incoming['generation']
        and stored['codec'] == incoming['codec']
        and stored['size'] == incoming['size']
        and stored['checksum'] == incoming['checksum']
        and bytes(stored['data']) == bytes.fromhex(incoming['data'])
    )


class ArchiveLibrary:
    """Durable archive-side library served by ``archive --db PATH``."""

    def __init__(self, path):
        self.path = Path(path)
        with closing(self.connect()) as db:
            if db.execute('PRAGMA journal_mode=WAL').fetchone()[0] != 'wal':
                raise RuntimeError('requires SQLite WAL')
            db.executescript('''
                CREATE TABLE IF NOT EXISTS archive_blocks (
                    id TEXT PRIMARY KEY,
                    generation INTEGER NOT NULL,
                    codec TEXT NOT NULL,
                    data BLOB NOT NULL,
                    size INTEGER NOT NULL,
                    checksum TEXT NOT NULL,
                    stored_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
                );
            ''')

    def connect(self):
        db = sqlite3.connect(self.path, timeout=30)
        db.execute('PRAGMA synchronous=FULL')
        db.execute('PRAGMA wal_autocheckpoint=64')
        return db

    @contextmanager
    def writer(self):
        with closing(self.connect()) as db, db:
            db.execute('BEGIN IMMEDIATE')
            yield db

    def put(self, block_id, body):
        """Validate and durably store a block; return the canonical object.

        Identical resends return the same object with 200.  A same id bound to
        different content or a different receipt raises ArchiveConflict (409).
        """
        validate_id(block_id)
        obj = parse_block_object(body)
        if isinstance(body, dict) and 'id' in body and body['id'] is not None:
            validate_id(body['id'])
            if body['id'] != block_id:
                raise ArchiveInvalid('path id does not match the block object id')

        encoded = bytes.fromhex(obj['data'])
        with self.writer() as db:
            row = db.execute(
                'SELECT generation, codec, data, size, checksum '
                'FROM archive_blocks WHERE id = ?',
                (block_id,),
            ).fetchone()
            if row is None:
                # The commit (synchronous=FULL) happens when the writer context
                # exits, before the HTTP 200 is written.
                db.execute(
                    '''INSERT INTO archive_blocks
                       (id, generation, codec, data, size, checksum)
                       VALUES (?, ?, ?, ?, ?, ?)''',
                    (block_id, obj['generation'], obj['codec'], encoded,
                     obj['size'], obj['checksum']),
                )
                return obj
            stored = {
                'generation': row[0], 'codec': row[1], 'data': row[2],
                'size': row[3], 'checksum': row[4],
            }
            if objects_equal(stored, obj):
                # Exact resend: the durable result is unchanged.
                return obj
            raise ArchiveConflict(
                f'archive block {block_id!r} is already stored with different '
                'content or a different write receipt'
            )

    def get(self, block_id):
        validate_id(block_id)
        with closing(self.connect()) as db:
            row = db.execute(
                'SELECT generation, codec, data, size, checksum '
                'FROM archive_blocks WHERE id = ?',
                (block_id,),
            ).fetchone()
        if row is None:
            raise KeyError(block_id)
        return canonical_object(row[0], row[1], row[2], row[3], row[4])

    def count(self):
        with closing(self.connect()) as db:
            return db.execute('SELECT COUNT(*) FROM archive_blocks').fetchone()[0]


class ArchiveCaptureStore:
    """Capture-side library with N pending-proof slots and a 4096-ID ceiling.

    One row per confirmed block id (IDs are never reused in archive mode).
    ``proof`` is the delivery state::

        pending   - confirmed locally, no matching archive proof yet;
                    the 4096-byte-class waveform BLOB is retained and the row
                    occupies one local slot;
        conflict  - the archive answers 409 for this id (same id, different
                    content/receipt); the local waveform stays readable and the
                    slot remains occupied for the life of the library;
        archived  - a matching durable proof was observed; the BLOB is removed
                    atomically with the transition and the slot is released.
                    Metadata (receipt, size, digest) remains for replay and for
                    verifying the archive proxy on every later read.
    """

    def __init__(self, path, archive_url, pending_blocks):
        if type(pending_blocks) is not int or not 1 <= pending_blocks <= MAX_PENDING_BLOCKS:
            raise ValueError(f'--pending-blocks must satisfy 1 <= N <= {MAX_PENDING_BLOCKS}')
        self.path = Path(path)
        self.archive_url = normalize_archive_url(archive_url)
        self.pending_blocks = pending_blocks
        # Indirection so tests can exercise the 4096 ceiling without writing
        # thousands of full blocks; production keeps the contractual constant.
        self.max_confirmed_ids = MAX_CONFIRMED_IDS
        self.archived_fetcher = None

        with closing(self.connect()) as db:
            if db.execute('PRAGMA journal_mode=WAL').fetchone()[0] != 'wal':
                raise RuntimeError('requires SQLite WAL')
            db.executescript('''
                CREATE TABLE IF NOT EXISTS settings (
                    id INTEGER PRIMARY KEY CHECK (id = 1), generation INTEGER, codec TEXT
                );
                INSERT OR IGNORE INTO settings VALUES (1, 0, 'raw');
                CREATE TABLE IF NOT EXISTS archive_meta (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    archive_url TEXT NOT NULL,
                    pending_blocks INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS archive_blocks (
                    id TEXT PRIMARY KEY,
                    generation INTEGER NOT NULL,
                    codec TEXT NOT NULL,
                    data BLOB,
                    size INTEGER NOT NULL,
                    checksum TEXT NOT NULL,
                    proof TEXT NOT NULL DEFAULT 'pending'
                        CHECK (proof IN ('pending', 'archived', 'conflict')),
                    last_error TEXT,
                    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
                    updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
                );
                CREATE INDEX IF NOT EXISTS idx_archive_blocks_proof
                    ON archive_blocks(proof);
            ''')
            row = db.execute(
                'SELECT archive_url, pending_blocks FROM archive_meta WHERE id = 1'
            ).fetchone()
            if row is None:
                db.execute(
                    'INSERT INTO archive_meta (id, archive_url, pending_blocks) '
                    'VALUES (1, ?, ?)',
                    (self.archive_url, self.pending_blocks),
                )
                db.commit()
            elif row[0] != self.archive_url or row[1] != self.pending_blocks:
                raise Conflict(
                    f'library was opened with --archive {row[0]} '
                    f'--pending-blocks {row[1]}'
                )

    def connect(self):
        db = sqlite3.connect(self.path, timeout=30)
        db.execute('PRAGMA synchronous=FULL')
        # Keep the WAL from growing unbounded between our explicit truncating
        # checkpoints; the truncate after each proof transition keeps the data
        # directory comfortably inside the small-disk budget.
        db.execute('PRAGMA wal_autocheckpoint=16')
        return db

    @contextmanager
    def writer(self):
        with closing(self.connect()) as db, db:
            db.execute('BEGIN IMMEDIATE')
            yield db

    @staticmethod
    def setting(db):
        generation, codec = db.execute(
            'SELECT generation, codec FROM settings WHERE id = 1'
        ).fetchone()
        return {'generation': generation, 'codec': codec}

    def status(self):
        with closing(self.connect()) as db:
            result = self.setting(db)
            counts = dict(db.execute(
                'SELECT proof, COUNT(*) FROM archive_blocks GROUP BY proof'
            ).fetchall())
        result.update({
            'archive_url': self.archive_url,
            'pending_blocks': self.pending_blocks,
            'local_slots_used': counts.get('pending', 0) + counts.get('conflict', 0),
            'archived_blocks': counts.get('archived', 0),
            'confirmed_ids': sum(counts.values()),
        })
        return result

    def activate(self, expected, codec):
        if type(expected) is not int or codec not in FORMATS:
            raise ValueError('invalid format activation')
        with self.writer() as db:
            current = self.setting(db)
            if current['generation'] != expected:
                raise Conflict('stale writer generation')
            if current['codec'] != codec:
                db.execute(
                    'UPDATE settings SET generation = generation + 1, codec = ? WHERE id = 1',
                    (codec,),
                )
            return self.setting(db)

    # ------------------------------------------------------------------ writes

    def capture(self, block_id, samples):
        """Confirm a block locally; admission is independent of the archive."""
        validate_id(block_id)
        validate_samples(samples)
        with self.writer() as db:
            prior = db.execute(
                '''SELECT generation, codec, data, size, checksum, proof
                   FROM archive_blocks WHERE id = ?''',
                (block_id,),
            ).fetchone()
            if prior is not None:
                generation, codec, data, size, checksum, _proof = prior
                # Same waveform replays the original receipt even after the
                # BLOB was reclaimed (archived rows keep only the digest).
                if data is not None:
                    same = decode(codec, data, size, checksum) == samples
                else:
                    same = hashlib.sha256(samples).hexdigest() == checksum
                if not same:
                    raise Conflict('block ID already bound to different samples')
                return {'generation': generation, 'codec': codec}

            distinct = db.execute('SELECT COUNT(*) FROM archive_blocks').fetchone()[0]
            if distinct >= self.max_confirmed_ids:
                raise CapacityExceeded(
                    f'{self.max_confirmed_ids} distinct block IDs have already been confirmed'
                )
            occupied = db.execute(
                "SELECT COUNT(*) FROM archive_blocks WHERE proof != 'archived'"
            ).fetchone()[0]
            if occupied >= self.pending_blocks:
                raise CapacityExceeded(
                    f'all {self.pending_blocks} local archive slots are occupied by '
                    'blocks without a matching archive proof'
                )

            current = self.setting(db)
            codec = current['codec']
            encoded = zlib.compress(samples) if codec == 'zlib' else samples
            digest = hashlib.sha256(samples).hexdigest()
            db.execute(
                '''INSERT INTO archive_blocks
                   (id, generation, codec, data, size, checksum, proof)
                   VALUES (?, ?, ?, ?, ?, ?, 'pending')''',
                (block_id, current['generation'], codec, encoded,
                 len(samples), digest),
            )
            receipt = dict(current)

        # The confirmed row is durable; shrink the WAL so the data-directory
        # accounting never sees a growing log across hundreds of cycles.
        self.checkpoint_truncate()
        return receipt

    # ------------------------------------------------------------------ reads

    def _row(self, db, block_id):
        return db.execute(
            '''SELECT generation, codec, data, size, checksum, proof
               FROM archive_blocks WHERE id = ?''',
            (block_id,),
        ).fetchone()

    def fetch(self, block_id):
        """Serve the original block object.

        Local (including permanent-conflict) rows are served from the station
        library even when the archive is unreachable.  Archived rows must be
        re-read from the durable archive and verified against the confirmed
        receipt; any archive problem is an ArchiveReadFailure -> HTTP 503.
        """
        validate_id(block_id)
        with closing(self.connect()) as db:
            row = self._row(db, block_id)
        if row is None:
            raise KeyError(block_id)
        generation, codec, data, size, checksum, proof = row
        if proof == 'archived':
            if self.archived_fetcher is None:
                raise ArchiveReadFailure('archive reader is not configured')
            return self.archived_fetcher(block_id)
        if data is None:
            # Defensive: a non-archived row must never have lost its waveform.
            raise ArchiveReadFailure(f'local block {block_id} has no retained waveform')
        return canonical_object(generation, codec, data, size, checksum)

    def archive_status(self, block_id):
        validate_id(block_id)
        with closing(self.connect()) as db:
            proof = db.execute(
                'SELECT proof FROM archive_blocks WHERE id = ?', (block_id,)
            ).fetchone()
        if proof is None:
            raise KeyError(block_id)
        return {'state': 'archived' if proof[0] == 'archived' else 'local'}

    # ------------------------------------------------------- coordinator data

    def metadata(self, block_id):
        with closing(self.connect()) as db:
            row = self._row(db, block_id)
        if row is None:
            raise KeyError(block_id)
        return {
            'generation': row[0], 'codec': row[1], 'size': row[3],
            'checksum': row[4], 'proof': row[5],
        }

    def delivery_row(self, block_id):
        """Row plus retained encoded BLOB for an outgoing PUT."""
        with closing(self.connect()) as db:
            row = self._row(db, block_id)
        if row is None:
            return None
        return {
            'id': block_id, 'generation': row[0], 'codec': row[1],
            'data': row[2], 'size': row[3], 'checksum': row[4], 'proof': row[5],
        }

    def list_pending_ids(self):
        with closing(self.connect()) as db:
            return [
                row[0] for row in db.execute(
                    "SELECT id FROM archive_blocks WHERE proof = 'pending' ORDER BY rowid"
                ).fetchall()
            ]

    def count_by_proof(self):
        with closing(self.connect()) as db:
            return dict(db.execute(
                'SELECT proof, COUNT(*) FROM archive_blocks GROUP BY proof'
            ).fetchall())

    def mark_archived(self, block_id):
        with self.writer() as db:
            db.execute(
                '''UPDATE archive_blocks
                   SET proof = 'archived', data = NULL, last_error = NULL,
                       updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
                   WHERE id = ?''',
                (block_id,),
            )
        self.checkpoint_truncate()

    def mark_conflict(self, block_id, error):
        with self.writer() as db:
            db.execute(
                '''UPDATE archive_blocks
                   SET proof = 'conflict', last_error = ?,
                       updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
                   WHERE id = ?''',
                (str(error)[:500], block_id),
            )

    def note_delivery_error(self, block_id, error):
        try:
            with self.writer() as db:
                db.execute(
                    '''UPDATE archive_blocks
                       SET last_error = ?,
                           updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
                       WHERE id = ? AND proof = 'pending' ''',
                    (str(error)[:500], block_id),
                )
        except sqlite3.Error:
            log.exception('could not record delivery error for %s', block_id)

    def checkpoint_truncate(self):
        """Return the WAL to zero length so directory size stays bounded."""
        try:
            db = sqlite3.connect(self.path, timeout=30)
            try:
                db.execute('PRAGMA wal_checkpoint(TRUNCATE)')
            finally:
                db.close()
        except sqlite3.Error:
            log.debug('wal truncate checkpoint failed', exc_info=True)

    def close(self):
        # Connections are short-lived; nothing persistent to flush here.
        pass


class ArchiveClient:
    """Small JSON HTTP client for the archive server."""

    def __init__(self, base_url, timeout=HTTP_TIMEOUT):
        self.base = normalize_archive_url(base_url)
        self.timeout = timeout

    def _request(self, method, path, body=None):
        data = json.dumps(body).encode() if body is not None else None
        request = Request(
            f'{self.base}{path}', data=data, method=method,
            headers={'Content-Type': 'application/json'},
        )
        try:
            with urlopen(request, timeout=self.timeout) as response:
                raw = response.read()
                payload = json.loads(raw.decode()) if raw else None
                return response.status, payload
        except HTTPError as error:
            raw = error.read()
            try:
                payload = json.loads(raw.decode()) if raw else None
            except (ValueError, UnicodeDecodeError):
                payload = {'error': raw.decode(errors='replace')}
            return error.code, payload
        except (URLError, TimeoutError, OSError) as error:
            raise ArchiveUnreachable(f'archive {self.base} unavailable: {error}') from error

    def put_block(self, block_id, payload):
        return self._request('PUT', f'/archive/{block_id}', payload)

    def get_block(self, block_id):
        return self._request('GET', f'/archive/{block_id}')


def proof_matches_row(row, body):
    """A 200 archive body is a valid proof only if it is this confirmation."""
    if not isinstance(body, dict):
        return False
    try:
        raw = decode(
            body['codec'], bytes.fromhex(body['data']),
            body['size'], body['checksum'],
        )
    except (KeyError, TypeError, ValueError):
        return False
    return (
        body.get('generation') == row['generation']
        and body.get('codec') == row['codec']
        and body.get('size') == row['size']
        and body.get('checksum') == row['checksum']
        and hashlib.sha256(raw).hexdigest() == row['checksum']
        and len(raw) == row['size']
    )


class ArchiveCoordinator:
    """Event-driven, head-of-line-safe delivery loop.

    Every pending block is delivered by its own pool task, so one blocked or
    slow PUT (for example an archive that durably stored the block but withholds
    its response) never delays another block's proof.  A lightweight dispatcher
    rescans the library for rows missed by a process restart or a failed
    submission.  Slots are released solely by a matching proof.
    """

    def __init__(self, store, client, *, poll_interval=POLL_INTERVAL, workers=16):
        self.store = store
        self.client = client
        self.poll_interval = poll_interval
        self._stop = threading.Event()
        self._kick = threading.Event()
        self._inflight: set[str] = set()
        self._inflight_lock = threading.Lock()
        # Per-id exponential backoff after delivery faults, so an archive that
        # is down does not turn the dispatcher into a commit/fsync storm.
        self._next_try: dict[str, float] = {}
        self._failures: dict[str, int] = {}
        self._backoff_lock = threading.Lock()
        self._pool = ThreadPoolExecutor(
            max_workers=workers, thread_name_prefix='wave-archive-delivery'
        )
        self._thread = threading.Thread(
            target=self._run, name='archive-dispatcher', daemon=True
        )

    def start(self):
        self._thread.start()

    def close(self):
        self._stop.set()
        self._kick.set()
        self._thread.join(timeout=2)
        self._pool.shutdown(wait=False, cancel_futures=True)

    def kick(self):
        self._kick.set()

    def submit(self, block_id):
        with self._inflight_lock:
            if block_id in self._inflight:
                return
            self._inflight.add(block_id)
        try:
            self._pool.submit(self._deliver, block_id)
        except Exception:
            with self._inflight_lock:
                self._inflight.discard(block_id)
            raise

    def _schedule_retry(self, block_id):
        with self._backoff_lock:
            fails = self._failures.get(block_id, 0) + 1
            self._failures[block_id] = fails
            delay = min(0.02 * (2 ** min(fails, 6)), 1.0)
            self._next_try[block_id] = time.monotonic() + delay

    def _clear_backoff(self, block_id):
        with self._backoff_lock:
            self._failures.pop(block_id, None)
            self._next_try.pop(block_id, None)

    def _run(self):
        while not self._stop.is_set():
            try:
                now = time.monotonic()
                for block_id in self.store.list_pending_ids():
                    with self._backoff_lock:
                        due = self._next_try.get(block_id, 0.0)
                    if now >= due:
                        self.submit(block_id)
            except Exception:
                log.exception('archive dispatcher scan failed')
            self._kick.wait(self.poll_interval)
            self._kick.clear()

    def _deliver(self, block_id):
        try:
            row = self.store.delivery_row(block_id)
            if row is None or row['proof'] != 'pending' or row['data'] is None:
                return
            payload = canonical_object(
                row['generation'], row['codec'], row['data'],
                row['size'], row['checksum'],
            )
            try:
                status, body = self.client.put_block(block_id, payload)
            except ArchiveUnreachable as error:
                # Timeout / connection loss must never release the slot; the
                # dispatcher retries with backoff (the archive PUT is idempotent).
                self.store.note_delivery_error(block_id, error)
                self._schedule_retry(block_id)
                return

            if status == 200 and proof_matches_row(row, body):
                self.store.mark_archived(block_id)
                self._clear_backoff(block_id)
                log.info('block %s reached a matching durable archive proof', block_id)
            elif status == 409:
                self.store.mark_conflict(
                    block_id,
                    (body or {}).get('error', 'same id with different content/receipt'),
                )
                self._clear_backoff(block_id)
                log.warning('archive conflict pins local slot for block %s', block_id)
            elif status == 400:
                # Our own objects are always valid; treat this as a retryable
                # delivery fault rather than releasing the slot.
                self.store.note_delivery_error(block_id, f'archive rejected block as invalid: {body}')
                self._schedule_retry(block_id)
                log.error('archive returned 400 for our valid block %s: %s', block_id, body)
            else:
                self.store.note_delivery_error(
                    block_id, f'archive PUT returned status {status}: {body}'
                )
                self._schedule_retry(block_id)
        except Exception:
            log.exception('archive delivery task for %s failed', block_id)
        finally:
            with self._inflight_lock:
                self._inflight.discard(block_id)

    def fetch_archived(self, block_id):
        """Read an archived block through the archive and verify the proof."""
        row = self.store.metadata(block_id)
        status, body = self.client.get_block(block_id)
        if status != 200 or not isinstance(body, dict):
            raise ArchiveReadFailure(
                f'archive cannot provide durable block {block_id} (status {status})'
            )
        if not proof_matches_row(row, body):
            raise ArchiveReadFailure(
                f'archive block {block_id} differs from the confirmed waveform or receipt'
            )
        return body
