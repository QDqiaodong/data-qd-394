"""Three-volume waveform redundancy for a field capture station.

The control database (``--db``) stores receipts, the active encoding/generation
and the location/verification metadata for every confirmed block.  Waveform
bytes themselves live only as immutable ordinary files on the three configured
replica volumes.

A confirmed block is bound in one SQLite transaction after its complete replica
files have been atomically published.  In a fully writable three-volume setup
each new block is placed on two distinct volumes.  Two verified copies are
enough to survive any single volume being pulled; when only one volume is
writable the block is still confirmed with its one durable copy.  ``repair``
copies missing replicas after all volumes are writable again and makes the
redundancy audit pass.

The store never creates a missing replica-volume root: an absent directory is
treated as an offline volume and file publication simply fails on that target.
"""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import tempfile
import threading
import zlib
from contextlib import closing, contextmanager
from pathlib import Path

from blocks import (
    CapacityExceeded,
    Conflict,
    decode,
    validate_id,
    validate_samples,
)

MAX_REPLICA_BLOCKS = 1024
TARGET_COPIES = 2
VOLUME_COUNT = 3


class RedundancyUnavailable(Exception):
    """A confirmed block cannot be served or redundancy cannot be repaired."""


def volume_key(path: str | os.PathLike[str]) -> str:
    """Canonical, case-normalized configuration key for a volume directory."""
    return os.path.normcase(os.path.abspath(os.fspath(path)))


class ReplicaStore:
    """Control-database metadata plus file replicas on three independent vols."""

    def __init__(self, db_path: str | os.PathLike[str], volumes):
        try:
            volumes = list(volumes)
        except TypeError as error:
            raise ValueError('--replica-volumes requires exactly three directories') from error
        if len(volumes) != VOLUME_COUNT:
            raise ValueError('--replica-volumes requires exactly three directories')
        keys = [volume_key(volume) for volume in volumes]
        if len(set(keys)) != VOLUME_COUNT:
            raise ValueError('--replica-volumes must name three different directories')

        self.path = Path(db_path)
        self.volume_paths = [Path(key) for key in keys]
        self._op_lock = threading.RLock()

        with closing(self.connect()) as db:
            if db.execute('PRAGMA journal_mode=WAL').fetchone()[0] != 'wal':
                raise RuntimeError('requires SQLite WAL')
            db.executescript('''
                CREATE TABLE IF NOT EXISTS settings (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    generation INTEGER NOT NULL,
                    codec TEXT NOT NULL
                );
                INSERT OR IGNORE INTO settings VALUES (1, 0, 'raw');

                CREATE TABLE IF NOT EXISTS replica_meta (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    volume_keys TEXT NOT NULL,
                    max_confirmed_blocks INTEGER NOT NULL
                );

                CREATE TABLE IF NOT EXISTS replica_blocks (
                    id TEXT PRIMARY KEY,
                    generation INTEGER NOT NULL,
                    codec TEXT NOT NULL,
                    size INTEGER NOT NULL,
                    checksum TEXT NOT NULL,
                    encoded_size INTEGER NOT NULL,
                    encoded_sha256 TEXT NOT NULL,
                    created_at TEXT NOT NULL DEFAULT
                        (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
                );

                CREATE TABLE IF NOT EXISTS replica_copies (
                    block_id TEXT NOT NULL,
                    volume_index INTEGER NOT NULL
                        CHECK (volume_index BETWEEN 0 AND 2),
                    encoded_sha256 TEXT NOT NULL,
                    encoded_size INTEGER NOT NULL,
                    created_at TEXT NOT NULL DEFAULT
                        (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
                    PRIMARY KEY (block_id, volume_index)
                );
            ''')
            row = db.execute(
                'SELECT volume_keys, max_confirmed_blocks FROM replica_meta WHERE id = 1'
            ).fetchone()
            if row is None:
                db.execute(
                    'INSERT INTO replica_meta (id, volume_keys, max_confirmed_blocks) '
                    'VALUES (1, ?, ?)',
                    (json.dumps(keys), MAX_REPLICA_BLOCKS),
                )
                db.commit()
            else:
                stored_keys = json.loads(row[0])
                if stored_keys != keys or row[1] != MAX_REPLICA_BLOCKS:
                    raise Conflict(
                        'replica library was opened with different --replica-volumes '
                        'or block limit'
                    )

    def connect(self) -> sqlite3.Connection:
        db = sqlite3.connect(str(self.path), timeout=30)
        db.execute('PRAGMA synchronous=FULL')
        db.execute('PRAGMA busy_timeout=30000')
        db.execute('PRAGMA wal_autocheckpoint=64')
        return db

    @contextmanager
    def writer(self):
        with closing(self.connect()) as db, db:
            db.execute('BEGIN IMMEDIATE')
            yield db

    @staticmethod
    def setting(db: sqlite3.Connection) -> dict:
        generation, codec = db.execute(
            'SELECT generation, codec FROM settings WHERE id = 1'
        ).fetchone()
        return {'generation': generation, 'codec': codec}

    def status(self) -> dict:
        with closing(self.connect()) as db:
            return self.setting(db)

    def activate(self, expected: int, codec: str) -> dict:
        if type(expected) is not int or codec not in ('raw', 'zlib'):
            raise ValueError('invalid format activation')
        with self.writer() as db:
            current = self.setting(db)
            if current['generation'] != expected:
                raise Conflict('stale writer generation')
            if current['codec'] != codec:
                db.execute(
                    'UPDATE settings SET generation = generation + 1, codec = ? '
                    'WHERE id = 1',
                    (codec,),
                )
            return self.setting(db)

    # ------------------------------------------------------------ file replicas

    def _final_path(self, volume_index: int, block_id: str) -> Path:
        return self.volume_paths[volume_index] / f'{block_id}.wave'

    @staticmethod
    def _fsync_directory(directory: Path) -> None:
        try:
            flags = os.O_RDONLY
            if hasattr(os, 'O_DIRECTORY'):
                flags |= os.O_DIRECTORY
            fd = os.open(directory, flags)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        except OSError:
            # Directory fsync is a durability optimization; the atomic rename and
            # file fsync already make the content complete for process restart.
            pass

    def _write_replica_file(
        self, volume_index: int, block_id: str, encoded: bytes
    ) -> tuple[str, int]:
        """Publish one complete immutable replica and return its encoded hash."""
        root = self.volume_paths[volume_index]
        if not root.is_dir():
            raise FileNotFoundError(f'replica volume {volume_index} is unavailable: {root}')

        final_path = self._final_path(volume_index, block_id)
        staging_path = root / f'.{block_id}.{os.getpid()}.{threading.get_ident()}.tmp'
        try:
            fd = os.open(staging_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
            try:
                with os.fdopen(fd, 'wb') as handle:
                    handle.write(encoded)
                    handle.flush()
                    os.fsync(handle.fileno())
            except BaseException:
                # os.fdopen owns fd even if construction/write fails.
                raise
            os.replace(staging_path, final_path)
            self._fsync_directory(root)
        except BaseException:
            try:
                staging_path.unlink()
            except OSError:
                pass
            raise

        return hashlib.sha256(encoded).hexdigest(), len(encoded)

    def _read_replica_file(
        self,
        volume_index: int,
        block_id: str,
        expected_sha256: str | None = None,
        expected_size: int | None = None,
    ) -> bytes | None:
        path = self._final_path(volume_index, block_id)
        try:
            data = path.read_bytes()
        except OSError:
            return None
        if expected_size is not None and len(data) != expected_size:
            return None
        if expected_sha256 is not None and hashlib.sha256(data).hexdigest() != expected_sha256:
            return None
        return data

    def _verified_replica(
        self,
        volume_index: int,
        block_id: str,
        codec: str,
        size: int,
        checksum: str,
        expected_sha256: str | None = None,
        expected_size: int | None = None,
    ) -> bytes | None:
        encoded = self._read_replica_file(
            volume_index, block_id, expected_sha256, expected_size
        )
        if encoded is None:
            return None
        try:
            decode(codec, encoded, size, checksum)
        except ValueError:
            return None
        return encoded

    @staticmethod
    def _placement_order(sequence: int) -> list[int]:
        """Cyclic pair routing that balances copies across A/B/C.

        The preferred pair for sequence ``i`` is ``(i mod 3, (i+1) mod 3)``.
        The third volume is only used when one of the preferred targets cannot
        accept the write.
        """
        first = sequence % VOLUME_COUNT
        preferred = [first, (first + 1) % VOLUME_COUNT]
        return preferred + [index for index in range(VOLUME_COUNT) if index not in preferred]

    def _probe_writable(self, volume_index: int) -> bool:
        root = self.volume_paths[volume_index]
        if not root.is_dir() or not os.access(root, os.R_OK | os.W_OK | os.X_OK):
            return False
        try:
            fd, probe_name = tempfile.mkstemp(prefix='.redundancy-probe-', dir=root)
        except OSError:
            return False
        try:
            os.write(fd, b'w')
            os.fsync(fd)
        except OSError:
            os.close(fd)
            try:
                os.unlink(probe_name)
            except OSError:
                pass
            return False
        finally:
            try:
                os.close(fd)
            except OSError:
                pass
        try:
            os.unlink(probe_name)
        except OSError:
            return False
        return True

    def checkpoint_truncate(self) -> None:
        """Keep the control SQLite side files small in the acceptance budget."""
        try:
            db = sqlite3.connect(str(self.path), timeout=10)
            try:
                db.execute('PRAGMA wal_checkpoint(TRUNCATE)')
            finally:
                db.close()
        except sqlite3.Error:
            # The next connection/checkpoint will reclaim WAL space.
            pass

    # ------------------------------------------------------------------- writes

    def capture(self, block_id: str, samples: bytes) -> dict:
        validate_id(block_id)
        validate_samples(samples)

        # One process-wide operation lock makes file publication and the
        # control-database binding ordering unambiguous for concurrent calls.
        with self._op_lock:
            with self.writer() as db:
                prior = db.execute(
                    '''SELECT generation, codec, size, checksum
                       FROM replica_blocks WHERE id = ?''',
                    (block_id,),
                ).fetchone()
                if prior is not None:
                    generation, codec, size, checksum = prior
                    if hashlib.sha256(samples).hexdigest() != checksum:
                        raise Conflict('block ID already bound to different samples')
                    # The receipt is the original write-generation/codec bound
                    # to this exact waveform, even if all files are currently
                    # on a temporarily unavailable volume.
                    return {'generation': generation, 'codec': codec}

                confirmed_count = db.execute(
                    'SELECT COUNT(*) FROM replica_blocks'
                ).fetchone()[0]
                if confirmed_count >= MAX_REPLICA_BLOCKS:
                    raise CapacityExceeded(
                        f'{MAX_REPLICA_BLOCKS} distinct block IDs have already been confirmed'
                    )

                current = self.setting(db)
                codec = current['codec']
                encoded = zlib.compress(samples) if codec == 'zlib' else samples
                checksum = hashlib.sha256(samples).hexdigest()

                copies: list[tuple[int, str, int]] = []
                for volume_index in self._placement_order(confirmed_count):
                    try:
                        encoded_sha, encoded_size = self._write_replica_file(
                            volume_index, block_id, encoded
                        )
                    except OSError:
                        # Offline root, read-only volume, ENOSPC or another
                        # local volume fault: try the next configured volume.
                        continue
                    copies.append((volume_index, encoded_sha, encoded_size))
                    if len(copies) >= TARGET_COPIES:
                        break

                if not copies:
                    # Roll back the control transaction; no binding exists.
                    raise RedundancyUnavailable(
                        'no writable replica volume is available for the new block'
                    )

                db.execute(
                    '''INSERT INTO replica_blocks
                       (id, generation, codec, size, checksum,
                        encoded_size, encoded_sha256)
                       VALUES (?, ?, ?, ?, ?, ?, ?)''',
                    (
                        block_id, current['generation'], codec, len(samples),
                        checksum, len(encoded), hashlib.sha256(encoded).hexdigest(),
                    ),
                )
                db.executemany(
                    '''INSERT INTO replica_copies
                       (block_id, volume_index, encoded_sha256, encoded_size)
                       VALUES (?, ?, ?, ?)''',
                    [
                        (block_id, volume_index, encoded_sha, encoded_size)
                        for volume_index, encoded_sha, encoded_size in copies
                    ],
                )
                receipt = dict(current)

            # The binding transaction is durable before the HTTP receipt is
            # returned; shrink the WAL only after that commit has succeeded.
            self.checkpoint_truncate()
            return receipt

    # -------------------------------------------------------------------- reads

    @staticmethod
    def _payload(row: tuple, encoded: bytes) -> dict:
        # Match the ordinary Store GET /block/{id} object shape (no path id).
        generation, codec, size, checksum = row[:4]
        return {
            'generation': generation,
            'codec': codec,
            'data': encoded.hex(),
            'size': size,
            'checksum': checksum,
        }

    def fetch(self, block_id: str) -> dict:
        validate_id(block_id)
        with closing(self.connect()) as db:
            row = db.execute(
                '''SELECT generation, codec, size, checksum,
                          encoded_size, encoded_sha256
                   FROM replica_blocks WHERE id = ?''',
                (block_id,),
            ).fetchone()
            if row is None:
                raise KeyError(block_id)
            copies = db.execute(
                '''SELECT volume_index, encoded_sha256, encoded_size
                   FROM replica_copies WHERE block_id = ?
                   ORDER BY volume_index''',
                (block_id,),
            ).fetchall()

        generation, codec, size, checksum, _encoded_size, _encoded_sha = row
        for volume_index, expected_sha, expected_size in copies:
            encoded = self._verified_replica(
                volume_index, block_id, codec, size, checksum,
                expected_sha, expected_size,
            )
            if encoded is not None:
                return self._payload(row, encoded)

        # Defensive fallback for a complete file published by an interrupted
        # pre-commit attempt and adopted by a later repair/retry path.
        for volume_index in range(VOLUME_COUNT):
            encoded = self._verified_replica(
                volume_index, block_id, codec, size, checksum
            )
            if encoded is not None:
                return self._payload(row, encoded)

        raise RedundancyUnavailable(
            f'confirmed block {block_id!r} has no readable replica on the attached volumes'
        )

    # -------------------------------------------------------------- redundancy

    def _all_volume_roots_present(self) -> bool:
        return all(path.is_dir() for path in self.volume_paths)

    def _verified_copy_map(
        self,
        block_id: str,
        receipt_meta: tuple,
        copy_rows: list[tuple],
    ) -> dict[int, tuple[str, int, bytes]]:
        generation, codec, size, checksum = receipt_meta[:4]
        good: dict[int, tuple[str, int, bytes]] = {}
        for volume_index, expected_sha, expected_size in copy_rows:
            encoded = self._verified_replica(
                volume_index, block_id, codec, size, checksum,
                expected_sha, expected_size,
            )
            if encoded is not None:
                good[volume_index] = (
                    hashlib.sha256(encoded).hexdigest(), len(encoded), encoded
                )
        # Include valid orphan files even if their copy binding row was lost
        # in a crash between file publication and control-database commit.
        for volume_index in range(VOLUME_COUNT):
            if volume_index in good:
                continue
            encoded = self._verified_replica(
                volume_index, block_id, codec, size, checksum
            )
            if encoded is not None:
                good[volume_index] = (
                    hashlib.sha256(encoded).hexdigest(), len(encoded), encoded
                )
        return good

    def redundancy_status(self) -> dict:
        # The contract makes any absent/pulled volume an immediate false.
        if not self._all_volume_roots_present():
            return {'protected': False}

        with closing(self.connect()) as db:
            blocks = db.execute(
                '''SELECT id, generation, codec, size, checksum,
                          encoded_size, encoded_sha256
                   FROM replica_blocks ORDER BY rowid'''
            ).fetchall()
            copy_rows_by_block: dict[str, list[tuple]] = {}
            for block_id, volume_index, encoded_sha, encoded_size in db.execute(
                '''SELECT block_id, volume_index, encoded_sha256, encoded_size
                   FROM replica_copies'''
            ).fetchall():
                copy_rows_by_block.setdefault(block_id, []).append(
                    (volume_index, encoded_sha, encoded_size)
                )

        for row in blocks:
            block_id = row[0]
            receipt_meta = row[1:5]  # generation, codec, size, checksum
            good = self._verified_copy_map(
                block_id, receipt_meta, copy_rows_by_block.get(block_id, [])
            )
            # Two distinct verified copies survive removal of any one volume.
            if len(good) < TARGET_COPIES:
                return {'protected': False}
        return {'protected': True}

    def repair_redundancy(self) -> dict:
        """Restore the target two-copy protection and verify the result."""
        with self._op_lock:
            unavailable = [
                index for index in range(VOLUME_COUNT)
                if not self._probe_writable(index)
            ]
            if unavailable:
                raise RedundancyUnavailable(
                    'all three replica volumes must be attached and writable; '
                    f'unwritable volume indexes: {unavailable}'
                )

            with closing(self.connect()) as db:
                blocks = db.execute(
                    '''SELECT rowid, id, generation, codec, size, checksum,
                               encoded_size, encoded_sha256
                       FROM replica_blocks ORDER BY rowid'''
                ).fetchall()
                copy_rows_by_block: dict[str, list[tuple]] = {}
                for block_id, volume_index, encoded_sha, encoded_size in db.execute(
                    '''SELECT block_id, volume_index, encoded_sha256, encoded_size
                       FROM replica_copies'''
                ).fetchall():
                    copy_rows_by_block.setdefault(block_id, []).append(
                        (volume_index, encoded_sha, encoded_size)
                    )

            for sequence, block_row in enumerate(blocks):
                _rowid, block_id = block_row[:2]
                # generation, codec, size, checksum
                receipt_meta = block_row[2:6]
                good = self._verified_copy_map(
                    block_id, receipt_meta,
                    copy_rows_by_block.get(block_id, []),
                )

                # Adopt complete orphan files as durable copy bindings.
                known_rows = copy_rows_by_block.get(block_id, [])
                known_indices = {row[0] for row in known_rows}
                orphan_indices = [index for index in good if index not in known_indices]
                if orphan_indices:
                    with self.writer() as db:
                        for volume_index in orphan_indices:
                            encoded_sha, encoded_size, _encoded = good[volume_index]
                            db.execute(
                                '''INSERT INTO replica_copies
                                   (block_id, volume_index, encoded_sha256, encoded_size)
                                   VALUES (?, ?, ?, ?)
                                   ON CONFLICT(block_id, volume_index) DO UPDATE SET
                                       encoded_sha256 = excluded.encoded_sha256,
                                       encoded_size = excluded.encoded_size''',
                                (block_id, volume_index, encoded_sha, encoded_size),
                            )

                if len(good) >= TARGET_COPIES:
                    continue

                source_index = sorted(good)[0]
                encoded_sha, encoded_size, encoded = good[source_index]
                missing = [index for index in range(VOLUME_COUNT) if index not in good]
                preferred = self._placement_order(sequence)
                targets = [index for index in preferred if index in missing]
                targets.extend(index for index in missing if index not in targets)
                targets = targets[:TARGET_COPIES - len(good)]

                for target_index in targets:
                    published_sha, published_size = self._write_replica_file(
                        target_index, block_id, encoded
                    )
                    with self.writer() as db:
                        db.execute(
                            '''INSERT INTO replica_copies
                               (block_id, volume_index, encoded_sha256, encoded_size)
                               VALUES (?, ?, ?, ?)
                               ON CONFLICT(block_id, volume_index) DO UPDATE SET
                                   encoded_sha256 = excluded.encoded_sha256,
                                   encoded_size = excluded.encoded_size''',
                            (block_id, target_index, published_sha, published_size),
                        )

            result = self.redundancy_status()
            if not result.get('protected'):
                raise RedundancyUnavailable(
                    'repair completed but not every confirmed block has two readable replicas'
                )
            self.checkpoint_truncate()
            return {'protected': True}

    def close(self) -> None:
        # Connections are short-lived; this hook exists for server shutdown.
        return None
