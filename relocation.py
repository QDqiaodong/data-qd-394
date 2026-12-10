"""Online relocation of a capture library between independent volumes.

The relocation state is first committed in the current (old) library so that
acceptance survives a forced restart while the new volume is still offline.
Once the new volume's parent directory exists, the worker copies immutable
blocks and the format boundary.  The final cutover uses the same write lock as
HTTP writes/activations, then marks the new library ``moved`` before the old
library marker is updated.  ``moved`` is therefore the durable promise that the
old volume may be removed.

The manager never creates a missing volume parent directory; only SQLite may
create the library file inside a parent directory that the operator has made
available.
"""

from __future__ import annotations

import sqlite3
import threading
from pathlib import Path

from blocks import Conflict, Store, validate_id

POLL_INTERVAL = 0.02
COPY_BATCH = 4096


class RelocationManager:
    """Owns the one-shot relocation state machine and source/new stores."""

    def __init__(self, old_path, new_path=None, *, poll_interval=POLL_INTERVAL):
        self.old_path = Path(old_path)
        self.new_path = Path(new_path) if new_path is not None else None
        self.poll_interval = poll_interval

        # Shared by all mutating Capture operations and the final cutover.
        self.write_lock = threading.RLock()
        self.state_lock = threading.Lock()

        self._stop = threading.Event()
        self._moved = threading.Event()
        self._thread: threading.Thread | None = None

        self.old_store: Store | None = None
        self.new_store: Store | None = None
        self.active: Store | None = None

        self.relocation_id: str | None = None
        self.phase = 'idle'
        self.last_rowid = 0
        self.last_error: str | None = None

    def bootstrap(self) -> Store:
        """Open the recovered active store and resume an unfinished move."""
        if self.new_path is None:
            self.active = Store(self.old_path)
            return self.active

        self.old_store = None
        self.new_store = self._open_store_if_present(self.new_path)
        new_state = self.new_store.get_relocation() if self.new_store else None

        # The new library is the commit point for a completed move.  Check it
        # before touching --db so a removed old volume is never recreated.
        if new_state is not None and new_state['phase'] == 'moved':
            self.relocation_id = new_state['id']
            self.phase = 'moved'
            self.active = self.new_store
            self._moved.set()
            return self.active

        # The old volume is the normal configured capture library.  Its parent
        # is an attached volume; SQLite may create the library file there.
        if self.old_path.parent.is_dir():
            self.old_store = Store(self.old_path)
        old_state = self.old_store.get_relocation() if self.old_store else None

        if old_state is not None:
            self.relocation_id = old_state['id']
            self.active = self.old_store
            # An old 'moved' marker without a matching durable new marker is
            # a crashed cutover: resume replication and finish it.
            self.phase = 'moving'
            self.last_rowid = 0
            self.start()
            return self.active

        if new_state is not None and new_state['phase'] == 'moving':
            self.relocation_id = new_state['id']
            self.phase = 'moving'
            self.active = self.old_store
            self.start()
            return self.active

        if self.old_store is None:
            raise RuntimeError(
                f'old library volume {self.old_path.parent} is unavailable and no moved relocation exists'
            )

        self.active = self.old_store
        return self.active

    @staticmethod
    def _open_store_if_present(path: Path) -> Store | None:
        # A missing database means that volume has no library yet.  Callers
        # distinguish that from a missing volume parent and never mkdir it.
        if not path.is_file():
            return None
        return Store(path)

    def status(self) -> dict:
        if self.relocation_id is None or self.phase == 'idle':
            return {'phase': 'idle'}
        return {'id': self.relocation_id, 'phase': self.phase}

    def accept(self, message) -> dict:
        if self.new_path is None:
            raise ValueError('relocation target was not configured')
        relocation_id = message.get('id') if isinstance(message, dict) else None
        validate_id(relocation_id)

        with self.state_lock:
            # Once this process has adopted an operation, its in-memory state is
            # authoritative even if the old volume has already been removed.
            if self.relocation_id is not None:
                if self.relocation_id != relocation_id:
                    raise Conflict('a different relocation ID has already been accepted')
                phase = self.phase if self.phase in ('moving', 'moved') else 'moving'
                return {'id': self.relocation_id, 'phase': phase}

            current = self._persisted_state()
            if current is not None:
                if current['id'] != relocation_id:
                    raise Conflict('a different relocation ID has already been accepted')
                phase = self.phase if self.phase in ('moving', 'moved') else current['phase']
                return {'id': relocation_id, 'phase': phase}

            if self.old_store is None or self.active is not self.old_store:
                raise RuntimeError('the source capture library is not available')

            self.old_store.insert_relocation(relocation_id)
            self.relocation_id = relocation_id
            self.phase = 'moving'
            self.last_rowid = 0
            self._moved.clear()
            self.start()
            return {'id': relocation_id, 'phase': 'moving'}

    def _persisted_state(self) -> dict | None:
        for store in (self.old_store, self.new_store):
            if store is None:
                continue
            try:
                state = store.get_relocation()
            except sqlite3.Error:
                # A volume may be offline/removed while an in-process retry is
                # still running; the other replica or memory state decides.
                continue
            if state is not None:
                return state
        return None

    def commit_write(self, operation):
        with self.write_lock:
            return operation(self.active)

    def start(self) -> None:
        if self.new_path is None:
            return
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._run, name='waveform-relocation', daemon=True
        )
        self._thread.start()

    def wait_moved(self, timeout: float = 10.0) -> bool:
        return self._moved.wait(timeout)

    def close(self) -> None:
        self._stop.set()
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=2.0)

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                if self.phase == 'moved' and self.active is self.new_store:
                    return
                if self.new_path.parent.is_dir():
                    self._ensure_target()
                    self._catch_up()
                    self._cutover()
                    return
            except Exception as error:  # keep the accepted move retryable
                self.last_error = f'{type(error).__name__}: {error}'
            self._stop.wait(self.poll_interval)

    def _ensure_target(self) -> None:
        if self.new_store is None:
            # The operator attaches the volume and creates its parent mount
            # directory.  The service creates only the SQLite library file.
            if not self.new_path.parent.is_dir():
                raise FileNotFoundError(f'new volume parent is unavailable: {self.new_path.parent}')
            self.new_store = Store(self.new_path)

    def _catch_up(self) -> None:
        # Copy most of the history outside the final write fence.  The final
        # cutover drains whatever was committed while this was running.
        for _ in range(128):
            if self._replicate_batch() == 0:
                return

    def _replicate_batch(self) -> int:
        if self.old_store is None or self.new_store is None:
            raise RuntimeError('relocation stores are not initialized')

        source = self.old_store.connect()
        try:
            rows = source.execute(
                '''SELECT rowid, id, generation, codec, data, size, checksum
                   FROM blocks WHERE rowid > ? ORDER BY rowid LIMIT ?''',
                (self.last_rowid, COPY_BATCH),
            ).fetchall()
            setting = source.execute(
                'SELECT generation, codec FROM settings WHERE id = 1'
            ).fetchone()
        finally:
            source.close()

        if not rows:
            return 0

        target = self.new_store.connect()
        try:
            with target:
                target.executemany(
                    '''INSERT OR IGNORE INTO blocks
                       (id, generation, codec, data, size, checksum)
                       VALUES (?, ?, ?, ?, ?, ?)''',
                    [
                        (row[1], row[2], row[3], row[4], row[5], row[6])
                        for row in rows
                    ],
                )
                target.execute(
                    'INSERT OR REPLACE INTO settings (id, generation, codec) VALUES (1, ?, ?)',
                    setting,
                )
                if self.relocation_id is not None:
                    target.execute(
                        "INSERT OR IGNORE INTO relocations (id, phase) VALUES (?, 'moving')",
                        (self.relocation_id,),
                    )
        finally:
            target.close()

        self.last_rowid = rows[-1][0]
        return len(rows)

    def _copy_settings(self) -> None:
        if self.old_store is None or self.new_store is None:
            raise RuntimeError('relocation stores are not initialized')
        source = self.old_store.connect()
        try:
            setting = source.execute(
                'SELECT generation, codec FROM settings WHERE id = 1'
            ).fetchone()
        finally:
            source.close()

        target = self.new_store.connect()
        try:
            with target:
                target.execute(
                    'INSERT OR REPLACE INTO settings (id, generation, codec) VALUES (1, ?, ?)',
                    setting,
                )
        finally:
            target.close()

    def _cutover(self) -> None:
        with self.write_lock:
            if self.phase == 'moved' and self.active is self.new_store:
                return
            if self.new_path is None or not self.new_path.parent.is_dir():
                raise FileNotFoundError('new volume parent is unavailable')

            self._ensure_target()

            # Mutating Capture calls take write_lock, so this drains the exact
            # committed source prefix used by the API serialization order.
            while self._replicate_batch():
                pass
            self._copy_settings()

            relocation_id = self.relocation_id
            if relocation_id is None:
                raise RuntimeError('relocation operation has no ID')

            target = self.new_store.connect()
            try:
                with target:
                    target.execute(
                        '''INSERT INTO relocations (id, phase)
                           VALUES (?, 'moved')
                           ON CONFLICT(id) DO UPDATE SET
                               phase = 'moved',
                               updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')''',
                        (relocation_id,),
                    )
            finally:
                target.close()

            # The new library is now durable and complete, so it is the
            # authoritative moved commit.  Updating the marker on the old
            # library is best-effort; a failure there must not withhold the
            # permission to remove the old volume.
            if self.old_store is not None:
                try:
                    self.old_store.set_relocation_phase(relocation_id, 'moved')
                except sqlite3.Error as error:
                    self.last_error = f'old relocation marker failed: {type(error).__name__}: {error}'

            checkpoint = self.new_store.connect()
            try:
                checkpoint.execute('PRAGMA wal_checkpoint(TRUNCATE)')
            except sqlite3.Error as error:
                self.last_error = f'checkpoint failed: {type(error).__name__}: {error}'
            finally:
                checkpoint.close()

            self.active = self.new_store
            self.phase = 'moved'
            self._moved.set()
