"""Paired two-lane alignment on the ordinary single-library capture.

The ``--aligned`` deployment keeps the original SQLite ``blocks``/``settings``
schema and every original ``POST /block/{id}`` receipt/read behaviour.  A
paired confirmation additionally records, per lane (``a``/``b``), the local
sample index of the block's first sample (``tick``): each block covers the
contiguous local interval ``[tick, tick + sample_count - 1]``.  Same-lane
intervals are disjoint and at most ``MAX_LANE_BLOCKS`` tick-bearing blocks are
confirmed per library.

A calibration is a small piecewise translation from a lane's local sequence
numbering onto one shared public clock.  Each lane has 1–8 segments
``[start, offset]``; segment *k* translates every local index in
``[start_k, start_{k+1})`` (the last segment runs to the end of the local
space) by adding ``offset_k``.  A rollback can make several local samples of
one lane land on the same public position; the sample with the largest local
index wins.

One calibration is the durable *current* clock (initially the reserved
``"0"`` starting calibration with zero offsets); at most one *pending*
candidate may be registered.  ``POST /clock/{id}/activate`` flips the pending
candidate to current only after a single serialized transaction verifies that
both lanes cover the whole requested public window under that candidate.
Restarts recover confirmed blocks, the pending candidate and the current
clock.
"""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import zlib
from bisect import bisect_right
from contextlib import closing

from blocks import (
    CapacityExceeded,
    Conflict,
    Store,
    decode,
    validate_id,
    validate_samples,
)

MAX_LOCAL = (1 << 31) - 1
MAX_LANE_BLOCKS = 8192
MAX_SEGMENTS = 8
OFFSET_MIN = -65536
OFFSET_MAX = 65536
WINDOW_MAX_COUNT = 128
STARTING_CLOCK = '0'
LANES = ('a', 'b')

# Canonical form of the reserved starting calibration (both lanes one
# zero-offset segment beginning at local index 0).
ZERO_CONFIG = {'a': [[0, 0]], 'b': [[0, 0]]}
ZERO_CONFIG_JSON = json.dumps(ZERO_CONFIG, separators=(',', ':'))

_INT_RE = re.compile(r'-?[0-9]+\Z')


def strict_int(value, *, what: str) -> int:
    """Require a real JSON integer (booleans and floats are rejected)."""
    if type(value) is not int:
        raise ValueError(f'{what} must be an integer')
    return value


def parse_segments(value, lane: str):
    if not isinstance(value, list) or not 1 <= len(value) <= MAX_SEGMENTS:
        raise ValueError(f'calibration lane {lane} must contain 1–8 segments')
    segments = []
    previous_start = None
    for index, segment in enumerate(value):
        if not isinstance(segment, list) or len(segment) != 2:
            raise ValueError(f'calibration lane {lane} segment {index} must be [start, offset]')
        start = strict_int(segment[0], what=f'lane {lane} segment start')
        offset = strict_int(segment[1], what=f'lane {lane} segment offset')
        if not 0 <= start <= MAX_LOCAL:
            raise ValueError(f'lane {lane} segment start is outside 0..2^31-1')
        if not OFFSET_MIN <= offset <= OFFSET_MAX:
            raise ValueError(f'lane {lane} segment offset is outside -65536..65536')
        if index == 0:
            if start != 0:
                raise ValueError(f'lane {lane} first segment start must be 0')
        elif start <= previous_start:
            raise ValueError(f'lane {lane} segment starts must be strictly increasing')
        previous_start = start
        segments.append((start, offset))
    return segments


def parse_clock_config(message) -> dict:
    """Validate a ``PUT /clock/{id}`` body and return canonical segments."""
    if not isinstance(message, dict) or set(message) != {'a', 'b'}:
        raise ValueError('calibration request must be {"a":[[start,offset],…],"b":[…]}')
    config = {
        lane: parse_segments(message[lane], lane)
        for lane in LANES
    }
    return config


def canonical_config(config: dict) -> str:
    return json.dumps(
        {lane: [[start, offset] for start, offset in config[lane]] for lane in LANES},
        separators=(',', ':'),
    )


def validate_window(start, count) -> tuple[int, int]:
    start = strict_int(start, what='start')
    count = strict_int(count, what='count')
    if not 0 <= start <= MAX_LOCAL:
        raise ValueError('start must be within 0..2^31-1')
    if not 1 <= count <= WINDOW_MAX_COUNT:
        raise ValueError('count must be between 1 and 128')
    if start + count - 1 > MAX_LOCAL:
        raise ValueError('window end must be within 0..2^31-1')
    return start, count


def parse_window_body(message) -> tuple[int, int]:
    if not isinstance(message, dict) or set(message) != {'start', 'count'}:
        raise ValueError('activation request must be {"start":S,"count":N}')
    return validate_window(message['start'], message['count'])


def parse_window_query(path: str) -> tuple[int, int]:
    """Parse ``GET /aligned?start=S&count=N`` with strict decimal integers."""
    query = path.split('?', 1)[1] if '?' in path else ''
    raw_params: dict[str, str] = {}
    if query:
        for part in query.split('&'):
            if not part:
                continue
            key, has_equals, value = part.partition('=')
            if not has_equals or key not in ('start', 'count') or key in raw_params:
                raise ValueError('aligned query must contain exactly start and count')
            raw_params[key] = value
    if set(raw_params) != {'start', 'count'}:
        raise ValueError('aligned query requires start and count')
    values = {}
    for key in ('start', 'count'):
        text = raw_params[key]
        if not _INT_RE.fullmatch(text):
            raise ValueError(f'{key} must be a decimal integer')
        values[key] = int(text)
    return validate_window(values['start'], values['count'])


def resolve_lane(intervals, segments, start: int, count: int):
    """Map every public position of one window to its winning local sample.

    ``intervals`` is a sorted list of ``(block_id, tick, sample_count)`` for
    one lane; confirmed intervals are disjoint.  Returns a list parallel to
    ``range(start, start + count)`` whose entry is either ``None`` (no sample
    covers the public position) or ``(local_tick, block_id, offset_in_block)``
    for the sample that wins the rollback tie-break (largest local index).
    """
    ticks = [row[1] for row in intervals]
    segment_starts = [segment[0] for segment in segments]
    plan = []
    for public in range(start, start + count):
        best = None  # (local_index, block_id, offset_within_block)
        for index, (segment_start, offset) in enumerate(segments):
            local = public - offset
            if local < 0 or local > MAX_LOCAL:
                continue
            if local < segment_start:
                continue
            if index + 1 < len(segments) and local >= segment_starts[index + 1]:
                continue
            # Disjoint sorted intervals: the last block starting at or before
            # ``local`` is the only possible owner.
            position = bisect_right(ticks, local) - 1
            if position < 0:
                continue
            block_id, tick, sample_count = intervals[position]
            if tick + sample_count - 1 < local:
                continue
            if best is None or local > best[0]:
                best = (local, block_id, local - tick)
        plan.append(best)
    return plan


class AlignedStore(Store):
    """Single-library store with lane coordinates and durable clock state."""

    def __init__(self, path):
        self.path = path
        # Test indirection, mirroring RecoveryStore: unit tests shrink the cap.
        self.max_lane_blocks = MAX_LANE_BLOCKS
        super().__init__(path)
        with closing(self.connect()) as db:
            if db.execute('PRAGMA journal_mode=WAL').fetchone()[0] != 'wal':
                raise RuntimeError('requires SQLite WAL')
            db.executescript('''
                CREATE TABLE IF NOT EXISTS aligned_meta (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    mode TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS lane_blocks (
                    block_id TEXT PRIMARY KEY,
                    lane TEXT NOT NULL CHECK (lane IN ('a', 'b')),
                    tick INTEGER NOT NULL CHECK (tick >= 0 AND tick <= 2147483647),
                    sample_count INTEGER NOT NULL CHECK (sample_count >= 1),
                    CHECK (tick + sample_count - 1 <= 2147483647)
                );
                CREATE INDEX IF NOT EXISTS idx_lane_blocks_lane_tick
                    ON lane_blocks (lane, tick);
                CREATE TABLE IF NOT EXISTS aligned_clock_state (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    current_clock TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS aligned_clocks (
                    clock_id TEXT PRIMARY KEY,
                    config TEXT NOT NULL,
                    role TEXT NOT NULL CHECK (role IN ('pending', 'current', 'start'))
                );
            ''')
            meta = db.execute('SELECT mode FROM aligned_meta WHERE id = 1').fetchone()
            if meta is None:
                # Enablement happens only on an empty library; reopening a
                # library already stamped as aligned takes the existing state.
                block_count = db.execute('SELECT COUNT(*) FROM blocks').fetchone()[0]
                if block_count != 0:
                    raise Conflict(
                        '--aligned can only enable on an empty library or reopen '
                        'a library already created with --aligned'
                    )
                db.execute("INSERT INTO aligned_meta (id, mode) VALUES (1, 'aligned')")
                db.execute(
                    'INSERT INTO aligned_clock_state (id, current_clock) VALUES (1, ?)',
                    (STARTING_CLOCK,),
                )
                db.execute(
                    'INSERT INTO aligned_clocks (clock_id, config, role) VALUES (?, ?, ?)',
                    (STARTING_CLOCK, ZERO_CONFIG_JSON, 'start'),
                )
                db.commit()
            elif meta[0] != 'aligned':
                raise Conflict(
                    f'library was opened with a different aligned configuration (mode={meta[0]})'
                )

    def connect(self):
        db = sqlite3.connect(self.path, timeout=30)
        db.execute('PRAGMA synchronous=FULL')
        return db

    def checkpoint_truncate(self):
        """Keep the WAL at the latest transactions so a forced restart's WAL
        recovery and the first aligned read stay well inside the I/O budget."""
        try:
            with closing(self.connect()) as db:
                db.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchall()
        except sqlite3.Error:
            pass

    @staticmethod
    def _validate_coordinates(lane, tick, sample_count):
        if not isinstance(lane, str) or lane not in LANES:
            raise ValueError("lane must be 'a' or 'b'")
        tick = strict_int(tick, what='tick')
        if not 0 <= tick <= MAX_LOCAL:
            raise ValueError('tick must be within 0..2^31-1')
        if tick + sample_count - 1 > MAX_LOCAL:
            raise ValueError('block local interval extends past 2^31-1')
        return lane, tick

    @staticmethod
    def _lane_intervals(db, lane):
        rows = db.execute(
            'SELECT block_id, tick, sample_count FROM lane_blocks WHERE lane = ?',
            (lane,),
        ).fetchall()
        rows.sort(key=lambda row: row[1])
        return rows

    def capture_aligned(self, block_id, samples, lane, tick):
        """Confirm a paired block, replaying an identical same-number retry."""
        validate_id(block_id)
        validate_samples(samples)
        sample_count = len(samples) // 2
        lane, tick = self._validate_coordinates(lane, tick, sample_count)
        interval_end = tick + sample_count - 1
        with self.writer() as db:
            try:
                prior = self.block(db, block_id)
            except KeyError:
                overlap = db.execute(
                    '''SELECT block_id FROM lane_blocks
                       WHERE lane = ? AND tick <= ?
                         AND tick + sample_count - 1 >= ?
                       LIMIT 1''',
                    (lane, interval_end, tick),
                ).fetchone()
                if overlap is not None:
                    raise Conflict(
                        f'lane {lane} local sequence interval overlaps block {overlap[0]}'
                    )
                confirmed = db.execute('SELECT COUNT(*) FROM lane_blocks').fetchone()[0]
                if confirmed >= self.max_lane_blocks:
                    raise CapacityExceeded(
                        f'aligned library confirms at most {self.max_lane_blocks} '
                        'tick-bearing blocks'
                    )
                current = self.setting(db)
                codec = current['codec']
                encoded = zlib.compress(samples) if codec == 'zlib' else samples
                db.execute(
                    'INSERT INTO blocks VALUES (?, ?, ?, ?, ?, ?)',
                    (block_id, current['generation'], codec, encoded,
                     len(samples), hashlib.sha256(samples).hexdigest()),
                )
                db.execute(
                    'INSERT INTO lane_blocks (block_id, lane, tick, sample_count) '
                    'VALUES (?, ?, ?, ?)',
                    (block_id, lane, tick, sample_count),
                )
                receipt = dict(current)
            else:
                # Same block number: the recovered waveform must match and the
                # registered coordinates must be identical for a replay.
                if decode(prior['codec'], prior['data'], prior['size'],
                          prior['checksum']) != samples:
                    raise Conflict('block ID already bound to different samples')
                coordinate = db.execute(
                    'SELECT lane, tick, sample_count FROM lane_blocks WHERE block_id = ?',
                    (block_id,),
                ).fetchone()
                if coordinate is None:
                    raise Conflict('block ID was confirmed without lane coordinates')
                prior_lane, prior_tick, prior_count = coordinate
                if (prior_lane != lane or prior_tick != tick
                        or prior_count != sample_count):
                    raise Conflict('block ID retry coordinates differ')
                receipt = {'generation': prior['generation'], 'codec': prior['codec']}
        self.checkpoint_truncate()
        return receipt

    def put_clock(self, clock_id, message):
        """Register or idempotently retry the single pending calibration."""
        validate_id(clock_id)
        config = parse_clock_config(message)
        encoded_config = canonical_config(config)
        with self.writer() as db:
            existing = db.execute(
                'SELECT config FROM aligned_clocks WHERE clock_id = ?',
                (clock_id,),
            ).fetchone()
            if existing is not None:
                if existing[0] != encoded_config:
                    raise Conflict('clock ID already bound to a different calibration')
                return {'clock': clock_id}
            # Any other legal new number replaces the pending candidate; the
            # displaced number's row is removed so the number is reusable.
            db.execute("DELETE FROM aligned_clocks WHERE role = 'pending'")
            db.execute(
                'INSERT INTO aligned_clocks (clock_id, config, role) VALUES (?, ?, ?)',
                (clock_id, encoded_config, 'pending'),
            )
        self.checkpoint_truncate()
        return {'clock': clock_id}

    def activate_clock(self, clock_id, message):
        """Verify both lanes cover the window under the candidate, then flip."""
        validate_id(clock_id)
        start, count = parse_window_body(message)
        end = start + count - 1
        with self.writer() as db:
            current_id = db.execute(
                'SELECT current_clock FROM aligned_clock_state WHERE id = 1'
            ).fetchone()[0]
            # The active number retried with a legal window replays success.
            if clock_id == current_id:
                return {'clock': clock_id}
            row = db.execute(
                'SELECT config, role FROM aligned_clocks WHERE clock_id = ?',
                (clock_id,),
            ).fetchone()
            if row is None or row[1] != 'pending':
                raise KeyError(clock_id)
            config = json.loads(row[0])
            for lane in LANES:
                intervals = self._lane_intervals(db, lane)
                plan = resolve_lane(intervals, config[lane], start, count)
                if any(entry is None for entry in plan):
                    raise Conflict('gap')
            old_current = current_id
            db.execute(
                "UPDATE aligned_clocks SET role = 'current' WHERE clock_id = ?",
                (clock_id,),
            )
            if old_current == STARTING_CLOCK:
                # The reserved starting calibration keeps its immutable row.
                db.execute(
                    "UPDATE aligned_clocks SET role = 'start' WHERE clock_id = ?",
                    (old_current,),
                )
            else:
                # A displaced active number is retired and becomes reusable.
                db.execute('DELETE FROM aligned_clocks WHERE clock_id = ?', (old_current,))
            db.execute(
                'UPDATE aligned_clock_state SET current_clock = ? WHERE id = 1',
                (clock_id,),
            )
        self.checkpoint_truncate()
        return {'clock': clock_id}

    def aligned_window(self, path):
        """Assemble one complete paired public window under the current clock."""
        start, count = parse_window_query(path)
        with closing(self.connect()) as db:
            # One read snapshot for the clock selection and every block read,
            # so a concurrent activation cannot mix two calibration generations.
            db.execute('BEGIN')
            state_row = db.execute(
                '''SELECT s.current_clock, c.config
                   FROM aligned_clock_state AS s
                   JOIN aligned_clocks AS c ON c.clock_id = s.current_clock
                   WHERE s.id = 1'''
            ).fetchone()
            if state_row is None:  # pragma: no cover - seeded at construction
                raise RuntimeError('aligned clock state is missing')
            current_id, config_text = state_row
            config = json.loads(config_text)
            response = {'clock': current_id}
            block_cache: dict[str, bytes] = {}
            for lane in LANES:
                intervals = self._lane_intervals(db, lane)
                plan = resolve_lane(intervals, config[lane], start, count)
                if any(entry is None for entry in plan):
                    raise Conflict('gap')
                output = bytearray()
                for entry in plan:
                    _local, block_id, offset_in_block = entry
                    if block_id not in block_cache:
                        block_row = self.block(db, block_id)
                        block_cache[block_id] = decode(
                            block_row['codec'], block_row['data'],
                            block_row['size'], block_row['checksum'],
                        )
                    samples = block_cache[block_id]
                    byte_offset = offset_in_block * 2
                    output.extend(samples[byte_offset:byte_offset + 2])
                response[lane] = bytes(output).hex()
        return response
