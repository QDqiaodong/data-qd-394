# Online waveform encoding rollout

A scientific waveform capture service stores one immutable block per ID in SQLite WAL. The API receives a hex-encoded sequence of little-endian signed 16-bit samples. It returns the block's writer generation and encoding. A `raw` or `zlib` block carries its original byte count and SHA-256 digest. Independent reader services fetch blocks, apply the stored format and verify the exact recovered sample bytes.

The capture service checks its configured readers before activating zlib. Each reader upgrades in place with a capability marker that must be kept across process restarts. Activation changes the format for new IDs in the same database serialization order as capture. Existing IDs retain their original data and receipts, including across a format change. Changing back to raw affects future writes. Keep the upgraded capability available while any zlib blocks remain. The fixed topology and administrative endpoints assume a trusted network. Compose uses temporary storage and does not expose host ports.

Python 3.11 with SQLite and zlib from the standard library. The original synthetic demo rejects a premature rollout, upgrades the second reader, then cuts over as four clients issue writes. Both readers recover all 42 acknowledged captures byte for byte. A repeated ID with different samples is rejected. `sh check.sh` repeats this in four independent Compose containers using the existing verifier image or a compatible cached image selected through `WAVEFORM_IMAGE`.

## Online disk relocation

The capture command can keep its original `--db OLD_LIBRARY` and add `--relocate-to NEW_LIBRARY` on the replacement volume. The parent directories of the two library paths are treated as separate volumes. The service never creates a missing volume parent; the operator attaches/mounts the new volume first. When the new parent is absent, relocation stays accepted but `moving` and all writes continue against the old library.

```sh
python3 -B http_service.py capture \
  --db /var/lib/waveform/old/blocks.sqlite \
  --relocate-to /var/lib/waveform/new/blocks.sqlite \
  --bind 0.0.0.0 --port 8080 \
  --readers reader-a:8080 reader-b:8080

curl -sS -X POST http://capture:8080/relocate \
  -H 'Content-Type: application/json' \
  -d '{"id":"disk-20261210-01"}'
# 200 {"id":"disk-20261210-01","phase":"moving"}

curl -sS http://capture:8080/relocation
# Before acceptance: {"phase":"idle"}
# After completion:  {"id":"disk-20261210-01","phase":"moved"}
```

Relocation IDs use the same `[A-Za-z0-9_-]{1,40}` rule as block IDs. The first acceptance and a retry with the same ID return 200 and the current phase; a different ID returns 409; malformed requests return 400. The operation and phase are persisted in the old library when accepted and copied into the new library before `moved` is returned. After `moved`, the capture serves from the new library; restarting with the same arguments while the old path is unavailable recovers the completed operation from the new library. `moved` is the durable signal that the old volume may be removed.

All confirmed blocks retain their original bytes, encoding and writer generation. The final cutover uses the same write serialization as `POST /block/...` and `POST /activate`; an activation whose capability check is still waiting can commit on the new library after the cutover. The two reader addresses and block URLs do not change.

The repository includes a black-box operational rehearsal that starts real subprocesses, SIGKILLs the capture twice, holds a read-only old-library snapshot, runs four concurrent writers and two readers while the new volume is offline, delays one reader capability answer across the cutover, removes the old directory, and verifies every block/receipt plus a final new block on both readers:

```sh
python3 -B relocation_acceptance.py
```

Unit and protocol regression tests cover the same state machine and ordering:

```sh
python3 -B -m unittest -v
python3 -B demo.py
python3 -B relocation_acceptance.py
sh check.sh
```

## Three-volume redundancy for local disk failure

A capture station can keep sampling when one waveform volume is pulled and another is temporarily read-only by enabling three-volume mode:

```sh
python3 -B http_service.py capture \
  --db /var/lib/waveform-control/blocks.sqlite \
  --replica-volumes /var/lib/waveform/volumes/A /var/lib/waveform/volumes/B /var/lib/waveform/volumes/C \
  --bind 0.0.0.0 --port 8080 \
  --readers reader-a:8080 reader-b:8080
```

The three arguments must name three distinct volume directories. `--db` stays on the independent control disk and stores the encoding generation, original receipts and replica metadata; waveform bytes are stored only as immutable `<block-id>.wave` files in the three volume directories. The service never creates a missing replica-volume root: a pulled disk is represented by its directory being absent/unavailable. An empty control library starts the mode, and reopening with the same configuration recovers all receipts and replica bindings; a different volume configuration is rejected. Omitting `--replica-volumes` leaves the original single-library capture, activation, relocation, scrolling and archive behavior unchanged.

Three-volume mode confirms at most 1024 distinct block IDs. A new ID after that limit receives `507`; retries of an already confirmed ID still return the original receipt. The existing block validation, hex sample API, codec/generation receipts and `/block/{id}` plus reader `/samples/{id}` routes are unchanged. Each successful confirmation binds the waveform, active codec and writer generation in one control-database transaction after the complete replica files have been atomically published. The same ID with the same waveform replays its original receipt; the same ID with different samples returns `409`; an unknown ID returns `404`; a confirmed block whose replicas are all temporarily unavailable returns `503`.

In a fully writable three-volume setup each block is placed on two distinct volumes using balanced cyclic pairs. Two verified copies are sufficient to read every protected block after any one volume is pulled. If one volume is absent or read-only, writes skip that target and use the remaining writable volumes; as long as one volume is writable the new block is confirmed with at least one complete durable file copy. A forced restart in the same degraded topology recovers the receipt and can read the block from the surviving replica. If every volume is unwritable, a new ID returns `503` and no binding is committed.

Redundancy state is exposed by:

```sh
curl -sS http://station:8080/redundancy
# {"protected":true}
# {"protected":false}
```

Any absent volume makes the result `false`. With all three roots attached, the endpoint verifies every confirmed block and returns `true` only when each block has at least two readable, checksum-valid replicas on distinct volumes, so pulling either one volume still leaves an original-address read.

After disks are reattached and write permission is restored, the operator actively repairs lost protection:

```sh
curl -sS -X POST http://station:8080/redundancy/repair
# 200 {"protected":true}
```

Repair checks that all three volumes are actually writable, copies missing complete replicas from a verified source, adopts complete files left by an interrupted pre-commit attempt, and records each copy binding atomically. It is idempotent when full protection already exists. If any volume is absent or not writable it returns `503` without changing protection. A repair interrupted by SIGKILL leaves all confirmed receipts and previously readable waveforms intact; reopening with the same arguments and calling repair again resumes from the committed copies.

The black-box rehearsal below fills 1022 incompressible 4096-byte raw blocks and one zlib block, switches back to raw, pulls A while C is read-only and only B is writable, cold-starts and reads all previous blocks, confirms and force-restarts around new raw block `b`, checks the replay/409/503 protocol, reconnects and verifies the pre-repair `b` outage, repairs, checks the 10 MiB per-directory/accounted-footprint budget, and then cold-pulls A/B/C separately while the original reader reads the representative raw, zlib and `b` blocks:

```sh
python3 -B redundancy_acceptance.py
python3 -B -m unittest -v test_redundancy.py
```

## Scrolling capture window with frozen reviews

A fixed-capacity local disk can run the capture service in scrolling mode by
adding both window and pool sizes. Omitting the flags keeps the original
capture, reader, activation and relocation behavior unchanged; scrolling mode
runs on a single volume and cannot combine with `--relocate-to`.

```sh
python3 -B http_service.py capture \
  --db /var/lib/waveform/blocks.sqlite \
  --window-blocks 1024 --pool-blocks 1026 \
  --bind 0.0.0.0 --port 8080 \
  --readers reader-a:8080 reader-b:8080
```

`--window-blocks W` (`1 ≤ W ≤ 1024`) keeps the most recently confirmed W
blocks in first-confirmation order; `--pool-blocks C` (`W ≤ C ≤ 1026`) is the
total capacity shared by the window and any open reviews. The pair is persisted
in the library and a same-database reopen with a different configuration is
rejected. An empty library or a restart with the identical configuration opens
normally; all durable data lives under the parent directory of `--db`.

Everyday reads only see the current window: once a block scrolls out, both
`GET /block/{id}` and the reader's `GET /samples/{id}` return 404 and the block
ID becomes reusable. A repeated write of the same ID with the same waveform
returns the original receipt without changing the order; a different waveform
on a block still in the window returns 409. Block IDs, waveform encoding and
write receipts use the existing formats and the same writer generations.

Reviewers freeze a selection of current blocks without stopping capture:

```sh
curl -sS -X POST http://capture:8080/review/full \
  -H 'Content-Type: application/json' \
  -d '{"blocks":["b0000","b0001"]}'
# 200 {"blocks":["b0000","b0001"]}
```

Review IDs follow the block ID rule and at most four reviews may be open at
once. Each order lists 1–W distinct current blocks in request order; if any
block is missing the whole order returns 404. Re-posting the same review ID
with the same list returns the original result even after those blocks leave
the window, while a different list returns 409; malformed bodies return 400 and
exceeding the open-review limit returns 409. `GET /review/{id}/{block}` returns
the frozen block in the ordinary `/block` shape (404 when the review is closed
or does not contain that block). `DELETE /review/{id}` returns
`{"closed":true}` and is repeatable; closing immediately releases that
review's capacity references, and closed review IDs are reusable.

Capacity C counts distinct write versions in the union of the window and the
open reviews: one write referenced by several reviews occupies a single slot,
and two captures that reused the same block ID at different times occupy
separate slots. A new capture first scrolls the oldest block out of the W-block
window; if the retained union would then exceed C, the write returns 507 with
the window, ordering, reviews and receipts all unchanged. A forced restart
recovers the window, the open reviews and the same admission outcome.

A downloader fetches a frozen review as UTF-8 NDJSON, one JSON object per line
in freeze order:

```sh
curl -sS http://capture:8080/export/full
# {"id":"b0000","samples":"<original waveform hex>","codec":"raw","generation":0}
```

`samples` is the original waveform hex (zlib blocks are decompressed and
integrity-checked), with the block's original `codec` and writer `generation`.
An unknown or closed review returns 404, and only one download runs at a time—a
concurrent one returns 409. A download whose success headers have been sent is
delivered in full even if the review is later closed or its block IDs reused;
closing the review still frees its capacity immediately, and a download itself
never occupies capacity.

The repository includes an end-to-end rehearsal that fills W=1024 with mixed
raw/zlib blocks, opens whole-window and single-block reviews, forces the 507 on
a review-pinned reuse, restarts the capture by force, pauses a download after
its headers, closes the review, drives 3,201 more writes while keeping the data
directory under 12 MiB and each receipt under two seconds, and finally verifies
the paused export line by line:

```sh
python3 -B rolling_acceptance.py
```

## Long-term archive handoff with bounded local slots

A small field station can hand confirmed waveforms to an independent long-term
archive while keeping only a bounded number of unproven blocks on disk. The
capture is enabled with both flags (N satisfies `1 ≤ N ≤ 64`):

```sh
python3 -B http_service.py capture \
  --db /var/lib/waveform/station/blocks.sqlite \
  --archive http://archive-box:8090 \
  --pending-blocks 2 \
  --bind 0.0.0.0 --port 8080
```

The archive runs as its own process with its own durable library:

```sh
python3 -B http_service.py archive \
  --db /var/lib/waveform/archive/archive.sqlite \
  --bind 0.0.0.0 --port 8090
```

All persistent capture data lives under the parent directory of `--db` (SQLite
WAL plus its `-wal`/`-shm` files). The `--archive` URL and N are recorded in the
library: an empty library opens with the given configuration, and a restart
with the identical configuration recovers every confirmed block, receipt and
slot state; a different configuration is rejected. Archive mode cannot combine
with `--window-blocks/--pool-blocks` scrolling or `--relocate-to`. Omitting
`--archive` and `--pending-blocks` keeps the original capture/reader/relocation
interface and the Compose deployment unchanged.

The archive exposes `PUT /archive/{id}` accepting exactly the block object that
the original `GET /block/{id}` returns (`generation`, `codec`, hex `data`,
original byte `size`, SHA-256 `checksum`). It decodes the waveform and verifies
size and digest before writing; malformed encoding, length or digest return
400. After the durable commit it returns 200 with the same block object. An
identical resend returns the same result; the same id with different content or
a different write receipt returns 409. `GET /archive/{id}` returns the durable
block and 404 for an unknown id.

The station's `POST /block/{id}` confirms locally with the original encoding
and writer generation and never waits for the archive. Every confirmed block
without a matching durable archive proof occupies one of the N local slots;
when all N slots are occupied, or after 4096 distinct block ids have been
confirmed, a *new* id returns 507 and is not stored. A same-waveform retry of
any confirmed id always returns its original receipt, and a different waveform
returns 409 — even when the archive is offline or the block's slot has already
been released. Delivery runs concurrently per block, so one request that is
slow or stuck (archive stored the block but withheld the reply) never blocks
other blocks; timeouts and transport errors retry with backoff, and a 409
same-id mismatch pins the slot permanently rather than releasing it.

```sh
curl -sS http://station:8080/archive-status/a
# 200 {"state":"local"}      # confirmed, no matching durable proof yet
# 200 {"state":"archived"}   # matching proof observed; slot released, also after restart
# 404 for an unknown id
```

Only a 200 response whose block verifies against the confirmed receipt
(generation, codec, size and checksum) transitions a block to `archived`; at
that moment the local waveform BLOB is reclaimed atomically (the receipt and
digest metadata remain). `GET /block/{id}` and the reader's
`GET /samples/{id}` serve `local` blocks from the station library even while
the archive is unreachable. `archived` blocks are always delivered from the
durable archive and re-verified against the confirmation; archive outage, a
missing block, or differing content/receipt yields 503, while unknown block ids
still yield 404. A block the archive already durably stored but whose proof
reply was lost is reconciled by the idempotent PUT on the next delivery pass
(and across a forced restart).

The repository includes a black-box operational rehearsal that uses real
subprocesses and a file-gated archive: N=2 with `a` durably stored but its
PUT reply withheld while `b` turns `archived` within two seconds and `a` stays
`local`; SIGKILLs both ends and reopens the capture with the archive
disconnected (reader reads `a`, `b` returns 503, both retries keep their
receipts, one new id succeeds and the next gets 507); restores the archive on
the same library and verifies `a`/`b`/the new block waveforms and
generations plus the 400/200/409/404 protocol; seeds an archive `conflict`
with different content and verifies the station's `conflict` stays readable
and keeps occupying a slot; then stores 640 distinct 4,096-byte
incompressible raw blocks while `conflict` is pinned, asserting the capture
data directory totals at most 2 MiB after every success receipt (observed
peak around 204 KiB) and verifying every archive read, retry receipt and
reader read:

```sh
python3 -B archive_acceptance.py
python3 -B -m unittest -v test_archive.py
```

## Recovery points for a replaceable capture station

After a settings switch makes a captured waveform set unusable, the source
station can keep sampling while an independent replacement station restores a
consistent historical point and continues capturing from that state. Enable
the feature on a capture library with `--recovery-points`:

```sh
python3 -B http_service.py capture \
  --db /var/lib/waveform/recovery/blocks.sqlite \
  --recovery-points \
  --bind 0.0.0.0 --port 8080 \
  --readers reader-a:8080 reader-b:8080
```

The flag enables the ordinary single SQLite/WAL library unchanged (same
`POST /block/{id}` receipts, `GET /block/{id}` objects, reader `/samples/{id}`
and the zlib activation gate). It only adds bounded snapshots: at most **8192
distinct block IDs** may be confirmed per library and at most **8 recovery
points** may be established. A new block ID or a new recovery-point number
past its limit returns `507`; retries of an existing block ID keep the
original receipt/`409` conflict semantics, and re-posting an existing
recovery-point number returns its original description even after a forced
restart. The flag is accepted only on an empty library or when reopening a
library already stamped with the same recovery configuration, and cannot be
combined with `--relocate-to`, `--window-blocks/--pool-blocks`,
`--archive/--pending-blocks` or `--replica-volumes`. Omitting the flag leaves
the original deployment and all other modes unchanged.

A recovery point is created with an empty body. Its number follows the block
ID rule (`[A-Za-z0-9_-]{1,40}`):

```sh
curl -sS -X POST http://station:8080/recovery-point/rp-20261211-01
# 200 {"id":"rp-20261211-01","token":"3f9a...32 lowercase hex...","generation":1,"codec":"zlib","count":2049}
```

The `token` is a random 128-bit, cross-library unique 32-character lowercase
hex identifier. Inside one write transaction the endpoint snapshots every
confirmed block in first-confirmation order together with the active write
setting, so the package's blocks and descriptor `generation`/`codec` describe
one serialization instant between the request and the confirmation. The
complete package is stored verbatim. `GET /recovery-point/{id}` returns that
same package as UTF-8 NDJSON with a `Content-Length` and at most 80 MiB: the
first line is the descriptor above, every following line is the original
`GET /block/{id}` object plus its `id`; each line ends with LF, block IDs are
unique and the line count equals `count`. An unknown point returns `404`.
A download whose success headers were sent is served from the stored snapshot
in memory; pausing its body never holds a database transaction, and later
captures or setting switches do not alter the stored point.

A fresh replacement station is started with the same `--recovery-points`
flag and receives the whole package:

```sh
python3 -B http_service.py capture \
  --db /var/lib/waveform/replacement/blocks.sqlite \
  --recovery-points \
  --bind 0.0.0.0 --port 8081

curl -sS -X PUT --data-binary @rp-20261211-01.ndjson \
  http://replacement:8081/restore/3f9a...32-hex-token
# 200 {"id":"rp-20261211-01","token":"...","generation":1,"codec":"zlib","count":2049}
```

Only a never-used library (no confirmed block, still the default
`generation=0/raw` setting, no recovery point and no prior restore) accepts
a package. Missing or malformed NDJSON, a failed waveform/size/checksum
verification, or a block whose write generation is above the descriptor
generation returns `400`; a path token that differs from the package's
descriptor token returns `409`. All validation finishes before any write and
the blocks plus the descriptor write setting are applied in one transaction,
so a rejection, a race with a concurrently confirmed block (for example a
`resident` block confirmed while an upload's tail is still held) or a kill
mid-upload leaves the target exactly as it was. After a successful restore the
ordinary read endpoints serve the original raw and zlib waveforms with their
original write generations, same-ID re-captures replay the original receipts,
and new IDs are encoded with the restored setting generation. A byte-identical
package may be re-sent and returns the original descriptor while preserving
every capture and setting switch made after the restore; any other valid
package returns `409`. Forced restarts on either station preserve the source
recovery points and the replacement's restored state.

The black-box rehearsal runs real subprocesses: it confirms 2048
incompressible 4096-byte raw blocks, activates zlib and confirms one block,
creates the point, switches back to raw and writes one new number, pauses the
package download after its headers, confirms 1024 more raw blocks while
asserting every receipt within two seconds and the source directory's total
logical `*-wal` size at most 6 MiB after each receipt, interrupts the download
and SIGKILLs the source to prove the reopened point still holds the old zlib
snapshot without later blocks, restores the package into a fresh station and
verifies every waveform/receipt plus the restored zlib generation, restarts
the replacement, exercises identical/conflicting re-uploads and malformed
packages, holds an upload tail across a `resident` capture (expecting 409 and
`resident` readable with package blocks absent), and kills a replacement mid
long-prefix upload to prove it reopens empty:

```sh
python3 -B recovery_acceptance.py
python3 -B -m unittest -v test_recovery.py
```

## Paired two-lane alignment on one shared clock

Two instruments keep their own sampling sequence numbers. The ordinary
`POST /block/{id}` and reader `/samples/{id}` endpoints only address one block
at a time, so an operator cannot retrieve the two waveforms on one common
clock. The plain single-library capture can opt into lane coordinates with
`--aligned` (empty library first use, or reopening a library already stamped
with the same configuration); the flag is mutually exclusive with relocation,
three-volume replication, archive handoff, scrolling windows and recovery
points, and every other deployment keeps its existing behaviour.

```sh
python3 -B http_service.py capture \
  --db /var/lib/waveform/aligned.sqlite \
  --aligned \
  --bind 0.0.0.0 --port 8080 \
  --readers reader-a:8080 reader-b:8080
```

The original `POST /block/{id}` body `{"samples":"<hex>"}` still confirms a
block with the unchanged `{"generation":N,"codec":"raw|zlib"}` receipt. A
paired confirmation adds `lane` (`"a"` or `"b"`) and `tick`, the local integer
sequence number of the block's first signed-16 sample; the block's samples
are the contiguous local interval `[tick, tick + samples - 1]` inside
`0..2^31-1`. Same-lane intervals must be disjoint and at most **8192
tick-bearing blocks** are confirmed per library. Re-posting the same block
number replays its receipt only when waveform **and** coordinates are
identical; different content, different coordinates or a same-lane interval
overlap return `409`; malformed fields return `400`; a new tick-bearing block
past the cap returns `507`. Paired blocks live in the same `blocks` table, so
`GET /block/{id}` and the old reader `GET /samples/{id}` return the original
encoded samples and writer generation exactly as before (including zlib
blocks after the ordinary capability-gated codec rollout).

A calibration is registered as one pending candidate:

```sh
curl -sS -X PUT http://station:8080/clock/cal-20261211-01 \
  -H 'Content-Type: application/json' \
  -d '{"a":[[0,0],[4192256,-2]],"b":[[0,0],[4192256,-1]]}'
# 200 {"clock":"cal-20261211-01"}
```

Clock numbers follow the block ID rule; `0` is the reserved starting
calibration with zero offsets on both lanes. Each lane has 1–8 segments
`[start, offset]`: the first start is `0`, later starts are strictly
increasing within `0..2^31-1`, and offsets are integers in `[-65536,65536]`.
Segment *k* translates local indices in `[start_k, start_{k+1})` (the last
segment to the end of the local space) onto the public clock by adding its
offset. A rollback can map several same-lane samples to one public position;
the sample with the largest local index wins. Re-registering the current or
pending number with the same configuration is an idempotent retry; a changed
configuration returns `409`; any other legal new number replaces the single
pending candidate and displaced numbers become reusable.

A candidate becomes current only after its window is proven complete on both
lanes in one serialized transaction:

```sh
curl -sS -X POST http://station:8080/clock/cal-20261211-01/activate \
  -H 'Content-Type: application/json' \
  -d '{"start":4194299,"count":6}'
# 200 {"clock":"cal-20261211-01"}
```

`S` and the last point `S+N-1` must lie in `0..2^31-1` and `1 ≤ N ≤ 128`.
A missing point on either lane returns `409 {"error":"gap"}` with both the
current and candidate unchanged; an unknown candidate number returns `404`;
retrying the active number with a legal window replays its success. Confirmed
blocks, the pending candidate and the current clock all survive a forced
restart.

Readers fetch one complete paired public window under the current calibration:

```sh
curl -sS 'http://station:8080/aligned?start=4194299&count=6'
# {"clock":"cal-20261211-01","a":"<4N hex chars>","b":"<4N hex chars>"}
```

Each lane's hex is the decoded little-endian signed-16 sample bytes ordered by
public index (so zlib-stored blocks are transparently decompressed and
checksum-verified). Invalid window parameters return `400`; an uncovered
window returns the same `409 {"error":"gap"}` as activation. Reads use one
SQLite snapshot per request, so capture commits, calibration activation and
window delivery are a single total order and every response belongs wholly
to one calibration generation; windows covered under two successive
calibrations keep succeeding during continued capture.

The black-box rehearsal confirms 2048 contiguous 4096-byte raw blocks per lane,
registers a candidate that rolls each last block back by two (lane a) and one
(lane b) sample, exercises the tail six-point window, completes lane a with a
zlib suffix and proves the gap activation while lane b is missing,
SIGKILL-restarts, completes lane b's zlib suffix and activates the original
candidate number under concurrent writes and reads, verifies the
latest-local-sample overlap tie-break, lane separation, every original block
receipt and the old reader path, then force-restarts again and asserts the
capture process `rchar` stays at or below 14 MiB from cold start through the
first complete aligned window:

```sh
python3 -B aligned_acceptance.py
python3 -B -m unittest -v test_aligned.py
```

