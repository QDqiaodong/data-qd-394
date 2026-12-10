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
