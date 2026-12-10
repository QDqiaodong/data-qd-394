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
