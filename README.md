# Online waveform encoding rollout

A scientific waveform capture service stores one immutable block per ID in SQLite WAL. The API receives a hex-encoded sequence of little-endian signed 16-bit samples. It returns the block's writer generation and encoding. A `raw` or `zlib` block carries its original byte count and SHA-256 digest. Independent reader services fetch blocks, apply the stored format and verify the exact recovered sample bytes.

The capture service checks its configured readers before activating zlib. Each reader upgrades in place with a capability marker that must be kept across process restarts. Activation changes the format for new IDs in the same database serialization order as capture. Existing IDs retain their original data and receipts, including across a format change. Changing back to raw affects future writes. Keep the upgraded capability available while any zlib blocks remain. The fixed topology and administrative endpoints assume a trusted network. Compose uses temporary storage and does not expose host ports.

Python 3.11 with SQLite and zlib from the standard library. The original synthetic demo rejects a premature rollout, upgrades the second reader, then cuts over as four clients issue writes. Both readers recover all 42 acknowledged captures byte for byte. A repeated ID with different samples is rejected. `sh check.sh` repeats this in four independent Compose containers using the existing verifier image or a compatible cached image selected through `WAVEFORM_IMAGE`.

```sh
python3 -B -m unittest -v
python3 -B demo.py
sh check.sh
```
