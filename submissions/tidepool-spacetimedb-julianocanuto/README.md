# Tidepool on SpacetimeDB

A 100% faithful port of **Tidepool** (the reference fishing MMO for the MMO Server Challenge) powered by **SpacetimeDB 2.17.0** as the authoritative game server, paired with a high-throughput **Rust UDP gateway** for core v1 protocol transport and 8-core parallel AOI fan-out.

## Architecture

```text
UDP Clients / Bots (ports 7000..7015)          Browser Client (via tide-bridge -> UDP)
        │                                                   │
        ▼                                                   ▼
┌─────────────────────────────────────────────────────────────────────────┐
│ udp-gateway (Rust native binary)                                        │
│  • 16 mio UDP IO threads (cookie handshake, 2-lane framing, <=1400B)    │
│  • 20 Hz tick driver: batches all events into 1 `step_tick` RPC/tick    │
│  • Zero-alloc 400x400 spatial grid + 8-core rayon AOI fan-out           │
│  • Batched UDP GSO (`UDP_SEGMENT`) + `sendmmsg`                         │
└──────────────────────────────────┬──────────────────────────────────────┘
                                   │ 127.0.0.1:3000 (BSATN, confirmed_reads=false)
                                   ▼
┌─────────────────────────────────────────────────────────────────────────┐
│ SpacetimeDB 2.17.0 (`spacetimedb-module`, wasm32-unknown-unknown)       │
│  • 100% authoritative state in SpacetimeDB tables:                      │
│    - `world_state`: tick, SplitMix64 RNGs, hotspot, frenzies, stock     │
│    - `terrain_data`: immutable 400x400 terrain bitmask                  │
│    - `world_kinematics`: packed SoA hot arrays (1 FFI read/write/tick)  │
│    - `player_profile`: relational per-player cold state                 │
│    - `tick_output` (public event table): transient per-tick output      │
└─────────────────────────────────────────────────────────────────────────┘
```

### Key Performance & Correctness Highlights

- **Single batched reducer per tick:** All joins, leaves, moves, `USE` rolls, `LAYER` switches, and Tidepool fishing extensions (`0xA1–0xA8`) are packed into one binary `step_tick(inputs)` call per 50 ms tick (20 RPCs/sec total).
- **Private SoA kinematics + transient event output:** Hot movement state lives in a single `world_kinematics` row (~38 B/player), avoiding per-player FFI row churn, while `udp-gateway` subscribes exclusively to the transient `tick_output` event table with `confirmed_reads = false`.
- **RAM-backed SpacetimeDB storage:** `run.sh` launches `spacetime start` on `/dev/shm` tmpfs (with automatic fallback to `/tmp` on small `/dev/shm` containers) and publishes the prebuilt `.wasm` via `--bin-path` for sub-second startup.
- **100% Tidepool gameplay & core v1 parity:** Exact `f32` terrain movement (`free 3`, `hotspot 2`), `REJECT` 15/16/17 semantics, `core.json` `USE` odds and separate `use_total`, seeded 60 s hotspot jumps, casting/nibbles/bites, deterministic 60 Hz fight replay, Fishdex, boats, tackle boxes with pity, dock auto-sell, chat rate-limiting, global feed, world density minimap, and bobbers.

See [`DESIGN.md`](DESIGN.md) for the complete wire protocol and SpacetimeDB schema specification.

## Install, Build, and Run

All scripts are self-contained and run from inside `submissions/tidepool-spacetimedb-julianocanuto/`:

```bash
# 1. Install Rust (+ wasm32-unknown-unknown) and SpacetimeDB CLI 2.17.0 (as root on clean Ubuntu 24.04)
sudo ./install.sh

# 2. Build the WASM module, generate Rust bindings, and build udp-gateway (non-root)
./build.sh

# 3. Start SpacetimeDB + udp-gateway in the foreground (non-root)
HOTSPOT_SEED=42 PORT=7000 ./run.sh
```

## Conformance Testing & Browser Play

From the repository root:

```bash
# Run the core v1 conformance check against the running server
cargo run --release -p tide-bot -- \
  --port 7000 --seed 42 --transport udp \
  --terrain submissions/tidepool-spacetimedb-julianocanuto/terrain.txt \
  --mode check --count 200 --secs 120

# Play in the browser via tide-bridge (serves web/ at / and data/ at /data/)
cargo run --release -p tide-bridge -- \
  --udp 127.0.0.1:7000 --http 0.0.0.0:8080 \
  --web submissions/tidepool-spacetimedb-julianocanuto/web \
  --data submissions/tidepool-spacetimedb-julianocanuto/data
```
