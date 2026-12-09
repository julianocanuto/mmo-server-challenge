# Tidepool on SpacetimeDB + Rust UDP Gateway — Architecture & Protocol Contract

> **Target Submission:** `submissions/tidepool-spacetimedb-julianocanuto/`
> **Target Machine:** AWS `c6in.2xlarge` (8 vCPU, 16 GB RAM, Ubuntu 24.04, `/dev/shm` tmpfs)
> **Goal:** 100% faithful port of Tidepool (core contract v1 + all fishing extensions + browser client) with **100% authoritative game state in SpacetimeDB 2.17.0**, paired with a high-throughput Rust UDP gateway (`sendmmsg` + UDP GSO + 8-core parallel AOI fan-out) keeping `step_tick` + SpacetimeDB round-trip **< 5 ms/tick** at 10,000+ players.

---

## 1. Version Pinning & SpacetimeDB 2.x API Rules

Verified against crates.io & official SpacetimeDB 2.x documentation (December 2026):

| Component | Exact Version | Notes |
|---|---|---|
| Rust toolchain | `stable` (≥ 1.97.0; VM has `1.100.0`) | Required MSRV for `spacetimedb 2.17.0` + target `wasm32-unknown-unknown` |
| `spacetimedb` crate (`spacetimedb-module`) | `=2.17.0` | `crate-type = ["cdylib"]` |
| `spacetimedb-sdk` crate (`udp-gateway`) | `=2.17.0` | Must match CLI `spacetime generate` version |
| SpacetimeDB CLI (`spacetime`) | `2.17.0` (latest via `https://install.spacetimedb.com`) | Installed with `--yes --root-dir /usr/local/spacetime` |

### Mandatory SpacetimeDB 2.x API Conventions (DO NOT use deprecated 0.x/1.x syntax)

1. **Table macro uses `accessor = ...` (NOT `name = ...`)**:
   ```rust
   #[spacetimedb::table(accessor = world_state)]            // private table
   #[spacetimedb::table(accessor = tick_output, public, event)] // public transient event table
   ```
2. **Event tables (`event` attribute)**:
   - Transient: never accumulate rows in SpacetimeDB storage or client cache.
   - Subscribers receive rows via `conn.db.tick_output().on_insert(|_ctx, row| { ... })`.
   - Zero delete/cleanup churn on every tick.
3. **Reducer context**:
   - `ctx.sender()` is a **method** (not a field).
   - `#[spacetimedb::reducer(init)]` takes only `ctx: &ReducerContext`.
   - Updates on tables go through `#[primary_key]` column index only: `ctx.db.world_state().id().update(row)`.
4. **Rust Client SDK (`spacetimedb-sdk = "=2.17.0"`)**:
   - Connect with `.with_database_name("tidepool")` (NOT `with_module_name`).
   - **CRITICAL FOR LATENCY:** Call `.with_confirmed_reads(false)` on `DbConnection::builder()` so SpacetimeDB delivers `tick_output` immediately without waiting for commitlog fsync durability confirmation.
   - Subscribe using the typed query builder:
     ```rust
     conn.subscription_builder()
         .on_applied(|_ctx| { /* signal ready */ })
         .on_error(|_ctx, err| { eprintln!("sub error: {err:?}"); })
         .add_query(|q| q.from.tick_output())
         .subscribe();
     ```
   - Advance connection via `conn.run_threaded()` (background SDK network thread delivers `on_insert` callbacks into an `mpsc` / `crossbeam` channel watched by the gateway's 20 Hz tick loop).
   - Do **not** use removed 1.0 APIs (`with_light_mode`, `CallReducerFlags`, `on_<reducer>`).
5. **WASM RNG rule**:
   - Do **not** depend on `getrandom` / OS entropy inside `spacetimedb-module`. Use our own deterministic `SplitMix64` seeded via `init_world(hotspot_seed, rng_salt, ...)` and persisted in `WorldState`.

---

## 2. High-Level System Architecture

```text
UDP Clients / Bots (ports 7000..7015)          Browser Client (via crates/bridge -> UDP)
        │                                                   │
        ▼                                                   ▼
┌───────────────────────────────────────────────────────────────────────────────┐
│  udp-gateway (Rust native binary, 8-core rayon + 16 mio UDP IO threads)      │
│                                                                               │
│  1. 16 UDP IO threads (1 per port):                                           │
│     - Stateless HELLO/CHALLENGE/CONNECT/ACCEPT/BYE handshake                  │
│     - Reliable lane reorder/ack/timeout (5s idle, 256 msgs/tick, 256 KB/tick) │
│     - Frame parsing & malformed-frame disconnect                              │
│     - Pushes NetEv (Open, Close, parsed CMsg) into per-IO-thread inbox        │
│                                                                               │
│  2. Main 20 Hz Tick Loop (50 ms cadence, tick 0, 1, 2, ...):                  │
│     a. Drain all 16 IO inboxes -> pack into single binary `inputs_blob`        │
│     b. Call `conn.reducers.step_tick(inputs_blob)` (1 RPC/tick over 127.0.0.1)│
│     c. Receive `TickOutput` row via `tick_output.on_insert` channel           │
│     d. Apply kills & name cache updates; unpack `snapshot` into flat SoA      │
│     e. Parallel 8-core spatial grid (400x400 counting/radix sort, zero alloc) │
│     f. Parallel 8-core AOI fan-out (150/155 radius, 50u near / 5Hz far):      │
│        build INFO, STATE, BOBBERS, LEAVE, CHAT, TICK_END + unicast + bcast    │
│     g. Pack into <=1400B UDP datagrams with UDP_SEGMENT GSO + sendmmsg        │
└──────────────────────────────────┬────────────────────────────────────────────┘
                                   │ 127.0.0.1:3000 WebSocket (BSATN, confirmed_reads=false)
                                   │ 1 reducer call/tick + 1 event row/tick
                                   ▼
┌───────────────────────────────────────────────────────────────────────────────┐
│  SpacetimeDB 2.17.0 (`spacetime start --data-dir /dev/shm/tidepool-stdb-...`) │
│                                                                               │
│  spacetimedb-module (Rust -> wasm32-unknown-unknown):                         │
│  - 100% Authoritative Game State in SpacetimeDB Tables:                       │
│    * `world_state` (singleton): tick, RNGs, hotspot, zone frenzies, stock,    │
│      server_best, terrain map (400x400), last_world cache, pending_conns      │
│    * `world_kinematics` (singleton SoA): hot per-slot arrays (alive, id,      │
│      conn_id, x, y, dx, dy, move_seq, state, layer, boat_lv, bob, next_ev)    │
│    * `player_profile` (relational, PK=player_id): name, cents, use_total,     │
│      last_use, boat_level, stats[6], eff[6], boxes, pity, pending_box,        │
│      cooler, dex_mask, best_wh, chat_ready, cast                              │
│    * `tick_output` (public event table): transient per-tick output to gateway │
└───────────────────────────────────────────────────────────────────────────────┘
```

### Why This Hits < 5 ms/tick at 10,000+ Players While Keeping 100% Authoritative State in SpacetimeDB

1. **Zero per-player reducer calls:** Instead of 10,000 WebSocket RPCs per tick, `udp-gateway` batches every network event into a single `step_tick(inputs: Vec<u8>)` call per tick (20 RPCs/sec total).
2. **Zero per-player FFI row updates for movement:**
   - Moving players update only hot kinematics (`x, y, dx, dy, move_seq, state, layer, bob, next_event`).
   - Storing hot kinematics in a single compact SoA table row (`world_kinematics`, ~38 bytes/player = 380 KB at 10,000 players) means **1 FFI read + 1 tight WASM loop (~0.2 ms) + 1 FFI update** per tick, instead of 10,000 B-tree primary-key updates (~6–12 ms).
   - Cold relational state (`player_profile`) is only read/written on low-frequency actions (`HELLO`, `Close`, `USE`, `CAST`, `HOOK`, `FIGHT_END`, `SELL`, `BUY_BOAT`, `OPEN_BOX`, `PICK`, `CHAT`, fishing timer expiry, or landing on a dock to auto-sell).
3. **Zero subscription overhead & zero row accumulation:**
   - All authoritative tables (`world_state`, `world_kinematics`, `player_profile`) are **private** (no client subscriptions).
   - Only `tick_output` is `public, event` — SpacetimeDB streams the single row to `udp-gateway` and never stores it persistently.
4. **Zero disk I/O stalls:**
   - `spacetime start --data-dir /dev/shm/tidepool-stdb-$$` places the commitlog on RAM-backed tmpfs.
   - `.with_confirmed_reads(false)` removes fsync wait from the critical path.
5. **Estimated 10,000-player tick budget (target < 50 ms):**
   - `inputs_blob` pack + loopback send: ~0.2 ms
   - WASM `step_tick` (read 2 singletons + ~500 cold actions + 10k movement + insert `tick_output`): ~1.5–3.0 ms
   - Loopback `TickOutput` delivery (~280 KB): ~0.2 ms
   - 8-core parallel spatial grid + AOI fan-out + UDP GSO `sendmmsg`: ~5–12 ms
   - **Total tick time: ~7–15 ms** (well under 50 ms budget, leaving huge headroom for 15,000–25,000+ players).

---

## 3. Complete Wire Protocol Mapping (Exact Byte Layouts)

All integers and floats are **little-endian**.
Every game frame is: `u16 len` (bytes after this field = `1 + payload.len()`, `1..=65535`) + `u8 opcode` + `payload`.
Strings (`str`) are: `u8 n` + `n` bytes of UTF-8.

### 3.1 UDP Transport Layer (Owned by `udp-gateway`, identical to `crates/common/src/udp.rs` & `crates/server/src/udp.rs`)

- **Ports:** `PORT..PORT+15` (default `7000..7015`), 16 non-blocking UDP sockets (`SO_SNDBUF`/`SO_RCVBUF` = 32 MB, `IP_PMTUDISC_DO`), 1 `mio` IO thread per port.
- **Constants:** `DGRAM_MAX = 1400`, `REL_MAX = 1300`, `DATA_HDR = 21`, `NSEG_AT = 18`, `REL_HDR = 6`, `HELLO_MIN = 32`, `RESEND_TICKS = 5`, `IDLE_TIMEOUT = 5s`, `MAX_BACKLOG = 512 KB`, `MAX_MSGS_PER_TICK = 256`, `MAX_BYTES_PER_TICK = 256 KB`.
- **Datagram kinds:**
  - `1` `HELLO`: `u64 nonce`, zero-padded to ≥ 32 bytes (C→S). Stateless reply with `CHALLENGE`.
  - `2` `CHALLENGE`: `u64 nonce, u64 cookie` (17 bytes, S→C). Cookie = keyed hash of `(addr, nonce, epoch)` where `epoch = elapsed_secs / 10` (accept current and `epoch - 1`).
  - `3` `CONNECT`: `u64 nonce, u64 cookie` (17 bytes, C→S). Validates cookie, creates session (or re-sends `ACCEPT` if same `nonce`).
  - `4` `ACCEPT`: `u64 nonce, u32 session` (13 bytes, S→C). `session = (hash(addr, nonce, u64::MAX) as u32) | 1`.
  - `5` `DATA`: `u32 session, u32 ack, u32 tick, u32 rel_next, u8 seg, u8 nseg, u16 nrel`, then `nrel × (u32 seq, u16 len, bytes)`, then unreliable frames to end (zero-padded to `DGRAM_MAX` for non-final segments when using UDP GSO `UDP_SEGMENT`).
  - `6` `BYE`: `u32 session` (5 bytes, bidirectional).
- **Lanes & per-tick ordering:**
  - **Reliable lane:** `WELCOME`, `HOTSPOT`, `WALLET`, `WORLD`, `RESULT`, `REJECT`, `FISH`, `FEED`, `INFO`, `LEAVE`, `CHAT`. Split into ≤ `REL_MAX` (1300 B) chunks on frame boundaries.
  - **Unreliable lane:** `STATE` (`0x82`), `BOBBERS` (`0xA6`), `TICK_END` (`0x87`). `STATE` is split across datagrams by 13-byte record boundaries.
  - **Within each tick `T`:** Reliable frames first (own events, shared broadcast chunks, view `INFO`/`LEAVE`/`CHAT`), then `STATE`, then `BOBBERS`, then `TICK_END`. All tagged with `tick = T`. Never send out-of-band `DATA` stamped with a future tick.
- **Malformed frames:** Any unknown opcode `< 0xA0`, truncated payload, trailing bytes, non-finite `f32` in `MOVE`/`CAST`, `FIGHT_END` with `n > 7200`, or zero-length frame MUST immediately disconnect the client. Unknown opcodes `>= 0xA0` are ignored (`CMsg::Ext`).

### 3.2 Client → Server Frames

| Op | Name | Payload (LE) | Validation / Rules |
|---|---|---|---|
| `0x01` | `HELLO` | `str name` | Must be first message (anything else before `HELLO` disconnects). Sanitize: trim, keep `is_alphanumeric() \|\| matches!(c, ' ' \| '_' \| '-' \| '.')`, trim; if empty or > 16 bytes -> `"angler{id}"`. Second `HELLO` -> `REJECT(0x01, 1)`. |
| `0x02` | `MOVE` | `u32 seq, f32 dx, f32 dy` | Non-finite disconnects. Normalize in f32 (`len = sqrt(dx²+dy²)`; if `len > 1e-6 && len.is_finite()` -> `(dx/len, dy/len)` else `(0, 0)`). Updates `move_seq = seq`. If `dir != (0,0)` and casting -> `escape(ESC_MOVED)`. |
| `0x03` | `USE` | `u32 seq` | Core cooldown: 20 ticks (1 s). If `last_use.is_some_and(\|t\| tick.wrapping_sub(t) < 20)` -> `REJECT(0x03, 15)`. Else roll `data/core.json` outcomes (`[600, 250, 100, 40, 9, 1]`, rewards `[1, 5, 25, 100, 1000, 10000]`), add reward to BOTH `use_total` and `cents`, emit `S_RESULT(seq, outcome, use_total)` + `S_WALLET(W_UPDATE)`. |
| `0x04` | `LAYER` | `u32 seq, u8 layer` | Map checked FIRST: if `!map.allowed_at(x, y, layer)` (includes `layer >= 4`) -> `REJECT(0x04, 16)`. Else if `!map.is_free(layer) && layer > 1 + boat_level` -> `REJECT(0x04, 17)`. No-op if `layer == current_layer`. Applied before tick's movement. Cancels active cast (`ESC_MOVED`). Updates vessel bits. Transitioning from boat (`!= 0`) to foot (`0`) auto-sells cooler (`W_SOLD` if non-empty, else `W_UPDATE`). |
| `0xA1` | `CAST` | `f32 x, f32 y` | Non-finite disconnects. Checks in exact order: (1) `cast.is_some() \|\| dir != (0,0)` -> `R_BAD_STATE (1)`; (2) `cooler.len() >= cooler_cap` -> `R_COOLER_FULL (5)`; (3) `dist > 80.0` -> `R_OUT_OF_RANGE (2)`; (4) `!in_bounds \|\| !is_open_water` -> `R_NOT_WATER (3)`; (5) `zone_at(x,y) > fishing_level` -> `R_ZONE_LOCKED (4)`. Rolls species (Efraimidis-Spirakis), weight/band, bite delay, 0–2 nibbles, sets bobber offset `(i8, i8)`, emits `S_FISH(F_CAST_OK)`. |
| `0xA2` | `HOOK` | *(empty)* | No cast -> `REJECT(0xA2, 1)`. `ACT_WAITING` -> clear cast + `F_SPOOKED`. `ACT_BITING && tick <= hook_until` -> start fight (`F_FIGHT`, timeout `tick + 180*20`). `ACT_BITING && tick > hook_until` -> clear cast + `F_MISSED`. `ACT_FIGHTING` -> `REJECT(0xA2, 1)`. |
| `0xA3` | `FIGHT_END` | `u16 n, n × u16 toggleTick` | `n > 7200` disconnects. Must be `ACT_FIGHTING` else `REJECT(0xA3, 1)`. Strictly increasing & `< max_ticks` else `REJECT(0xA3, 13)`. Replay `FightSim` (60 Hz), check `fight_time_ok(ticks, elapsed)` -> `ESC_TOO_FAST (4)` / `ESC_TOO_SLOW (5)`. Lost -> `ESC_LOST (0)`. Landed -> `record_catch` (`F_CAUGHT`, `W_UPDATE`, stock depletion `-0.05` min `0.2`, Fishdex completion reward, optional `FEED` entries). |
| `0xA4` | `SELL` | *(empty)* | Must be `at_town` (on foot AND within 60 units of nearest town building) -> `R_NOT_AT_TOWN (6)`. Empty cooler -> `R_EMPTY (11)`. Else sells all, emits `S_WALLET(W_SOLD, n, total)`. |
| `0xA5` | `BUY_BOAT` | `u8 level` | Checks in order: `level == 0 \|\| level >= 3` -> `R_BAD_INPUT (13)`; `!at_town` -> `R_NOT_AT_TOWN (6)`; `level <= boat_level` -> `R_ALREADY_OWNED (8)`; `level != boat_level + 1` -> `R_NEED_BOAT (9)`; `cents < price*100` -> `R_NO_MONEY (7)`. Deducts cents, upgrades `boat_level`, emits `S_WALLET(W_BOAT, level)` + `FEED_BOAT`. |
| `0xA6` | `OPEN_BOX` | `u8 tier` | `tier >= 3` -> `R_BAD_INPUT (13)`; `!at_town` -> `R_NOT_AT_TOWN (6)`; `pending_box.is_some()` -> `R_PENDING_BOX (14)`; `boat_level < b.boat_level` -> `R_NEED_BOAT (9)`; `max_bought` reached -> `R_SOLD_OUT (10)`; `cents < price` -> `R_NO_MONEY (7)`. Rolls 3 cards with soft+hard pity & first-box Rare guarantee, emits `S_WALLET(W_BOX, tier, price)` (+ `FEED_LEGENDARY_BOX` if best==3). |
| `0xA7` | `PICK` | `u8 index` | No `pending_box` -> `R_BAD_STATE (1)`; `index > 2` -> `R_BAD_INPUT (13)`. Adds boost to `stats[stat]`, recomputes `eff`, clears `pending_box`, emits `S_WALLET(W_PICKED, stat, boost)`. |
| `0xA8` | `CHAT` | `str text` | Trim; empty, `> 120` bytes, or control chars -> `R_BAD_INPUT (13)`. Optional `dev_cheats && text == "/cash"` -> `+1_000_000` cents + `W_UPDATE`. Cooldown 40 ticks (or already spoke this tick) -> `R_RATE (12)`. Queues AOI chat for fan-out. |

### 3.3 Server → Client Frames

| Op | Name | Lane | Payload (LE) |
|---|---|---|---|
| `0x81` | `WELCOME` | Rel | `u32 id, u32 tick, f32 x, f32 y, str name` |
| `0x82` | `STATE` | Unrel | `u32 tick, u16 n, n × (u32 id, f32 x, f32 y, u8 flags)` (13 B/record) |
| `0x83` | `LEAVE` | Rel | `u32 tick, u16 n, n × u32 id` (max 300 IDs/frame on UDP) |
| `0x84` | `INFO` | Rel | `u32 id, str name` (always before first `STATE` for that player) |
| `0x85` | `RESULT` | Rel | `u32 seq, u16 outcome, u64 balance` (`balance` = `use_total`, NEVER decremented by spending!) |
| `0x86` | `HOTSPOT` | Rel | `u32 tick, f32 x, f32 y, f32 radius` (on join and every 1200 ticks) |
| `0x87` | `TICK_END` | Unrel | `u32 tick, u32 lastMoveSeq, f32 x, f32 y, u8 flags, u8 layer` (last frame of tick) |
| `0x88` | `REJECT` | Rel | `u8 opcode, u8 reason` (`1..=17`) |
| `0xA1` | `FISH` | Rel | `u8 subtype` + payload: `1 CAST_OK(f32 bx, f32 by, u8 zone, u8 frenzy)`, `2 NIBBLE()`, `3 BITE(u16 windowMs)`, `4 FIGHT(u32 seed, u8 style, f64 h, f64 fill, f64 drain, f64 sc, f64 rs, u16 maxTicks)`, `5 CAUGHT(u16 sp, u32 wh, u8 band, u64 val, u64 bounty, u64 dexRew, u8 flags)`, `6 ESCAPED(u8 reason, u16 sp, u8 band)` (`0xFFFF, 0xFF` if pre-bite), `7 SPOOKED()`, `8 MISSED()` |
| `0xA2` | `WALLET` | Rel | `u64 cents, u8 cooler, u8 coolerCap, u8 boatLevel, u8 vessel, 3×u16 boxesBought, 3×u8 sinceEpic, 3×u8 sinceLeg, 6×f64 stats, u32 dexMask, u8 hasPending [, u8 tier, 3×(u8 stat, u8 rarity, f64 boost)], u8 kind, kindPayload` (`0`: empty, `1`: `u16 fish, u64 cents`, `2`: `u8 level`, `3`: `u8 tier, u64 priceCents`, `4`: `u8 stat, f64 boost`) |
| `0xA3` | `CHAT` | Rel | `u32 fromId, str text` (within 150 units of speaker, including speaker) |
| `0xA4` | `FEED` | Rel | `u8 type, u32 playerId, str name, u16 species, u32 wh, u8 band, u8 extra` (global) |
| `0xA5` | `WORLD` | Rel | `u32 tick, u8 n, n × (u8 zone, f32 x, f32 y, f32 radius, u32 endTick), 1024 × u8 density` |
| `0xA6` | `BOBBERS` | Unrel | `u32 tick, u16 n, n × (u32 id, i8 dx, i8 dy)` (max 200/frame, for players in this tick's `STATE` with `bob != (0,0)`) |

### 3.4 Critical Edge Case: `flags` Byte Vessel Encoding
From `crates/common/src/terrain.rs` (authoritative over prose in `PROTOCOL.md`):
- `flags = (vessel & 3) | ((activity & 7) << 2)`
- **Vessel (bits 0–1)** from `terrain::vessel_of_layer(layer)`:
  - `LAYER_FOOT (0)` → `VESSEL_FOOT (0)`
  - `LAYER_SKIFF (1)` → `VESSEL_SKIFF (3)`  ← **NOT 1!**
  - `LAYER_BAY (2)` → `VESSEL_BAY (1)`
  - `LAYER_OFFSHORE (3)` → `VESSEL_OFFSHORE (2)`
- **Activity (bits 2–4):** `0` idle, `1` waiting, `2` biting, `3` fighting.

---

## 4. SpacetimeDB Schema & Reducer Contract (`spacetimedb-module`)

Crate name: `tidepool-stdb` (`lib.name = "tidepool_stdb"`, `crate-type = ["cdylib"]`).

### 4.1 Helper `SpacetimeType` Structs

```rust
use spacetimedb::{table, reducer, ReducerContext, SpacetimeType, Table};

#[derive(SpacetimeType, Clone, Debug)]
pub struct CoolerFish {
    pub species: u16,
    pub wh: u32,
    pub value_cents: u64,
}

#[derive(SpacetimeType, Clone, Debug)]
pub struct BoxCard {
    pub stat: u8,
    pub rarity: u8,
    pub boost: f64,
}

#[derive(SpacetimeType, Clone, Debug)]
pub struct PendingBox {
    pub tier: u8,
    pub cards: Vec<BoxCard>, // len == 3
}

#[derive(SpacetimeType, Clone, Debug)]
pub struct FightParamsRow {
    pub h: f64,
    pub fill: f64,
    pub drain: f64,
    pub sc: f64,
    pub rs: f64,
    pub style: u8,
    pub max_ticks: u16,
}

#[derive(SpacetimeType, Clone, Debug)]
pub struct CastState {
    pub bx: f32,
    pub by: f32,
    pub zone: u8,
    pub species: u16,
    pub wh: u32,
    pub band: u8,
    pub difficulty: f64,
    pub frenzy: bool,
    pub stock_cell: u32,
    pub window_ms: u32,
    pub phase: u8,
    pub nib0: u32,
    pub nib1: u32,
    pub nib_count: u8,
    pub nib_sent: u8,
    pub bite_tick: u32,
    pub hook_until: u32,
    pub deadline: u32,
    pub seed: u32,
    pub params: Option<FightParamsRow>,
    pub fight_start: u32,
}

#[derive(SpacetimeType, Clone, Debug)]
pub struct PendingConn {
    pub conn_id: u32,
    pub opened_tick: u32,
}
```

### 4.2 Authoritative Tables

```rust
/// Singleton world state (PK id = 0). Private.
#[table(accessor = world_state)]
#[derive(Clone)]
pub struct WorldState {
    #[primary_key]
    pub id: u8,
    pub initialized: bool,
    pub dev_cheats: bool,
    pub tick: u32,
    pub next_player_id: u32,
    pub online: u32,
    // Hotspot (SplitMix64 state + current period/pos)
    pub hotspot_rng: u64,
    pub hotspot_k: u64,
    pub hotspot_x: f64,
    pub hotspot_y: f64,
    // General sim RNG (SplitMix64)
    pub sim_rng: u64,
    // Zone frenzies (zone 1 = nearshore, zone 2 = offshore)
    pub zf0_active: bool,
    pub zf0_x: f32,
    pub zf0_y: f32,
    pub zf0_end: u32,
    pub zf0_next: u32,
    pub zf1_active: bool,
    pub zf1_x: f32,
    pub zf1_y: f32,
    pub zf1_end: u32,
    pub zf1_next: u32,
    // World grids & records
    pub world_dirty: bool,
    pub server_best: Vec<u32>,   // len = 23 (species count)
    pub stock: Vec<f32>,         // len = 10_000 (100x100)
    pub last_world: Vec<u8>,     // cached S_WORLD frame for new joiners
    pub pending_conns: Vec<PendingConn>,
}

/// Singleton immutable terrain map loaded via `init_world` (PK id = 0). Private.
/// Separated from `world_state` so we NEVER rewrite 160 KB of static terrain on every tick!
#[table(accessor = terrain_data)]
#[derive(Clone)]
pub struct TerrainData {
    #[primary_key]
    pub id: u8,
    pub free_layers: u8,
    pub hot_layers: u8,
    pub cells: Vec<u8>, // 160_000 bytes (400x400 bitmask per cell)
}

/// Singleton hot per-slot kinematics (PK id = 0). Private.
/// Packed SoA arrays indexed by `slot: usize` for O(1) FFI round-trip at 10k+ players.
#[table(accessor = world_kinematics)]
#[derive(Clone)]
pub struct WorldKinematics {
    #[primary_key]
    pub id: u8,
    pub alive: Vec<u8>,          // 0 or 1
    pub player_ids: Vec<u32>,
    pub conn_ids: Vec<u32>,
    pub xs: Vec<f32>,
    pub ys: Vec<f32>,
    pub dxs: Vec<f32>,
    pub dys: Vec<f32>,
    pub move_seqs: Vec<u32>,
    pub states: Vec<u8>,         // packed (vessel | (activity << 2))
    pub layers: Vec<u8>,         // core terrain layer 0..3
    pub boat_lvs: Vec<u8>,       // hot copy of boat_level
    pub bob_xs: Vec<i8>,
    pub bob_ys: Vec<i8>,
    pub next_events: Vec<u32>,   // u32::MAX = none
    pub free_slots: Vec<u32>,
}

/// Relational cold player profile (PK = player_id, indexed by conn_id). Private.
/// Only read/written on join, leave, USE, fishing actions, town actions, or chat.
#[table(accessor = player_profile)]
#[derive(Clone)]
pub struct PlayerProfile {
    #[primary_key]
    pub player_id: u32,
    #[unique]
    pub conn_id: u32,
    pub slot: u32,
    pub name: String,
    pub cents: u64,
    pub use_total: u64,
    pub last_use_tick: u32,      // u32::MAX = never
    pub boat_level: u8,
    pub stats: Vec<f64>,         // len 6
    pub eff: Vec<f64>,           // len 6
    pub boxes_bought: Vec<u32>,  // len 3
    pub since_epic: Vec<u32>,    // len 3
    pub since_leg: Vec<u32>,     // len 3
    pub pending_box: Option<PendingBox>,
    pub cooler: Vec<CoolerFish>,
    pub dex_mask: u32,
    pub best_wh: Vec<u32>,       // len 23
    pub chat_ready: u32,
    pub cast: Option<CastState>,
}

/// Public transient event table: emitted ONCE per tick at end of `step_tick`.
/// Never accumulates rows; `udp-gateway` subscribes ONLY to this table.
#[table(accessor = tick_output, public, event)]
#[derive(Clone)]
pub struct TickOutput {
    pub tick: u32,
    pub online: u32,
    pub snapshot: Vec<u8>,   // compact binary array of alive slots (28 bytes each)
    pub joins: Vec<u8>,      // new player names for gateway INFO cache
    pub leaves: Vec<u32>,    // slots removed this tick
    pub unicast: Vec<u8>,    // per-conn reliable frames (WELCOME, HOTSPOT, WALLET, WORLD, RESULT, REJECT, FISH)
    pub broadcast: Vec<u8>,  // global reliable frames (HOTSPOT, FEED, WORLD)
    pub chats: Vec<u8>,      // per-slot chat messages for AOI-scoped S_CHAT
    pub kills: Vec<u32>,     // conn_ids to disconnect
}
```

> **Performance Note on `TerrainData`:** Separating `terrain_data` (160 KB, read-only) from `world_state` avoids re-serializing 160 KB of terrain into the commitlog every tick! Even better: inside the WASM module, after reading `terrain_data` once (or on `init_world`), we can cache the immutable 160 KB `cells` array in a WASM `static RefCell<Option<TerrainCache>>` (populated lazily from `ctx.db.terrain_data()` if empty, refreshed on `init_world`) so `step_tick` doesn't even cross FFI to read static terrain! `terrain_data` remains authoritative in SpacetimeDB if the WASM instance ever reloads.

### 4.3 Reducers

1. `#[reducer(init)] pub fn init(ctx: &ReducerContext)`
   - Inserts default uninitialized `WorldState (id=0)`, empty `TerrainData (id=0)`, empty `WorldKinematics (id=0)`.
2. `#[reducer] pub fn init_world(ctx: &ReducerContext, hotspot_seed: u64, rng_salt: u64, terrain_cells: Vec<u8>, terrain_free: u8, terrain_hot: u8, dev_cheats: bool)`
   - Resets all tables (`player_profile`, `world_kinematics`, `world_state`, `terrain_data`).
   - Validates `terrain_cells.len() == 160_000`.
   - Initializes `HotspotPath::new(hotspot_seed, &map)` and `SplitMix64(hotspot_seed ^ 0xA5A5_5A5A_DEAD_BEEF ^ rng_salt)`.
   - Sets `tick = 0`, `next_player_id = 1`, `world_dirty = true`, `stock = vec![1.0; 10_000]`, `server_best = vec![0; 23]`.
   - Emits a `TickOutput` sentinel with `tick = u32::MAX` (optional) or gateway simply awaits `init_world_then` completion callback before starting tick 0!
3. `#[reducer] pub fn step_tick(ctx: &ReducerContext, inputs: Vec<u8>)`
   - Executes one authoritative 20 Hz tick at `tick = ws.tick`:
     1. Decode and process all events in `inputs` (in arrival order): `Open`, `Close`, `Hello`, `Move`, `Use`, `Layer`, `Cast`, `Hook`, `FightEnd`, `Sell`, `BuyBoat`, `OpenBox`, `Pick`, `Chat`.
     2. Sweep `pending_conns` when `tick % 20 == 0` (kill if `tick - opened_tick >= 100`).
     3. Step movement for all alive slots with `(dx, dy) != (0, 0)` using exact `f32` `step_terrain`.
     4. Advance fishing timers for all alive slots where `next_events[slot] <= tick`.
     5. Advance hotspot (`k = tick / 1200`), zone frenzies, stock regrowth (`tick % 20 == 0`), and `S_WORLD` minimap (`world_dirty || tick % 100 == 0`).
     6. Build `TickOutput` (`tick`, `online`, `snapshot`, `joins`, `leaves`, `unicast`, `broadcast`, `chats`, `kills`).
     7. Increment `ws.tick += 1`, persist `world_state` and `world_kinematics` (1 update each), and `ctx.db.tick_output().insert(output)`.

---

## 5. Binary Batch Formats (`inputs` & `TickOutput`)

Shared little-endian binary encoding (duplicated in a small `wire_batch.rs` module in both `spacetimedb-module` and `udp-gateway`, keeping zero external path deps):

### 5.1 `step_tick(inputs: Vec<u8>)` Format
Sequential records until EOF. Each record starts with `u8 tag` + `u32 conn_id`:

| Tag | Event | Additional Payload (LE) |
|---|---|---|
| `1` | `Open` | *(none)* |
| `2` | `Close` | *(none)* |
| `3` | `Hello` | `u8 name_len, [u8; name_len]` |
| `4` | `Move` | `u32 seq, f32 dx, f32 dy` |
| `5` | `Use` | `u32 seq` |
| `6` | `Layer` | `u32 seq, u8 layer` |
| `7` | `Cast` | `f32 x, f32 y` |
| `8` | `Hook` | *(none)* |
| `9` | `FightEnd` | `u16 n, n × u16 toggle` |
| `10` | `Sell` | *(none)* |
| `11` | `BuyBoat` | `u8 level` |
| `12` | `OpenBox` | `u8 tier` |
| `13` | `Pick` | `u8 index` |
| `14` | `Chat` | `u8 text_len, [u8; text_len]` |

### 5.2 `TickOutput` Binary Field Formats

1. **`snapshot: Vec<u8>`**:
   - Header: `u32 max_slots` (total slot table length `kin.alive.len()` so gateway can size flat arrays once), `u32 alive_count`.
   - Followed by `alive_count` × **28-byte** packed records:
     ```text
     [0..4]   u32 slot
     [4..8]   u32 player_id
     [8..12]  u32 conn_id
     [12..16] f32 x
     [16..20] f32 y
     [20..24] u32 move_seq
     [24]     u8  state      (packed vessel + activity)
     [25]     u8  layer      (core terrain layer 0..3)
     [26]     i8  bob_x
     [27]     i8  bob_y
     ```
2. **`joins: Vec<u8>`**:
   - Sequential records until EOF: `u32 slot, u32 player_id, u32 conn_id, u8 name_len, [u8; name_len]`.
3. **`unicast: Vec<u8>`**:
   - Sequential records until EOF: `u32 slot, u32 bytes_len, [u8; bytes_len]` (already encoded as wire frames ready to prepend to `view.events`).
4. **`broadcast: Vec<u8>`**:
   - Raw concatenated wire frames (`S_HOTSPOT`, `S_FEED`, `S_WORLD`) ready for `udp::chunk_broadcast(&broadcast)`.
5. **`chats: Vec<u8>`**:
   - Sequential records until EOF: `u32 slot, u8 text_len, [u8; text_len]`.

---

## 6. `udp-gateway` Design (Zero-Alloc Fan-Out & 8-Core `sendmmsg`)

`udp-gateway` is a native Rust binary that mirrors the proven high-performance UDP + spatial grid + rayon fan-out pipeline from `crates/server/src/{udp.rs, game.rs}`, while delegating 100% of authoritative state & simulation to SpacetimeDB:

1. **Startup sequence:**
   - Parse CLI/env: `HOTSPOT_SEED` (or `FRENZY_SEED`, default `1`), `DEV_CHEATS` (`"1"`), `--bind` (`0.0.0.0`), `--port` (`7000`), `--ports` (`16`), `--workers` (cores), `--senders` (`0`), `--terrain` (`terrain.txt`), `--stdb-uri` (`http://127.0.0.1:3000`), `--stdb-db` (`tidepool`).
   - Raise `RLIMIT_NOFILE` to hard limit.
   - Load & validate `TerrainMap` (`terrain.txt` or `none`).
   - Connect to SpacetimeDB via generated `module_bindings::DbConnection::builder().with_uri(&uri).with_database_name(&db).with_confirmed_reads(false).build()`.
   - Start `conn.run_threaded()`.
   - Register `conn.db.tick_output().on_insert(|_ctx, row| { tick_tx.send(row.clone()); })`.
   - Subscribe to `tick_output` and wait for `on_applied`.
   - Call `conn.reducers.init_world_then(seed, now_nanos(), map.cells, map.free, map.hot, dev_cheats, ...)` and wait for `Ok(Ok(()))`.
   - Bind 16 UDP sockets (`PORT..PORT+15`) and spawn 16 `mio` IO threads.
   - Enter 20 Hz tick loop (50 ms cadence).
2. **Per-tick execution:**
   - Drain all 16 IO inboxes:
     - `NetEv::Open { conn, shared }` → insert into `conn_peers: HashMap<u32, Arc<Session>>` + append `Open(conn)` to `inputs_blob`.
     - `NetEv::Close { conn }` → remove from `conn_peers` + append `Close(conn)` to `inputs_blob`.
     - `NetEv::Msg { conn, msg }` → append encoded message to `inputs_blob`.
   - Call `conn.reducers.step_tick(inputs_blob)` and block on `tick_rx.recv()` for matching `TickOutput`.
   - Apply `kills` (set `session.kill = true`), `leaves` (clear `alive[slot]`, `views[slot]`, `slot_peer[slot]`), and `joins` (bind `slot_peer[slot] = conn_peers[conn_id]`, set `names[slot]`).
   - Unpack `snapshot` into flat SoA arrays (`alive`, `ids`, `xs`, `ys`, `states`, `prev_states`, `layers`, `move_seq`, `bob`), distribute `unicast` into `views[slot].events` and `chats` into `chat_idx[slot]` / `chats`.
   - Parallel 8-core `encode_and_grid` (13-byte `STATE_RECORD` + `FL_CHANGED`/`FL_CHAT`/`FL_DUE` + `par_sort_unstable` over 400×400 spatial grid, zero per-tick heap allocations after warmup).
   - Parallel 8-core `fanout` (`build_view` with thread-local generation-stamped visibility set, 150/155 hysteresis, 50u near / 5 Hz far ring, `S_INFO` before first `S_STATE`, `S_BOBBERS`, `S_LEAVE`, `S_CHAT`, `S_TICK_END`) → `udp::send_tick` with `UDP_SEGMENT` GSO + `sendmmsg` batches of 32 → `udp::flush_workers`.
   - Call `io.tick_flush()` on all 16 IO handles.
   - Sleep until `next_tick` (`start + (tick+1) * 50ms`).

---

## 7. Self-Contained Submission Layout

Everything lives inside `submissions/tidepool-spacetimedb-julianocanuto/` (zero paths pointing outside):

```text
submissions/tidepool-spacetimedb-julianocanuto/
├── DESIGN.md                       # This contract (owned by architect)
├── README.md                       # Submission overview, architecture, how to play
├── install.sh                      # Root: installs Rust + wasm32 target + SpacetimeDB CLI 2.17.0
├── build.sh                        # Non-root: builds WASM -> spacetime generate -> builds udp-gateway
├── run.sh                          # Non-root: starts spacetime in /dev/shm, publishes WASM, runs udp-gateway
├── setup.sh                        # Optional extra sysctl (no-op `true`, ops/tune-linux.sh covers all)
├── terrain.txt                     # Copy of data/tidepool_terrain.txt (used by tide-bot --terrain)
├── data/
│   ├── core.json                   # Copy of data/core.json
│   ├── game_data.json              # Copy of data/game_data.json (also served by bridge at /data/)
│   └── tidepool_terrain.txt        # Copy of data/tidepool_terrain.txt (served by bridge at /data/)
├── web/                            # Copy of web/ (index.html, app.js, fish.js, sim.js, style.css, terrain.js)
├── spacetimedb-module/
│   ├── Cargo.toml                  # spacetimedb = "=2.17.0", serde, serde_json; crate-type = ["cdylib"]
│   └── src/
│       ├── lib.rs                  # Tables, init, init_world, step_tick, full Tidepool simulation
│       ├── core.rs                 # Core contract numbers, step_terrain, HotspotPath, SplitMix64
│       ├── data.rs                 # Embedded game_data.json (include_str!("../../data/game_data.json"))
│       ├── proto.rs                # Wire frame encoders (begin/end/Put) & constants
│       ├── rules.rs                # All Tidepool formulas (stats, fight params, weight, boxes, pity)
│       ├── sim.rs                  # Deterministic 60 Hz FightSim & replay
│       ├── terrain.rs              # Coastline, docks, piers, zones, vessel_of_layer
│       └── wire_batch.rs           # Binary decoder for `inputs` & encoder for `TickOutput`
└── udp-gateway/
    ├── Cargo.toml                  # spacetimedb-sdk = "=2.17.0", mio, rayon, libc, serde, serde_json
    └── src/
        ├── main.rs                 # CLI/env parsing, RLIMIT_NOFILE, STDB connect/subscribe/init_world, tick loop
        ├── module_bindings/        # Generated by `spacetime generate --lang rust` in build.sh
        ├── fanout.rs               # Flat SoA world view, 400x400 grid, parallel AOI build_view
        ├── map.rs                  # TerrainMap loader & validator
        ├── proto.rs                # Wire protocol parser (parse_client, for_each_frame, constants)
        ├── udp.rs                  # 16-port mio UDP IO threads, cookie handshake, reliable lane, GSO sendmmsg
        └── wire_batch.rs           # Binary encoder for `inputs` & decoder for `TickOutput`
```

---

## 8. Phase 2 Builder Handoff Notes

1. **`stdb-module` builder** (owns `spacetimedb-module/`):
   - Pin `spacetimedb = "=2.17.0"` in `spacetimedb-module/Cargo.toml` (`[lib] crate-type = ["cdylib"]`, `[profile.release] opt-level = 3, lto = true, codegen-units = 1`).
   - Implement exact tables (`WorldState`, `TerrainData`, `WorldKinematics`, `PlayerProfile`, `TickOutput`) and reducers (`init`, `init_world`, `step_tick`) from §4.
   - Port all Tidepool logic faithfully from `crates/common/src/` and `crates/server/src/game.rs` — double-check:
     - `USE` credits BOTH `use_total` and `cents`, and `S_RESULT` reports `use_total` (never decremented by purchases).
     - `LAYER` checks `map.allowed_at` FIRST (`REJECT 16`) before locked-layer check (`REJECT 17`).
     - `vessel_of_layer`: `0 -> 0 (foot)`, `1 -> 3 (skiff)`, `2 -> 1 (bay)`, `3 -> 2 (offshore)`.
     - `escape` pre-bite sends `(0xFFFF, 0xFF)` for `(species, band)`.
     - `tick` starts at `0` and increments at the END of `step_tick`.
   - Verify compilation with `cargo build --manifest-path spacetimedb-module/Cargo.toml --target wasm32-unknown-unknown --release` (and add unit tests for `step_terrain`, `HotspotPath`, `FightSim`, `wire_batch`, and core rules).
2. **`udp-gateway` builder** (owns `udp-gateway/`):
   - Pin `spacetimedb-sdk = "=2.17.0"` in `udp-gateway/Cargo.toml`.
   - Ensure `wire_batch.rs` matches §5 byte-for-byte with `spacetimedb-module/src/wire_batch.rs`.
   - Use `.with_confirmed_reads(false)` on `DbConnection::builder()`, subscribe ONLY to `tick_output`, wait for `on_applied`, call `init_world_then(...)` and wait for success before binding UDP ports (ensures `HELLO` is never answered before tick 0 is ready).
   - Port `crates/server/src/udp.rs` + `crates/common/src/udp.rs` + `fanout` from `crates/server/src/game.rs` verbatim for zero-regression UDP transport & AOI correctness.
   - Keep `udp-gateway/src/module_bindings/` generated via `spacetime generate` (do not hand-edit generated files).
3. **`packaging` builder** (owns `install.sh`, `build.sh`, `run.sh`, `setup.sh`, `README.md`, `terrain.txt`, `data/`, `web/`):
   - Copy `data/core.json`, `data/game_data.json`, `data/tidepool_terrain.txt` into `data/`, copy `data/tidepool_terrain.txt` to `terrain.txt`, and copy `web/*` into `web/`.
   - `install.sh` (root): install Rust + `wasm32-unknown-unknown` target into `/usr/local/rustup` (with `/usr/local/bin/{cargo,rustc,rustup}` wrappers), and install SpacetimeDB CLI via `curl -sSf https://install.spacetimedb.com | sh -s -- --yes --root-dir /usr/local/spacetime`, `chmod -R a+rX /usr/local/spacetime`, and create `/usr/local/bin/spacetime` wrapper passing `--root-dir /usr/local/spacetime "$@"`.
   - `build.sh` (non-root): build `spacetimedb-module` (`--target wasm32-unknown-unknown --release`), run `spacetime generate --lang rust --out-dir udp-gateway/src/module_bindings --bin-path spacetimedb-module/target/wasm32-unknown-unknown/release/tidepool_stdb.wasm`, then `cargo build --manifest-path udp-gateway/Cargo.toml --release`.
   - `run.sh` (non-root): create `/dev/shm/tidepool-stdb-$$` (fallback `/tmp/tidepool-stdb-$$`), start `spacetime start --data-dir "$DATA_DIR" --listen-addr "127.0.0.1:$STDB_PORT"` in background, wait for ready, publish prebuilt `.wasm` with `--server "http://127.0.0.1:$STDB_PORT" --anonymous --yes --bin-path ...`, run `udp-gateway`, and clean up both processes + `$DATA_DIR` on `EXIT INT TERM` (no `exec`, so trap fires cleanly!).
