//! Tidepool authoritative game simulation module for SpacetimeDB 2.17.0.

pub mod core_game;
pub mod data;
pub mod proto;
pub mod rules;
pub mod sim;
pub mod terrain;
pub mod wire_batch;

use crate::core_game::{core as core_cfg, step_terrain, unit_dir, HotspotPath, SplitMix64, TerrainMap};
use crate::data::{game, NUM_STATS, STAT_BITE, STAT_LINE, STAT_LUCK, STAT_MARKET, STAT_REEL, STAT_ROD};
use crate::proto::*;
use crate::sim::{replay, FightParams, Outcome};
use crate::terrain::WORLD;
use crate::wire_batch::{
    decode_inputs, push_chat, push_join, push_snapshot_record, push_unicast, InputEvent,
    SNAPSHOT_RECORD_BYTES,
};

use spacetimedb::{reducer, table, ReducerContext, SpacetimeType, Table};
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};

pub const TICK_HZ: u32 = 20;
const STOCK_CELL: f64 = 100.0;
const STOCK_GRID: usize = 100;
const DENSITY: usize = 32;
const NONE: u32 = u32::MAX;

// ------------------------------------------------------------------ SpacetimeDB Types

#[derive(SpacetimeType, Clone, Debug, PartialEq)]
pub struct CoolerFish {
    pub species: u16,
    pub wh: u32,
    pub value_cents: u64,
}

#[derive(SpacetimeType, Clone, Debug, PartialEq)]
pub struct BoxCard {
    pub stat: u8,
    pub rarity: u8,
    pub boost: f64,
}

#[derive(SpacetimeType, Clone, Debug, PartialEq)]
pub struct PendingBox {
    pub tier: u8,
    pub cards: Vec<BoxCard>, // len == 3
}

#[derive(SpacetimeType, Clone, Debug, PartialEq)]
pub struct FightParamsRow {
    pub h: f64,
    pub fill: f64,
    pub drain: f64,
    pub sc: f64,
    pub rs: f64,
    pub style: u8,
    pub max_ticks: u16,
}

impl From<FightParams> for FightParamsRow {
    fn from(p: FightParams) -> Self {
        FightParamsRow {
            h: p.h,
            fill: p.fill,
            drain: p.drain,
            sc: p.sc,
            rs: p.rs,
            style: p.style,
            max_ticks: p.max_ticks,
        }
    }
}

impl From<&FightParamsRow> for FightParams {
    fn from(p: &FightParamsRow) -> Self {
        FightParams {
            h: p.h,
            fill: p.fill,
            drain: p.drain,
            sc: p.sc,
            rs: p.rs,
            style: p.style,
            max_ticks: p.max_ticks,
        }
    }
}

#[derive(SpacetimeType, Clone, Debug, PartialEq)]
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

#[derive(SpacetimeType, Clone, Debug, PartialEq)]
pub struct PendingConn {
    pub conn_id: u32,
    pub opened_tick: u32,
}

// ------------------------------------------------------------------ SpacetimeDB Tables

/// Singleton world state (PK id = 0). Private.
#[table(accessor = world_state)]
#[derive(Clone, Debug)]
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
    pub server_best: Vec<u32>,
    pub stock: Vec<f32>,
    pub last_world: Vec<u8>,
    pub pending_conns: Vec<PendingConn>,
}

/// Singleton immutable terrain map loaded via `init_world` (PK id = 0). Private.
#[table(accessor = terrain_data)]
#[derive(Clone, Debug)]
pub struct TerrainData {
    #[primary_key]
    pub id: u8,
    pub free_layers: u8,
    pub hot_layers: u8,
    pub cells: Vec<u8>,
}

/// Singleton hot per-slot kinematics (PK id = 0). Private.
#[table(accessor = world_kinematics)]
#[derive(Clone, Debug)]
pub struct WorldKinematics {
    #[primary_key]
    pub id: u8,
    pub alive: Vec<u8>,
    pub player_ids: Vec<u32>,
    pub conn_ids: Vec<u32>,
    pub xs: Vec<f32>,
    pub ys: Vec<f32>,
    pub dxs: Vec<f32>,
    pub dys: Vec<f32>,
    pub move_seqs: Vec<u32>,
    pub states: Vec<u8>,
    pub layers: Vec<u8>,
    pub boat_lvs: Vec<u8>,
    pub bob_xs: Vec<i8>,
    pub bob_ys: Vec<i8>,
    pub next_events: Vec<u32>,
    pub free_slots: Vec<u32>,
}

/// Relational cold player profile (PK = player_id, indexed by conn_id). Private.
#[table(accessor = player_profile)]
#[derive(Clone, Debug)]
pub struct PlayerProfile {
    #[primary_key]
    pub player_id: u32,
    #[unique]
    pub conn_id: u32,
    pub slot: u32,
    pub name: String,
    pub cents: u64,
    pub use_total: u64,
    pub last_use_tick: u32,
    pub boat_level: u8,
    pub stats: Vec<f64>,
    pub eff: Vec<f64>,
    pub boxes_bought: Vec<u32>,
    pub since_epic: Vec<u32>,
    pub since_leg: Vec<u32>,
    pub pending_box: Option<PendingBox>,
    pub cooler: Vec<CoolerFish>,
    pub dex_mask: u32,
    pub best_wh: Vec<u32>,
    pub chat_ready: u32,
    pub cast: Option<CastState>,
}

/// Public transient event table: emitted ONCE per tick at end of `step_tick`.
#[table(accessor = tick_output, public, event)]
#[derive(Clone, Debug)]
pub struct TickOutput {
    pub tick: u32,
    pub online: u32,
    pub snapshot: Vec<u8>,
    pub joins: Vec<u8>,
    pub leaves: Vec<u32>,
    pub unicast: Vec<u8>,
    pub broadcast: Vec<u8>,
    pub chats: Vec<u8>,
    pub kills: Vec<u32>,
}

// ------------------------------------------------------------------ WASM Caches

struct ConnSlotCache {
    last_tick: u32,
    map: HashMap<u32, usize>,
}

impl Default for ConnSlotCache {
    fn default() -> Self {
        ConnSlotCache {
            last_tick: u32::MAX,
            map: HashMap::new(),
        }
    }
}

thread_local! {
    static TERRAIN_CACHE: RefCell<Option<TerrainMap>> = const { RefCell::new(None) };
    static CONN_SLOT_CACHE: RefCell<ConnSlotCache> = RefCell::new(ConnSlotCache::default());
}

// ------------------------------------------------------------------ Default Builders

pub fn default_world_state() -> WorldState {
    WorldState {
        id: 0,
        initialized: false,
        dev_cheats: false,
        tick: 0,
        next_player_id: 1,
        online: 0,
        hotspot_rng: 0,
        hotspot_k: 0,
        hotspot_x: 0.0,
        hotspot_y: 0.0,
        sim_rng: 0,
        zf0_active: false,
        zf0_x: 0.0,
        zf0_y: 0.0,
        zf0_end: 0,
        zf0_next: 0,
        zf1_active: false,
        zf1_x: 0.0,
        zf1_y: 0.0,
        zf1_end: 0,
        zf1_next: 0,
        world_dirty: true,
        server_best: Vec::new(),
        stock: Vec::new(),
        last_world: Vec::new(),
        pending_conns: Vec::new(),
    }
}

pub fn default_world_kinematics() -> WorldKinematics {
    WorldKinematics {
        id: 0,
        alive: Vec::new(),
        player_ids: Vec::new(),
        conn_ids: Vec::new(),
        xs: Vec::new(),
        ys: Vec::new(),
        dxs: Vec::new(),
        dys: Vec::new(),
        move_seqs: Vec::new(),
        states: Vec::new(),
        layers: Vec::new(),
        boat_lvs: Vec::new(),
        bob_xs: Vec::new(),
        bob_ys: Vec::new(),
        next_events: Vec::new(),
        free_slots: Vec::new(),
    }
}

pub fn build_initialized_world(
    hotspot_seed: u64,
    rng_salt: u64,
    map: &TerrainMap,
    dev_cheats: bool,
) -> WorldState {
    let g = game();
    let big = HotspotPath::new(hotspot_seed, map);
    let mut rng = SplitMix64(hotspot_seed ^ 0xA5A5_5A5A_DEAD_BEEF ^ rng_salt);
    let zf0_next = 600 + rng.below(1200);
    let zf1_next = 600 + rng.below(1200);
    WorldState {
        id: 0,
        initialized: true,
        dev_cheats,
        tick: 0,
        next_player_id: 1,
        online: 0,
        hotspot_rng: big.rng.0,
        hotspot_k: big.k,
        hotspot_x: big.x,
        hotspot_y: big.y,
        sim_rng: rng.0,
        zf0_active: false,
        zf0_x: 0.0,
        zf0_y: 0.0,
        zf0_end: 0,
        zf0_next,
        zf1_active: false,
        zf1_x: 0.0,
        zf1_y: 0.0,
        zf1_end: 0,
        zf1_next,
        world_dirty: true,
        server_best: vec![0; g.species.len()],
        stock: vec![1.0; STOCK_GRID * STOCK_GRID],
        last_world: Vec::new(),
        pending_conns: Vec::new(),
    }
}

// ------------------------------------------------------------------ ProfileStore Abstraction

pub trait ProfileStore {
    fn get_by_player_id(&self, player_id: u32) -> Option<PlayerProfile>;
    fn insert(&mut self, profile: PlayerProfile);
    fn update(&mut self, profile: PlayerProfile);
    fn delete_by_player_id(&mut self, player_id: u32);
}

struct DbProfileStore<'a>(&'a ReducerContext);

impl ProfileStore for DbProfileStore<'_> {
    #[inline]
    fn get_by_player_id(&self, player_id: u32) -> Option<PlayerProfile> {
        self.0.db.player_profile().player_id().find(player_id)
    }
    #[inline]
    fn insert(&mut self, profile: PlayerProfile) {
        self.0.db.player_profile().insert(profile);
    }
    #[inline]
    fn update(&mut self, profile: PlayerProfile) {
        self.0.db.player_profile().player_id().update(profile);
    }
    #[inline]
    fn delete_by_player_id(&mut self, player_id: u32) {
        self.0.db.player_profile().player_id().delete(player_id);
    }
}

// ------------------------------------------------------------------ Reducers

#[reducer(init)]
pub fn init(ctx: &ReducerContext) {
    if ctx.db.world_state().id().find(0).is_none() {
        ctx.db.world_state().insert(default_world_state());
    }
    if ctx.db.terrain_data().id().find(0).is_none() {
        ctx.db.terrain_data().insert(TerrainData {
            id: 0,
            free_layers: 0xF,
            hot_layers: 0xF,
            cells: Vec::new(),
        });
    }
    if ctx.db.world_kinematics().id().find(0).is_none() {
        ctx.db.world_kinematics().insert(default_world_kinematics());
    }
}

#[reducer]
pub fn init_world(
    ctx: &ReducerContext,
    hotspot_seed: u64,
    rng_salt: u64,
    terrain_cells: Vec<u8>,
    terrain_free: u8,
    terrain_hot: u8,
    dev_cheats: bool,
) {
    let expected = core_cfg().terrain.grid * core_cfg().terrain.grid;
    assert_eq!(
        terrain_cells.len(),
        expected,
        "terrain_cells must have length {expected}"
    );

    // Clear all existing player profiles
    let existing_ids: Vec<u32> = ctx.db.player_profile().iter().map(|p| p.player_id).collect();
    for pid in existing_ids {
        ctx.db.player_profile().player_id().delete(pid);
    }

    let map = TerrainMap::from_cells(terrain_cells.clone(), terrain_free, terrain_hot);
    let td = TerrainData {
        id: 0,
        free_layers: map.free,
        hot_layers: map.hot,
        cells: terrain_cells,
    };
    if ctx.db.terrain_data().id().find(0).is_some() {
        ctx.db.terrain_data().id().update(td);
    } else {
        ctx.db.terrain_data().insert(td);
    }

    let ws = build_initialized_world(hotspot_seed, rng_salt, &map, dev_cheats);
    if ctx.db.world_state().id().find(0).is_some() {
        ctx.db.world_state().id().update(ws);
    } else {
        ctx.db.world_state().insert(ws);
    }

    let kin = default_world_kinematics();
    if ctx.db.world_kinematics().id().find(0).is_some() {
        ctx.db.world_kinematics().id().update(kin);
    } else {
        ctx.db.world_kinematics().insert(kin);
    }

    TERRAIN_CACHE.with(|c| *c.borrow_mut() = Some(map));
    CONN_SLOT_CACHE.with(|c| {
        let mut cache = c.borrow_mut();
        cache.map.clear();
        cache.last_tick = 0;
    });
}

#[reducer]
pub fn step_tick(ctx: &ReducerContext, inputs: Vec<u8>) {
    let mut ws = ctx
        .db
        .world_state()
        .id()
        .find(0)
        .expect("world_state missing");
    assert!(ws.initialized, "init_world must be called before step_tick");

    let mut kin = ctx
        .db
        .world_kinematics()
        .id()
        .find(0)
        .expect("world_kinematics missing");

    // Load cached immutable terrain map (lazily populated from terrain_data if WASM reloaded)
    TERRAIN_CACHE.with(|tcache| {
        if tcache.borrow().is_none() {
            let td = ctx
                .db
                .terrain_data()
                .id()
                .find(0)
                .expect("terrain_data missing");
            *tcache.borrow_mut() = Some(TerrainMap::from_cells(
                td.cells,
                td.free_layers,
                td.hot_layers,
            ));
        }
    });

    let output = TERRAIN_CACHE.with(|tcache| {
        let map_ref = tcache.borrow();
        let map = map_ref.as_ref().unwrap();
        CONN_SLOT_CACHE.with(|ccache| {
            let mut cache = ccache.borrow_mut();
            if cache.last_tick != ws.tick {
                cache.map.clear();
                for slot in 0..kin.alive.len() {
                    if kin.alive[slot] != 0 {
                        cache.map.insert(kin.conn_ids[slot], slot);
                    }
                }
            }
            let mut store = DbProfileStore(ctx);
            let out = execute_tick_with_cache(
                &mut ws,
                &mut kin,
                map,
                &mut store,
                &mut cache.map,
                &inputs,
            );
            cache.last_tick = ws.tick;
            out
        })
    });

    ctx.db.world_state().id().update(ws);
    ctx.db.world_kinematics().id().update(kin);
    ctx.db.tick_output().insert(output);
}

// ------------------------------------------------------------------ Core Tick Engine

/// Execute one authoritative 20 Hz tick (also callable directly from native tests).
pub fn execute_tick(
    ws: &mut WorldState,
    kin: &mut WorldKinematics,
    map: &TerrainMap,
    store: &mut dyn ProfileStore,
    inputs: &[u8],
) -> TickOutput {
    let mut conn_slot = HashMap::with_capacity(ws.online as usize);
    for slot in 0..kin.alive.len() {
        if kin.alive[slot] != 0 {
            conn_slot.insert(kin.conn_ids[slot], slot);
        }
    }
    execute_tick_with_cache(ws, kin, map, store, &mut conn_slot, inputs)
}

struct TickRunner<'a> {
    ws: &'a mut WorldState,
    kin: &'a mut WorldKinematics,
    map: &'a TerrainMap,
    store: &'a mut dyn ProfileStore,
    conn_slot: &'a mut HashMap<u32, usize>,
    rng: SplitMix64,
    // Per-tick output accumulators
    unicast_order: Vec<u32>,
    unicast_map: HashMap<u32, Vec<u8>>,
    broadcast: Vec<u8>,
    joins: Vec<(u32, u32, u32, String)>,
    leaves: Vec<u32>,
    chats: Vec<(u32, String)>,
    chatted_slots: HashSet<u32>,
    kills: Vec<u32>,
}

fn execute_tick_with_cache(
    ws: &mut WorldState,
    kin: &mut WorldKinematics,
    map: &TerrainMap,
    store: &mut dyn ProfileStore,
    conn_slot: &mut HashMap<u32, usize>,
    inputs: &[u8],
) -> TickOutput {
    let sim_rng = SplitMix64(ws.sim_rng);
    let mut r = TickRunner {
        ws,
        kin,
        map,
        store,
        conn_slot,
        rng: sim_rng,
        unicast_order: Vec::new(),
        unicast_map: HashMap::new(),
        broadcast: Vec::new(),
        joins: Vec::new(),
        leaves: Vec::new(),
        chats: Vec::new(),
        chatted_slots: HashSet::new(),
        kills: Vec::new(),
    };

    // 1. Decode and process all events in arrival order
    decode_inputs(inputs, |ev| r.handle_event(ev));

    // 2. Sweep pending connections (5s timeout, checked once/s)
    r.sweep_pending();

    // 3. Simulate movement, fishing timers, frenzies, stock regrowth, minimap
    r.simulate();

    // 4. Persist RNG back to WorldState
    r.ws.sim_rng = r.rng.0;

    // 5. Build TickOutput for current tick
    let tick = r.ws.tick;
    let online = r.ws.online;

    let max_slots = r.kin.alive.len() as u32;
    let mut snapshot = Vec::with_capacity(8 + online as usize * SNAPSHOT_RECORD_BYTES);
    snapshot.u32(max_slots).u32(online);
    for slot in 0..r.kin.alive.len() {
        if r.kin.alive[slot] != 0 {
            push_snapshot_record(
                &mut snapshot,
                slot as u32,
                r.kin.player_ids[slot],
                r.kin.conn_ids[slot],
                r.kin.xs[slot],
                r.kin.ys[slot],
                r.kin.move_seqs[slot],
                r.kin.states[slot],
                r.kin.layers[slot],
                r.kin.bob_xs[slot],
                r.kin.bob_ys[slot],
            );
        }
    }

    let mut joins_buf = Vec::new();
    for (slot, pid, cid, name) in &r.joins {
        push_join(&mut joins_buf, *slot, *pid, *cid, name);
    }

    let mut unicast_buf = Vec::new();
    for slot in &r.unicast_order {
        if let Some(bytes) = r.unicast_map.get(slot) {
            if !bytes.is_empty() {
                push_unicast(&mut unicast_buf, *slot, bytes);
            }
        }
    }

    let mut chats_buf = Vec::new();
    for (slot, text) in &r.chats {
        push_chat(&mut chats_buf, *slot, text);
    }

    let output = TickOutput {
        tick,
        online,
        snapshot,
        joins: joins_buf,
        leaves: r.leaves,
        unicast: unicast_buf,
        broadcast: r.broadcast,
        chats: chats_buf,
        kills: r.kills,
    };

    // 6. Increment tick at the END of step_tick
    r.ws.tick += 1;

    output
}

impl TickRunner<'_> {
    // ------------------------------------------------------------ unicast helpers

    fn unicast_buf(&mut self, slot: usize) -> &mut Vec<u8> {
        let s = slot as u32;
        if !self.unicast_map.contains_key(&s) {
            self.unicast_order.push(s);
        }
        self.unicast_map.entry(s).or_default()
    }

    fn reject(&mut self, slot: usize, op: u8, reason: u8) {
        let ev = self.unicast_buf(slot);
        let a = begin(ev, S_REJECT);
        ev.u8(op).u8(reason);
        end(ev, a);
    }

    fn fish_event(&mut self, slot: usize, f: impl FnOnce(&mut Vec<u8>)) {
        let ev = self.unicast_buf(slot);
        let a = begin(ev, S_FISH);
        f(ev);
        end(ev, a);
    }

    fn send_wallet(
        &mut self,
        slot: usize,
        p: &PlayerProfile,
        kind: u8,
        extra: impl FnOnce(&mut Vec<u8>),
    ) {
        let g = game();
        let vessel = state_vessel(self.kin.states[slot]);
        let ev = self.unicast_buf(slot);
        let a = begin(ev, S_WALLET);
        ev.u64(p.cents)
            .u8(p.cooler.len() as u8)
            .u8(g.boats[p.boat_level as usize].cooler)
            .u8(p.boat_level)
            .u8(vessel);
        for i in 0..3 {
            ev.u16(p.boxes_bought[i] as u16);
        }
        for i in 0..3 {
            ev.u8(p.since_epic[i].min(255) as u8);
        }
        for i in 0..3 {
            ev.u8(p.since_leg[i].min(255) as u8);
        }
        for i in 0..NUM_STATS {
            ev.f64(p.stats[i]);
        }
        ev.u32(p.dex_mask);
        match &p.pending_box {
            Some(pb) => {
                ev.u8(1).u8(pb.tier);
                for c in &pb.cards {
                    ev.u8(c.stat).u8(c.rarity).f64(c.boost);
                }
            }
            None => {
                ev.u8(0);
            }
        }
        ev.u8(kind);
        extra(ev);
        end(ev, a);
    }

    fn feed(
        &mut self,
        typ: u8,
        player_id: u32,
        name: &str,
        species: u16,
        wh: u32,
        band: u8,
        extra: u8,
    ) {
        let b = &mut self.broadcast;
        let a = begin(b, S_FEED);
        b.u8(typ)
            .u32(player_id)
            .str(name)
            .u16(species)
            .u32(wh)
            .u8(band)
            .u8(extra);
        end(b, a);
    }

    fn set_activity(&mut self, slot: usize, act: u8) {
        let v = state_vessel(self.kin.states[slot]);
        self.kin.states[slot] = pack_state(v, act);
    }

    fn update_vessel(&mut self, slot: usize) {
        let vessel = terrain::vessel_of_layer(self.kin.layers[slot]);
        let act = state_act(self.kin.states[slot]);
        self.kin.states[slot] = pack_state(vessel, act);
    }

    fn fishing_level(&self, slot: usize) -> u8 {
        if self.kin.layers[slot] != terrain::LAYER_FOOT {
            self.kin.layers[slot] - terrain::LAYER_SKIFF
        } else {
            0
        }
    }

    fn clear_cast(&mut self, slot: usize, p: &mut PlayerProfile) {
        p.cast = None;
        self.kin.next_events[slot] = NONE;
        self.kin.bob_xs[slot] = 0;
        self.kin.bob_ys[slot] = 0;
        self.set_activity(slot, ACT_IDLE);
    }

    fn escape(&mut self, slot: usize, p: &mut PlayerProfile, reason: u8) {
        let (sp, band) = match &p.cast {
            Some(c) if c.phase >= ACT_BITING => (c.species, c.band),
            Some(_) => (0xFFFF, 0xFF),
            None => return,
        };
        self.clear_cast(slot, p);
        self.fish_event(slot, |e| {
            e.u8(F_ESCAPED).u8(reason).u16(sp).u8(band);
        });
    }

    fn at_town(&self, slot: usize) -> bool {
        state_vessel(self.kin.states[slot]) == terrain::VESSEL_FOOT
            && terrain::near_building(
                self.kin.xs[slot] as f64,
                self.kin.ys[slot] as f64,
                game().world.interact_radius,
            )
            .is_some()
    }

    fn sell_all(p: &mut PlayerProfile) -> Option<(u16, u64)> {
        if p.cooler.is_empty() {
            return None;
        }
        let total: u64 = p.cooler.iter().map(|f| f.value_cents).sum();
        let n = p.cooler.len() as u16;
        p.cooler.clear();
        p.cents += total;
        Some((n, total))
    }

    fn in_frenzy(&self, zone: u8, x: f32, y: f32) -> bool {
        let g = game();
        if zone == 0 {
            let r = g.world.big_frenzy_radius as f32;
            let (fx, fy) = (self.ws.hotspot_x as f32, self.ws.hotspot_y as f32);
            return (x - fx).powi(2) + (y - fy).powi(2) <= r * r;
        }
        if zone == 1 && self.ws.zf0_active {
            let r = g.world.zone_frenzy_radius as f32;
            return (x - self.ws.zf0_x).powi(2) + (y - self.ws.zf0_y).powi(2) <= r * r;
        }
        if zone == 2 && self.ws.zf1_active {
            let r = g.world.zone_frenzy_radius as f32;
            return (x - self.ws.zf1_x).powi(2) + (y - self.ws.zf1_y).powi(2) <= r * r;
        }
        false
    }

    // ------------------------------------------------------------ player lifecycle

    fn add_player(&mut self, conn_id: u32, raw_name: &str) {
        let slot = match self.kin.free_slots.pop() {
            Some(s) => s as usize,
            None => {
                self.kin.alive.push(0);
                self.kin.player_ids.push(0);
                self.kin.conn_ids.push(0);
                self.kin.xs.push(0.0);
                self.kin.ys.push(0.0);
                self.kin.dxs.push(0.0);
                self.kin.dys.push(0.0);
                self.kin.move_seqs.push(0);
                self.kin.states.push(0);
                self.kin.layers.push(0);
                self.kin.boat_lvs.push(0);
                self.kin.bob_xs.push(0);
                self.kin.bob_ys.push(0);
                self.kin.next_events.push(NONE);
                self.kin.alive.len() - 1
            }
        };
        let id = self.ws.next_player_id;
        self.ws.next_player_id += 1;
        let name = clean_name(raw_name, id);

        // Spawn on the beach on a cell allowing layer 0
        let (mut x, mut y) = (0.0, 0.0);
        for _ in 0..64 {
            y = 200.0 + self.rng.f64() * 9600.0;
            x = terrain::coast_x(y) - 10.0 - self.rng.f64() * 60.0;
            if self.map.allowed_at(x as f32, y as f32, terrain::LAYER_FOOT) {
                break;
            }
            if self
                .map
                .allowed_at(x as f32 - 25.0, y as f32, terrain::LAYER_FOOT)
            {
                x -= 25.0;
                break;
            }
        }

        self.kin.alive[slot] = 1;
        self.kin.player_ids[slot] = id;
        self.kin.conn_ids[slot] = conn_id;
        self.kin.xs[slot] = x as f32;
        self.kin.ys[slot] = y as f32;
        self.kin.dxs[slot] = 0.0;
        self.kin.dys[slot] = 0.0;
        self.kin.move_seqs[slot] = 0;
        self.kin.states[slot] = pack_state(terrain::VESSEL_FOOT, ACT_IDLE);
        self.kin.layers[slot] = terrain::LAYER_FOOT;
        self.kin.boat_lvs[slot] = 0;
        self.kin.bob_xs[slot] = 0;
        self.kin.bob_ys[slot] = 0;
        self.kin.next_events[slot] = NONE;

        let profile = PlayerProfile {
            player_id: id,
            conn_id,
            slot: slot as u32,
            name: name.clone(),
            cents: 0,
            use_total: 0,
            last_use_tick: NONE,
            boat_level: 0,
            stats: vec![0.0; NUM_STATS],
            eff: vec![0.0; NUM_STATS],
            boxes_bought: vec![0; 3],
            since_epic: vec![0; 3],
            since_leg: vec![0; 3],
            pending_box: None,
            cooler: Vec::new(),
            dex_mask: 0,
            best_wh: vec![0; game().species.len()],
            chat_ready: 0,
            cast: None,
        };

        self.conn_slot.insert(conn_id, slot);
        self.ws.online += 1;

        self.joins.push((slot as u32, id, conn_id, name.clone()));

        let tick = self.ws.tick;
        let hx = self.ws.hotspot_x as f32;
        let hy = self.ws.hotspot_y as f32;
        let hrad = core_cfg().hotspot.radius as f32;

        {
            let ev = self.unicast_buf(slot);
            let a = begin(ev, S_WELCOME);
            ev.u32(id).u32(tick).f32(x as f32).f32(y as f32).str(&name);
            end(ev, a);

            let a = begin(ev, S_HOTSPOT);
            ev.u32(tick).f32(hx).f32(hy).f32(hrad);
            end(ev, a);
        }

        self.send_wallet(slot, &profile, W_UPDATE, |_| {});

        if !self.ws.last_world.is_empty() {
            let lw = self.ws.last_world.clone();
            self.unicast_buf(slot).extend_from_slice(&lw);
        }

        self.store.insert(profile);
    }

    fn remove_player(&mut self, slot: usize) {
        let pid = self.kin.player_ids[slot];
        let cid = self.kin.conn_ids[slot];
        self.conn_slot.remove(&cid);
        if pid != 0 {
            self.store.delete_by_player_id(pid);
        }
        self.kin.alive[slot] = 0;
        self.kin.player_ids[slot] = 0;
        self.kin.conn_ids[slot] = 0;
        self.kin.dxs[slot] = 0.0;
        self.kin.dys[slot] = 0.0;
        self.kin.bob_xs[slot] = 0;
        self.kin.bob_ys[slot] = 0;
        self.kin.next_events[slot] = NONE;
        self.kin.free_slots.push(slot as u32);
        self.ws.online = self.ws.online.saturating_sub(1);

        let s = slot as u32;
        self.unicast_map.remove(&s);
        self.joins.retain(|j| j.0 != s);
        self.chats.retain(|c| c.0 != s);
        self.chatted_slots.remove(&s);
        if !self.leaves.contains(&s) {
            self.leaves.push(s);
        }
    }

    // ------------------------------------------------------------ event dispatch

    fn remove_pending(&mut self, conn_id: u32) -> bool {
        if let Some(pos) = self
            .ws
            .pending_conns
            .iter()
            .position(|pc| pc.conn_id == conn_id)
        {
            self.ws.pending_conns.swap_remove(pos);
            true
        } else {
            false
        }
    }

    fn handle_event(&mut self, ev: InputEvent<'_>) {
        match ev {
            InputEvent::Open { conn_id } => {
                if !self
                    .ws
                    .pending_conns
                    .iter()
                    .any(|pc| pc.conn_id == conn_id)
                    && !self.conn_slot.contains_key(&conn_id)
                {
                    self.ws.pending_conns.push(PendingConn {
                        conn_id,
                        opened_tick: self.ws.tick,
                    });
                }
            }
            InputEvent::Close { conn_id } => {
                self.remove_pending(conn_id);
                if let Some(&slot) = self.conn_slot.get(&conn_id) {
                    self.remove_player(slot);
                }
            }
            InputEvent::Hello { conn_id, name } => {
                if let Some(&slot) = self.conn_slot.get(&conn_id) {
                    self.reject(slot, C_HELLO, R_BAD_STATE);
                } else if self.remove_pending(conn_id) {
                    self.add_player(conn_id, name);
                }
            }
            other => {
                let conn_id = match &other {
                    InputEvent::Move { conn_id, .. }
                    | InputEvent::Use { conn_id, .. }
                    | InputEvent::Layer { conn_id, .. }
                    | InputEvent::Cast { conn_id, .. }
                    | InputEvent::Hook { conn_id }
                    | InputEvent::FightEnd { conn_id, .. }
                    | InputEvent::Sell { conn_id }
                    | InputEvent::BuyBoat { conn_id, .. }
                    | InputEvent::OpenBox { conn_id, .. }
                    | InputEvent::Pick { conn_id, .. }
                    | InputEvent::Chat { conn_id, .. } => *conn_id,
                    _ => unreachable!(),
                };
                if let Some(&slot) = self.conn_slot.get(&conn_id) {
                    match other {
                        InputEvent::Move { seq, dx, dy, .. } => self.on_move(slot, seq, dx, dy),
                        InputEvent::Use { seq, .. } => self.on_use(slot, seq),
                        InputEvent::Layer { layer, .. } => self.on_layer(slot, layer),
                        InputEvent::Cast { x, y, .. } => self.on_cast(slot, x, y),
                        InputEvent::Hook { .. } => self.on_hook(slot),
                        InputEvent::FightEnd { toggles, .. } => self.on_fight_end(slot, &toggles),
                        InputEvent::Sell { .. } => self.on_sell(slot),
                        InputEvent::BuyBoat { level, .. } => self.on_buy_boat(slot, level),
                        InputEvent::OpenBox { tier, .. } => self.on_open_box(slot, tier),
                        InputEvent::Pick { index, .. } => self.on_pick(slot, index),
                        InputEvent::Chat { text, .. } => self.on_chat(slot, text),
                        _ => {}
                    }
                } else if self.remove_pending(conn_id) {
                    // Anything before HELLO is a protocol error
                    self.kills.push(conn_id);
                }
            }
        }
    }

    fn sweep_pending(&mut self) {
        if self.ws.tick % TICK_HZ != 0 {
            return;
        }
        let tick = self.ws.tick;
        let kills = &mut self.kills;
        self.ws.pending_conns.retain(|pc| {
            let keep = tick.wrapping_sub(pc.opened_tick) < 5 * TICK_HZ;
            if !keep {
                kills.push(pc.conn_id);
            }
            keep
        });
    }

    // ------------------------------------------------------------ action handlers

    fn on_move(&mut self, slot: usize, seq: u32, dx: f32, dy: f32) {
        let dir = unit_dir(dx, dy);
        self.kin.move_seqs[slot] = seq;
        self.kin.dxs[slot] = dir.0;
        self.kin.dys[slot] = dir.1;
        // Fast path: only load PlayerProfile if actually moving while casting
        if dir != (0.0, 0.0) && state_act(self.kin.states[slot]) != ACT_IDLE {
            let pid = self.kin.player_ids[slot];
            if let Some(mut p) = self.store.get_by_player_id(pid) {
                if p.cast.is_some() {
                    self.escape(slot, &mut p, ESC_MOVED);
                    self.store.update(p);
                }
            }
        }
    }

    fn on_use(&mut self, slot: usize, seq: u32) {
        let c = core_cfg();
        let tick = self.ws.tick;
        let pid = self.kin.player_ids[slot];
        let mut p = self.store.get_by_player_id(pid).unwrap();
        if p.last_use_tick != NONE && tick.wrapping_sub(p.last_use_tick) < c.use_.cooldown_ticks {
            return self.reject(slot, C_USE, R_TOO_SOON);
        }
        p.last_use_tick = tick;
        let i = c.roll(self.rng.f64());
        let reward = c.use_.outcomes[i].reward;
        p.cents += reward;
        p.use_total += reward;
        let total = p.use_total;
        {
            let ev = self.unicast_buf(slot);
            let a = begin(ev, S_RESULT);
            ev.u32(seq).u16(i as u16).u64(total);
            end(ev, a);
        }
        self.send_wallet(slot, &p, W_UPDATE, |_| {});
        self.store.update(p);
    }

    fn on_layer(&mut self, slot: usize, layer: u8) {
        // Core terrain check FIRST -> REJECT 16
        if !self.map.allowed_at(self.kin.xs[slot], self.kin.ys[slot], layer) {
            return self.reject(slot, C_LAYER, R_LAYER);
        }
        // Locked-layer check SECOND -> REJECT 17
        if !self.map.is_free(layer) && layer > terrain::boat_layer(self.kin.boat_lvs[slot]) {
            return self.reject(slot, C_LAYER, R_LAYER_LOCKED);
        }
        let old = self.kin.layers[slot];
        if layer == old {
            return;
        }
        self.kin.layers[slot] = layer;
        let pid = self.kin.player_ids[slot];
        let mut p = self.store.get_by_player_id(pid).unwrap();
        let mut dirty = false;
        if p.cast.is_some() {
            self.escape(slot, &mut p, ESC_MOVED);
            dirty = true;
        }
        self.update_vessel(slot);
        if old != terrain::LAYER_FOOT && layer == terrain::LAYER_FOOT {
            if let Some((n, total)) = Self::sell_all(&mut p) {
                self.send_wallet(slot, &p, W_SOLD, |e| {
                    e.u16(n).u64(total);
                });
                self.store.update(p);
                return;
            }
        }
        self.send_wallet(slot, &p, W_UPDATE, |_| {});
        if dirty {
            self.store.update(p);
        }
    }

    fn on_cast(&mut self, slot: usize, x: f32, y: f32) {
        let g = game();
        let tick = self.ws.tick;
        let (px, py) = (self.kin.xs[slot], self.kin.ys[slot]);
        let moving = self.kin.dxs[slot] != 0.0 || self.kin.dys[slot] != 0.0;
        let level = self.fishing_level(slot);
        let pid = self.kin.player_ids[slot];
        let mut p = self.store.get_by_player_id(pid).unwrap();
        let err = if p.cast.is_some() || moving {
            Some(R_BAD_STATE)
        } else if p.cooler.len() >= g.boats[p.boat_level as usize].cooler as usize {
            Some(R_COOLER_FULL)
        } else if ((x - px).powi(2) + (y - py).powi(2)).sqrt() > g.world.cast_range as f32 {
            Some(R_OUT_OF_RANGE)
        } else if !terrain::in_bounds(x as f64, y as f64)
            || !terrain::is_open_water(x as f64, y as f64)
        {
            Some(R_NOT_WATER)
        } else if terrain::zone_at(x as f64, y as f64) > level {
            Some(R_ZONE_LOCKED)
        } else {
            None
        };
        if let Some(r) = err {
            return self.reject(slot, C_CAST, r);
        }

        let zone = terrain::zone_at(x as f64, y as f64);
        let frenzy = self.in_frenzy(zone, x, y);
        let luck = p.eff[STAT_LUCK];
        let bite_eff = p.eff[STAT_BITE];

        // Species: Efraimidis-Spirakis weighted pick
        let mut best = (f64::INFINITY, 0u16);
        for s in g.species_in_zone(zone) {
            let w = rules::species_weight(s, luck, frenzy);
            let k = -(1.0 - self.rng.f64()).ln() / w;
            if k < best.0 {
                best = (k, s.id);
            }
        }
        let sp = &g.species[best.1 as usize];
        let (u, a, b) = (self.rng.f64(), self.rng.f64(), self.rng.f64());
        let (wh, band) = rules::roll_weight(sp, luck, u, a, b);
        let difficulty = rules::fight_difficulty(sp, wh as f64 / 100.0);
        let cell = stock_cell(x, y);
        let structure = rules::on_structure(x as f64, y as f64);
        let delay = rules::bite_delay_s(
            self.rng.f64(),
            bite_eff,
            self.ws.stock[cell] as f64,
            frenzy,
            structure,
        );
        let bite_tick = tick + (delay * TICK_HZ as f64).ceil() as u32;
        let n_nib = self.rng.below(3) as u8;
        let mut nib = [NONE; 2];
        for i in 0..n_nib as usize {
            let t = delay * (0.3 + 0.55 * self.rng.f64());
            nib[i] = tick + (t * TICK_HZ as f64).ceil().max(1.0) as u32;
        }
        if nib[1] < nib[0] {
            nib.swap(0, 1);
        }
        let window_ms = rules::hook_window_ms(sp);
        let cast = CastState {
            bx: x,
            by: y,
            zone,
            species: sp.id,
            wh,
            band,
            difficulty,
            frenzy,
            stock_cell: cell as u32,
            window_ms,
            phase: ACT_WAITING,
            nib0: nib[0],
            nib1: nib[1],
            nib_count: n_nib,
            nib_sent: 0,
            bite_tick,
            hook_until: 0,
            deadline: 0,
            seed: 0,
            params: None,
            fight_start: 0,
        };
        self.kin.next_events[slot] = if n_nib > 0 {
            nib[0].min(bite_tick)
        } else {
            bite_tick
        };
        p.cast = Some(cast);
        self.store.update(p);

        self.kin.bob_xs[slot] = (x - px).round().clamp(-127.0, 127.0) as i8;
        self.kin.bob_ys[slot] = (y - py).round().clamp(-127.0, 127.0) as i8;
        self.set_activity(slot, ACT_WAITING);
        self.fish_event(slot, |e| {
            e.u8(F_CAST_OK).f32(x).f32(y).u8(zone).u8(frenzy as u8);
        });
    }

    fn on_hook(&mut self, slot: usize) {
        let tick = self.ws.tick;
        let pid = self.kin.player_ids[slot];
        let mut p = self.store.get_by_player_id(pid).unwrap();
        let Some(c) = p.cast.clone() else {
            return self.reject(slot, C_HOOK, R_BAD_STATE);
        };
        match c.phase {
            ACT_WAITING => {
                self.clear_cast(slot, &mut p);
                self.store.update(p);
                self.fish_event(slot, |e| {
                    e.u8(F_SPOOKED);
                });
            }
            ACT_BITING if tick <= c.hook_until => {
                let g = game();
                let sp = &g.species[c.species as usize];
                let params = rules::fight_params(
                    sp,
                    c.difficulty,
                    p.eff[STAT_ROD],
                    p.eff[STAT_REEL],
                    p.eff[STAT_LINE],
                );
                let seed = (self.rng.next_u64() >> 32) as u32;
                let cast = p.cast.as_mut().unwrap();
                cast.phase = ACT_FIGHTING;
                cast.seed = seed;
                cast.params = Some(params.into());
                cast.fight_start = tick;
                self.store.update(p);

                self.kin.next_events[slot] = tick + rules::FIGHT_TIMEOUT_S * TICK_HZ;
                self.set_activity(slot, ACT_FIGHTING);
                self.fish_event(slot, |e| {
                    e.u8(F_FIGHT)
                        .u32(seed)
                        .u8(params.style)
                        .f64(params.h)
                        .f64(params.fill)
                        .f64(params.drain)
                        .f64(params.sc)
                        .f64(params.rs)
                        .u16(params.max_ticks);
                });
            }
            ACT_BITING => {
                self.clear_cast(slot, &mut p);
                self.store.update(p);
                self.fish_event(slot, |e| {
                    e.u8(F_MISSED);
                });
            }
            _ => self.reject(slot, C_HOOK, R_BAD_STATE),
        }
    }

    fn on_fight_end(&mut self, slot: usize, toggles: &[u16]) {
        let tick = self.ws.tick;
        let pid = self.kin.player_ids[slot];
        let mut p = self.store.get_by_player_id(pid).unwrap();
        let Some(c) = p.cast.clone() else {
            return self.reject(slot, C_FIGHT_END, R_BAD_STATE);
        };
        if c.phase != ACT_FIGHTING {
            return self.reject(slot, C_FIGHT_END, R_BAD_STATE);
        }
        let params: FightParams = c.params.as_ref().unwrap().into();
        if toggles.windows(2).any(|w| w[1] <= w[0])
            || toggles.last().is_some_and(|&t| t >= params.max_ticks)
        {
            return self.reject(slot, C_FIGHT_END, R_BAD_INPUT);
        }
        let (outcome, ticks) = replay(c.seed, params, toggles);
        let elapsed = (tick - c.fight_start) as f64 / TICK_HZ as f64;
        if let Err(reason) = rules::fight_time_ok(ticks, elapsed) {
            self.escape(slot, &mut p, reason);
            self.store.update(p);
            return;
        }
        if outcome == Outcome::Escaped {
            self.escape(slot, &mut p, ESC_LOST);
            self.store.update(p);
            return;
        }
        self.clear_cast(slot, &mut p);
        let flagged = rules::looks_inhuman(toggles.len(), ticks);
        self.record_catch(slot, &mut p, &c, flagged);
        self.store.update(p);
    }

    fn record_catch(&mut self, slot: usize, p: &mut PlayerProfile, c: &CastState, flagged: bool) {
        let g = game();
        let sp = &g.species[c.species as usize];
        let value = rules::fish_value_cents(sp, c.wh, p.eff[STAT_MARKET]);
        let bounty = rules::bounty_cents(sp, c.wh);
        let bit = 1u32 << sp.id;
        let first = p.dex_mask & bit == 0;
        p.dex_mask |= bit;
        let pb = c.wh > p.best_wh[sp.id as usize];
        if pb {
            p.best_wh[sp.id as usize] = c.wh;
        }
        if sp.price.is_some() {
            p.cooler.push(CoolerFish {
                species: sp.id,
                wh: c.wh,
                value_cents: value,
            });
        } else {
            p.cents += bounty;
        }
        let mut dex_reward = 0u64;
        if first && g.species_in_zone(sp.zone).all(|s| p.dex_mask & (1 << s.id) != 0) {
            dex_reward = g.zones[sp.zone as usize].dex_reward * 100;
            p.cents += dex_reward;
        }
        let st = &mut self.ws.stock[c.stock_cell as usize];
        *st = (*st - rules::STOCK_PER_CATCH as f32).max(rules::STOCK_MIN as f32);

        let mut flags = 0u8;
        if first {
            flags |= CF_FIRST;
        }
        if c.frenzy {
            flags |= CF_FRENZY;
        }
        if sp.price.is_none() {
            flags |= CF_RELEASE;
        }
        if flagged {
            flags |= CF_FLAGGED;
        }
        if pb {
            flags |= CF_PERSONAL_BEST;
        }
        let (species, wh, band) = (sp.id, c.wh, c.band);
        self.fish_event(slot, |e| {
            e.u8(F_CAUGHT)
                .u16(species)
                .u32(wh)
                .u8(band)
                .u64(value)
                .u64(bounty)
                .u64(dex_reward)
                .u8(flags);
        });
        self.send_wallet(slot, p, W_UPDATE, |_| {});

        if !flagged {
            if band != rules::BAND_NORMAL || sp.rarity >= 2 {
                self.feed(FEED_CATCH, p.player_id, &p.name, species, wh, band, 0);
            }
            if wh > self.ws.server_best[species as usize] {
                let had = self.ws.server_best[species as usize] > 0;
                self.ws.server_best[species as usize] = wh;
                if had && band != rules::BAND_NORMAL {
                    self.feed(FEED_SERVER_BEST, p.player_id, &p.name, species, wh, band, 0);
                }
            }
            if dex_reward > 0 {
                self.feed(FEED_DEX, p.player_id, &p.name, 0, 0, 0, sp.zone);
            }
        }
    }

    fn on_sell(&mut self, slot: usize) {
        if !self.at_town(slot) {
            return self.reject(slot, C_SELL, R_NOT_AT_TOWN);
        }
        let pid = self.kin.player_ids[slot];
        let mut p = self.store.get_by_player_id(pid).unwrap();
        match Self::sell_all(&mut p) {
            None => self.reject(slot, C_SELL, R_EMPTY),
            Some((n, total)) => {
                self.send_wallet(slot, &p, W_SOLD, |e| {
                    e.u16(n).u64(total);
                });
                self.store.update(p);
            }
        }
    }

    fn on_buy_boat(&mut self, slot: usize, level: u8) {
        let g = game();
        let at_town = self.at_town(slot);
        let pid = self.kin.player_ids[slot];
        let mut p = self.store.get_by_player_id(pid).unwrap();
        let err = if level as usize >= g.boats.len() || level == 0 {
            Some(R_BAD_INPUT)
        } else if !at_town {
            Some(R_NOT_AT_TOWN)
        } else if level <= p.boat_level {
            Some(R_ALREADY_OWNED)
        } else if level != p.boat_level + 1 {
            Some(R_NEED_BOAT)
        } else if p.cents < g.boats[level as usize].price * 100 {
            Some(R_NO_MONEY)
        } else {
            None
        };
        if let Some(r) = err {
            return self.reject(slot, C_BUY_BOAT, r);
        }
        p.cents -= g.boats[level as usize].price * 100;
        p.boat_level = level;
        self.kin.boat_lvs[slot] = level;
        self.update_vessel(slot);
        self.send_wallet(slot, &p, W_BOAT, |e| {
            e.u8(level);
        });
        self.feed(FEED_BOAT, p.player_id, &p.name, 0, 0, 0, level);
        self.store.update(p);
    }

    fn on_open_box(&mut self, slot: usize, tier: u8) {
        let g = game();
        if tier as usize >= g.boxes.len() {
            return self.reject(slot, C_OPEN_BOX, R_BAD_INPUT);
        }
        let b = &g.boxes[tier as usize];
        let at_town = self.at_town(slot);
        let pid = self.kin.player_ids[slot];
        let mut p = self.store.get_by_player_id(pid).unwrap();
        let t = tier as usize;
        let price = rules::box_price_cents(b, p.boxes_bought[t]);
        let err = if !at_town {
            Some(R_NOT_AT_TOWN)
        } else if p.pending_box.is_some() {
            Some(R_PENDING_BOX)
        } else if p.boat_level < b.boat_level {
            Some(R_NEED_BOAT)
        } else if b.max_bought.is_some_and(|m| p.boxes_bought[t] >= m) {
            Some(R_SOLD_OUT)
        } else if p.cents < price {
            Some(R_NO_MONEY)
        } else {
            None
        };
        if let Some(r) = err {
            return self.reject(slot, C_OPEN_BOX, r);
        }
        let odds = rules::box_odds(b, p.since_epic[t], p.since_leg[t]);
        let first_box = p.boxes_bought[t] == 0;
        let (se, sl) = (p.since_epic[t], p.since_leg[t]);
        let mut tiers = [0u8; 3];
        for k in 0..3 {
            tiers[k] = rules::tier_from_u(&odds, self.rng.f64());
        }
        let best = *tiers.iter().max().unwrap();
        if best < 2 && se + 1 >= b.epic_pity {
            tiers[0] = 2;
        }
        if let Some(lp) = b.legendary_pity {
            if best < 3 && sl + 1 >= lp {
                tiers[0] = 3;
            }
        }
        if first_box && best < 1 && tiers[0] == 0 {
            tiers[0] = 1;
        }
        let k = self.rng.below(3) as usize;
        tiers.swap(0, k);
        let best = *tiers.iter().max().unwrap();

        let mut stats: [u8; NUM_STATS] = [0, 1, 2, 3, 4, 5];
        for i in 0..3 {
            let j = i + self.rng.below((NUM_STATS - i) as u32) as usize;
            stats.swap(i, j);
        }
        let mut cards = Vec::with_capacity(3);
        for i in 0..3 {
            cards.push(BoxCard {
                stat: stats[i],
                rarity: tiers[i],
                boost: rules::boost_amount(tiers[i], self.rng.f64()),
            });
        }
        p.cents -= price;
        p.boxes_bought[t] += 1;
        p.since_epic[t] = if best >= 2 { 0 } else { p.since_epic[t] + 1 };
        p.since_leg[t] = if best >= 3 { 0 } else { p.since_leg[t] + 1 };
        p.pending_box = Some(PendingBox { tier, cards });

        self.send_wallet(slot, &p, W_BOX, |e| {
            e.u8(tier).u64(price);
        });
        if best == 3 {
            self.feed(FEED_LEGENDARY_BOX, p.player_id, &p.name, 0, 0, 0, tier);
        }
        self.store.update(p);
    }

    fn on_pick(&mut self, slot: usize, index: u8) {
        let pid = self.kin.player_ids[slot];
        let mut p = self.store.get_by_player_id(pid).unwrap();
        let Some(pb) = p.pending_box.take() else {
            return self.reject(slot, C_PICK, R_BAD_STATE);
        };
        if index > 2 || (index as usize) >= pb.cards.len() {
            p.pending_box = Some(pb);
            return self.reject(slot, C_PICK, R_BAD_INPUT);
        }
        let card = &pb.cards[index as usize];
        let stat = card.stat;
        let boost = card.boost;
        p.stats[stat as usize] += boost;
        p.eff = rules::stat_effs(&p.stats);
        self.send_wallet(slot, &p, W_PICKED, |e| {
            e.u8(stat).f64(boost);
        });
        self.store.update(p);
    }

    fn on_chat(&mut self, slot: usize, text: &str) {
        let g = game();
        let t = text.trim();
        if t.is_empty() || t.len() > g.world.chat_max_bytes || t.chars().any(|c| c.is_control()) {
            return self.reject(slot, C_CHAT, R_BAD_INPUT);
        }
        let pid = self.kin.player_ids[slot];
        let mut p = self.store.get_by_player_id(pid).unwrap();
        if t == "/cash" && self.ws.dev_cheats {
            p.cents += 1_000_000;
            self.send_wallet(slot, &p, W_UPDATE, |_| {});
            self.store.update(p);
            return;
        }
        let s = slot as u32;
        if self.ws.tick < p.chat_ready || self.chatted_slots.contains(&s) {
            return self.reject(slot, C_CHAT, R_RATE);
        }
        p.chat_ready = self.ws.tick + g.world.chat_cooldown_ticks;
        self.store.update(p);
        self.chatted_slots.insert(s);
        self.chats.push((s, t.to_string()));
    }

    // ------------------------------------------------------------ simulation

    fn simulate(&mut self) {
        let g = game();
        let tick = self.ws.tick;
        let n = self.kin.alive.len();

        // 1. Hot movement loop (touches ONLY WorldKinematics arrays)
        for slot in 0..n {
            if self.kin.alive[slot] == 0 {
                continue;
            }
            let dx = self.kin.dxs[slot];
            let dy = self.kin.dys[slot];
            if dx == 0.0 && dy == 0.0 {
                continue;
            }
            let (nx, ny) = step_terrain(
                self.map,
                self.kin.xs[slot],
                self.kin.ys[slot],
                dx,
                dy,
                self.kin.layers[slot],
            );
            self.kin.xs[slot] = nx;
            self.kin.ys[slot] = ny;
        }

        // 2. Fishing timers (only loads PlayerProfile for slots whose timer fires)
        for slot in 0..n {
            if self.kin.next_events[slot] > tick || self.kin.alive[slot] == 0 {
                continue;
            }
            let pid = self.kin.player_ids[slot];
            let Some(mut p) = self.store.get_by_player_id(pid) else {
                self.kin.next_events[slot] = NONE;
                continue;
            };
            let Some(c) = p.cast.as_mut() else {
                self.kin.next_events[slot] = NONE;
                continue;
            };
            match c.phase {
                ACT_WAITING => {
                    let nib_t = if c.nib_sent == 0 { c.nib0 } else { c.nib1 };
                    if c.nib_sent < c.nib_count && nib_t <= tick && nib_t < c.bite_tick {
                        c.nib_sent += 1;
                        let next = if c.nib_sent < c.nib_count {
                            let next_nib = if c.nib_sent == 0 { c.nib0 } else { c.nib1 };
                            next_nib.min(c.bite_tick)
                        } else {
                            c.bite_tick
                        };
                        self.kin.next_events[slot] = next.max(tick + 1);
                        self.store.update(p);
                        self.fish_event(slot, |e| {
                            e.u8(F_NIBBLE);
                        });
                    } else if c.bite_tick <= tick {
                        c.phase = ACT_BITING;
                        let w = c.window_ms;
                        c.hook_until = tick + (w + rules::HOOK_GRACE_MS).div_ceil(50);
                        c.deadline = tick + (w + rules::BITE_TIMEOUT_EXTRA_MS).div_ceil(50);
                        let next_ev = c.deadline + 1;
                        self.kin.next_events[slot] = next_ev;
                        self.store.update(p);
                        self.set_activity(slot, ACT_BITING);
                        self.fish_event(slot, |e| {
                            e.u8(F_BITE).u16(w as u16);
                        });
                    } else {
                        c.nib_sent = c.nib_count;
                        self.kin.next_events[slot] = c.bite_tick;
                        self.store.update(p);
                    }
                }
                ACT_BITING => {
                    self.escape(slot, &mut p, ESC_SPAT);
                    self.store.update(p);
                }
                _ => {
                    self.escape(slot, &mut p, ESC_TIMEOUT);
                    self.store.update(p);
                }
            }
        }

        // 3. Core hotspot (Big Frenzy)
        let k = (tick / core_cfg().hotspot.every_ticks) as u64;
        if k != self.ws.hotspot_k {
            let mut big = HotspotPath::from_parts(
                self.ws.hotspot_rng,
                self.ws.hotspot_k,
                self.ws.hotspot_x,
                self.ws.hotspot_y,
            );
            big.seek(k, self.map);
            self.ws.hotspot_rng = big.rng.0;
            self.ws.hotspot_k = big.k;
            self.ws.hotspot_x = big.x;
            self.ws.hotspot_y = big.y;
            self.ws.world_dirty = true;
            {
                let b = &mut self.broadcast;
                let a = begin(b, S_HOTSPOT);
                b.u32(tick)
                    .f32(big.x as f32)
                    .f32(big.y as f32)
                    .f32(core_cfg().hotspot.radius as f32);
                end(b, a);
            }
            self.feed(FEED_FRENZY, 0, "", 0, 0, 0, 0);
        }

        // 4. Zone frenzies (zone 1 = nearshore, zone 2 = offshore)
        for z in 0..2u8 {
            let (active, end_tick, next_start) = if z == 0 {
                (self.ws.zf0_active, self.ws.zf0_end, self.ws.zf0_next)
            } else {
                (self.ws.zf1_active, self.ws.zf1_end, self.ws.zf1_next)
            };
            if active {
                if tick >= end_tick {
                    let next = tick + 3000 + self.rng.below(2400);
                    if z == 0 {
                        self.ws.zf0_active = false;
                        self.ws.zf0_next = next;
                    } else {
                        self.ws.zf1_active = false;
                        self.ws.zf1_next = next;
                    }
                    self.ws.world_dirty = true;
                }
            } else if tick >= next_start {
                let y = 300.0 + self.rng.f64() * 9400.0;
                let (x0, x1) = if z == 0 {
                    (terrain::coast_x(y) + 520.0, 4480.0)
                } else {
                    (4520.0, 9700.0)
                };
                let x = x0 + self.rng.f64() * (x1 - x0);
                let end_t = tick + g.world.zone_frenzy_ticks;
                if z == 0 {
                    self.ws.zf0_active = true;
                    self.ws.zf0_x = x as f32;
                    self.ws.zf0_y = y as f32;
                    self.ws.zf0_end = end_t;
                } else {
                    self.ws.zf1_active = true;
                    self.ws.zf1_x = x as f32;
                    self.ws.zf1_y = y as f32;
                    self.ws.zf1_end = end_t;
                }
                self.ws.world_dirty = true;
                self.feed(FEED_FRENZY, 0, "", 0, 0, 0, z + 1);
            }
        }

        // 5. Stock regrowth, once a second
        if tick % TICK_HZ == 0 {
            for s in self.ws.stock.iter_mut() {
                if *s < 1.0 {
                    *s = (*s + rules::STOCK_REGROW_PER_S as f32).min(1.0);
                }
            }
        }

        // 6. Minimap (S_WORLD)
        if self.ws.world_dirty || tick % g.world.density_every_ticks == 0 {
            self.ws.world_dirty = false;
            let mut dens = [0u8; DENSITY * DENSITY];
            let cs = WORLD / DENSITY as f32;
            for slot in 0..n {
                if self.kin.alive[slot] != 0 {
                    let cx = ((self.kin.xs[slot] / cs) as usize).min(DENSITY - 1);
                    let cy = ((self.kin.ys[slot] / cs) as usize).min(DENSITY - 1);
                    let d = &mut dens[cy * DENSITY + cx];
                    *d = d.saturating_add(1);
                }
            }
            let b = &mut self.broadcast;
            let a = begin(b, S_WORLD);
            b.u32(tick);
            let mut fr: Vec<(u8, f32, f32, f32, u32)> = Vec::with_capacity(3);
            let bk = self.ws.hotspot_k as u32;
            fr.push((
                0,
                self.ws.hotspot_x as f32,
                self.ws.hotspot_y as f32,
                g.world.big_frenzy_radius as f32,
                (bk + 1) * g.world.big_frenzy_every_ticks,
            ));
            if self.ws.zf0_active {
                fr.push((
                    1,
                    self.ws.zf0_x,
                    self.ws.zf0_y,
                    g.world.zone_frenzy_radius as f32,
                    self.ws.zf0_end,
                ));
            }
            if self.ws.zf1_active {
                fr.push((
                    2,
                    self.ws.zf1_x,
                    self.ws.zf1_y,
                    g.world.zone_frenzy_radius as f32,
                    self.ws.zf1_end,
                ));
            }
            b.u8(fr.len() as u8);
            for (z, x, y, r, e) in fr {
                b.u8(z).f32(x).f32(y).f32(r).u32(e);
            }
            b.extend_from_slice(&dens);
            end(b, a);
            self.ws.last_world.clear();
            self.ws.last_world.extend_from_slice(&b[a..]);
        }
    }
}

fn stock_cell(x: f32, y: f32) -> usize {
    let cx = ((x as f64 / STOCK_CELL) as usize).min(STOCK_GRID - 1);
    let cy = ((y as f64 / STOCK_CELL) as usize).min(STOCK_GRID - 1);
    cy * STOCK_GRID + cx
}

pub fn clean_name(name: &str, id: u32) -> String {
    let max = game().world.name_max_bytes;
    let n: String = name
        .trim()
        .chars()
        .filter(|c| c.is_alphanumeric() || matches!(c, ' ' | '_' | '-' | '.'))
        .collect();
    let n = n.trim();
    if n.is_empty() || n.len() > max {
        format!("angler{id}")
    } else {
        n.to_string()
    }
}

// ------------------------------------------------------------------ Comprehensive Unit Tests

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire_batch::encode_input;

    #[derive(Default)]
    struct MemProfileStore {
        by_id: HashMap<u32, PlayerProfile>,
    }

    impl ProfileStore for MemProfileStore {
        fn get_by_player_id(&self, player_id: u32) -> Option<PlayerProfile> {
            self.by_id.get(&player_id).cloned()
        }
        fn insert(&mut self, profile: PlayerProfile) {
            self.by_id.insert(profile.player_id, profile);
        }
        fn update(&mut self, profile: PlayerProfile) {
            self.by_id.insert(profile.player_id, profile);
        }
        fn delete_by_player_id(&mut self, player_id: u32) {
            self.by_id.remove(&player_id);
        }
    }

    struct Harness {
        ws: WorldState,
        kin: WorldKinematics,
        map: TerrainMap,
        store: MemProfileStore,
    }

    impl Harness {
        fn new(seed: u64, dev_cheats: bool) -> Self {
            let map = terrain::tidepool_map();
            let ws = build_initialized_world(seed, 0, &map, dev_cheats);
            let kin = default_world_kinematics();
            Harness {
                ws,
                kin,
                map,
                store: MemProfileStore::default(),
            }
        }

        fn step(&mut self, evs: &[InputEvent<'_>]) -> TickOutput {
            let mut buf = Vec::new();
            for ev in evs {
                encode_input(&mut buf, ev);
            }
            execute_tick(&mut self.ws, &mut self.kin, &self.map, &mut self.store, &buf)
        }

        fn join(&mut self, conn_id: u32, name: &str) -> (usize, u32, TickOutput) {
            let out = self.step(&[
                InputEvent::Open { conn_id },
                InputEvent::Hello { conn_id, name },
            ]);
            let slot = self
                .kin
                .conn_ids
                .iter()
                .enumerate()
                .find(|&(i, &c)| self.kin.alive[i] != 0 && c == conn_id)
                .map(|(i, _)| i)
                .expect("player should be alive");
            let pid = self.kin.player_ids[slot];
            (slot, pid, out)
        }
    }

    fn parse_unicast_frames(unicast: &[u8]) -> Vec<(u32, u8, Vec<u8>)> {
        let mut out = Vec::new();
        let mut r = Rd::new(unicast);
        while !r.done() {
            let slot = r.u32().unwrap();
            let len = r.u32().unwrap() as usize;
            let bytes = r.take(len).unwrap();
            let mut fr = Rd::new(bytes);
            while !fr.done() {
                let flen = fr.u16().unwrap() as usize;
                let op = fr.u8().unwrap();
                let payload = fr.take(flen - 1).unwrap().to_vec();
                out.push((slot, op, payload));
            }
        }
        out
    }

    fn parse_broadcast_frames(bcast: &[u8]) -> Vec<(u8, Vec<u8>)> {
        let mut out = Vec::new();
        let mut r = Rd::new(bcast);
        while !r.done() {
            let flen = r.u16().unwrap() as usize;
            let op = r.u8().unwrap();
            let payload = r.take(flen - 1).unwrap().to_vec();
            out.push((op, payload));
        }
        out
    }

    #[test]
    fn movement_clamping_and_terrain_sliding() {
        assert_eq!(core_game::step_pos(9998.0, 0.0, 1.0, 0.0), (10000.0, 0.0));
        assert_eq!(core_game::step_pos(2.0, 2.0, -1.0, -1.0), (0.0, 0.0));

        // Blocked cell (4, 4) = [100, 125) x [100, 125) allows only layer 1 (water)
        let mut m = TerrainMap::open();
        m.set(4, 4, 2);
        assert_eq!(step_terrain(&m, 97.0, 110.0, 1.0, 0.0, 0), (97.0, 110.0));
        // Diagonal slides along x if (4, 3) is open
        let (dx, dy) = unit_dir(1.0, 1.0);
        assert_eq!(
            step_terrain(&m, 98.0, 98.0, dx, dy, 0),
            (98.0 + dx * 5.0, 98.0)
        );
        // Block (4, 3) too -> slides along y
        m.set(4, 3, 2);
        assert_eq!(
            step_terrain(&m, 98.0, 98.0, dx, dy, 0),
            (98.0, 98.0 + dy * 5.0)
        );
    }

    #[test]
    fn flags_vessel_and_activity_encoding() {
        assert_eq!(terrain::vessel_of_layer(terrain::LAYER_FOOT), 0);
        assert_eq!(terrain::vessel_of_layer(terrain::LAYER_SKIFF), 3);
        assert_eq!(terrain::vessel_of_layer(terrain::LAYER_BAY), 1);
        assert_eq!(terrain::vessel_of_layer(terrain::LAYER_OFFSHORE), 2);

        let s = pack_state(terrain::VESSEL_SKIFF, ACT_FIGHTING);
        assert_eq!(state_vessel(s), 3);
        assert_eq!(state_act(s), ACT_FIGHTING);
    }

    #[test]
    fn layer_reject_16_before_17_and_vessel_bits() {
        let mut h = Harness::new(1, false);
        let (slot, _pid, _) = h.join(10, "tester");

        // On land (cell mask 0x1): requesting locked layer 2 must return REJECT 16 (NOT 17)
        // because map.allowed_at is checked FIRST!
        let (bx, by) = terrain::building_pos(0);
        h.kin.xs[slot] = bx as f32;
        h.kin.ys[slot] = by as f32;
        let out = h.step(&[InputEvent::Layer {
            conn_id: 10,
            seq: 1,
            layer: terrain::LAYER_BAY,
        }]);
        let frames = parse_unicast_frames(&out.unicast);
        assert!(frames.iter().any(|&(s, op, ref p)| s == slot as u32
            && op == S_REJECT
            && p == &[C_LAYER, R_LAYER]));

        // On dock (cell mask 0xF): requesting locked layer 2 must return REJECT 17
        let (x0, x1, y0, y1) = terrain::dock_rect(0);
        h.kin.xs[slot] = ((x0 + x1) * 0.5) as f32;
        h.kin.ys[slot] = ((y0 + y1) * 0.5) as f32;
        let out = h.step(&[InputEvent::Layer {
            conn_id: 10,
            seq: 2,
            layer: terrain::LAYER_BAY,
        }]);
        let frames = parse_unicast_frames(&out.unicast);
        assert!(frames.iter().any(|&(s, op, ref p)| s == slot as u32
            && op == S_REJECT
            && p == &[C_LAYER, R_LAYER_LOCKED]));

        // On dock: requesting free layer 1 (skiff) succeeds and sets vessel bits to 3 (VESSEL_SKIFF)
        let _out = h.step(&[InputEvent::Layer {
            conn_id: 10,
            seq: 3,
            layer: terrain::LAYER_SKIFF,
        }]);
        assert_eq!(h.kin.layers[slot], terrain::LAYER_SKIFF);
        assert_eq!(state_vessel(h.kin.states[slot]), terrain::VESSEL_SKIFF);
    }

    #[test]
    fn use_cooldown_odds_and_separate_ledger() {
        let mut h = Harness::new(42, true);
        let (slot, pid, _) = h.join(1, "crabber");

        // First USE succeeds
        let out = h.step(&[InputEvent::Use { conn_id: 1, seq: 7 }]);
        let frames = parse_unicast_frames(&out.unicast);
        let res = frames
            .iter()
            .find(|&&(s, op, _)| s == slot as u32 && op == S_RESULT)
            .expect("S_RESULT expected");
        let mut r = Rd::new(&res.2);
        assert_eq!(r.u32().unwrap(), 7);
        let outcome = r.u16().unwrap();
        let balance = r.u64().unwrap();
        let p = h.store.get_by_player_id(pid).unwrap();
        assert_eq!(balance, core_cfg().use_.outcomes[outcome as usize].reward);
        assert_eq!(p.use_total, balance);
        assert_eq!(p.cents, balance);

        // Immediate second USE within 20 ticks -> REJECT(0x03, 15)
        let out2 = h.step(&[InputEvent::Use { conn_id: 1, seq: 8 }]);
        let frames2 = parse_unicast_frames(&out2.unicast);
        assert!(frames2.iter().any(|&(s, op, ref p)| s == slot as u32
            && op == S_REJECT
            && p == &[C_USE, R_TOO_SOON]));

        // Advance to cooldown boundary (20 ticks after tick 1 -> tick 21)
        while h.ws.tick < 21 {
            h.step(&[]);
        }
        // Spend all cents (simulate buying something) -> use_total stays intact!
        let mut p = h.store.get_by_player_id(pid).unwrap();
        let prev_use_total = p.use_total;
        p.cents = 0;
        h.store.update(p);

        let out3 = h.step(&[InputEvent::Use { conn_id: 1, seq: 9 }]);
        let frames3 = parse_unicast_frames(&out3.unicast);
        let res3 = frames3
            .iter()
            .find(|&&(s, op, _)| s == slot as u32 && op == S_RESULT)
            .expect("S_RESULT after cooldown");
        let mut r3 = Rd::new(&res3.2);
        assert_eq!(r3.u32().unwrap(), 9);
        let out3_idx = r3.u16().unwrap();
        let out3_bal = r3.u64().unwrap();
        let rew3 = core_cfg().use_.outcomes[out3_idx as usize].reward;
        assert_eq!(out3_bal, prev_use_total + rew3);
        let p3 = h.store.get_by_player_id(pid).unwrap();
        assert_eq!(p3.cents, rew3);
        assert_eq!(p3.use_total, out3_bal);

        // Statistical check of USE odds over 20,000 draws (within 5 sigma)
        let c = core_cfg();
        let mut rng = SplitMix64(123456789);
        let n = 20_000usize;
        let mut counts = vec![0usize; c.use_.outcomes.len()];
        for _ in 0..n {
            counts[c.roll(rng.f64())] += 1;
        }
        let total_w = c.total_weight() as f64;
        for (i, o) in c.use_.outcomes.iter().enumerate() {
            let p_exp = o.weight as f64 / total_w;
            let mean = n as f64 * p_exp;
            let sigma = (n as f64 * p_exp * (1.0 - p_exp)).sqrt();
            let diff = (counts[i] as f64 - mean).abs();
            assert!(
                diff <= 5.0 * sigma,
                "outcome {} ({}) out of 5 sigma: got {}, expected {:.1} ± {:.1}",
                i,
                o.name,
                counts[i],
                mean,
                5.0 * sigma
            );
        }
    }

    #[test]
    fn seeded_hotspot_jumps_every_1200_ticks() {
        let mut h = Harness::new(7039, false);
        let expected_path_map = terrain::tidepool_map();
        let mut expected = HotspotPath::new(7039, &expected_path_map);
        assert_eq!(h.ws.hotspot_x, expected.x);
        assert_eq!(h.ws.hotspot_y, expected.y);
        assert_eq!(h.ws.tick, 0);

        // Fast-forward tick to 1199, step 1199 -> no jump yet
        h.ws.tick = 1199;
        let out_1199 = h.step(&[]);
        assert_eq!(out_1199.tick, 1199);
        assert_eq!(h.ws.hotspot_k, 0);
        assert!(!parse_broadcast_frames(&out_1199.broadcast)
            .iter()
            .any(|(op, _)| *op == S_HOTSPOT));

        // Tick 1200 -> jump to period 1!
        let out_1200 = h.step(&[]);
        assert_eq!(out_1200.tick, 1200);
        assert_eq!(h.ws.tick, 1201);
        expected.advance(&expected_path_map);
        assert_eq!(h.ws.hotspot_k, 1);
        assert_eq!(h.ws.hotspot_x, expected.x);
        assert_eq!(h.ws.hotspot_y, expected.y);
        let bframes = parse_broadcast_frames(&out_1200.broadcast);
        assert!(bframes.iter().any(|(op, _)| *op == S_HOTSPOT));
        assert!(bframes.iter().any(|(op, p)| *op == S_FEED && p[0] == FEED_FRENZY));
    }

    #[test]
    fn fight_sim_deterministic_replay_and_winning_bot() {
        let g = game();
        let sp = &g.species[0]; // Sheepshead (steady, diff 15)
        let params = rules::fight_params(sp, 0.15, 0.0, 0.0, 0.0);
        let seed = 0x1234_5678u32;

        // Drive FightSim with a simple tracking controller to generate valid toggles
        let mut sim = sim::FightSim::new(seed, params);
        let mut pressed = false;
        let mut toggles = Vec::new();
        let mut landed_at = None;
        for t in 0..params.max_ticks as u32 {
            let want = sim.fish > sim.bar + params.h * 0.5;
            if want != pressed {
                pressed = want;
                toggles.push(t as u16);
            }
            if let Some(o) = sim.step(pressed) {
                assert_eq!(o, Outcome::Landed);
                landed_at = Some(t + 1);
                break;
            }
        }
        let expected_ticks = landed_at.expect("tracking controller should land Sheepshead");
        let (o2, t2) = replay(seed, params, &toggles);
        assert_eq!(o2, Outcome::Landed);
        assert_eq!(t2, expected_ticks);
    }

    #[test]
    fn full_fishing_sell_boat_tackle_chat_flow() {
        let mut h = Harness::new(99, true);
        let (slot, pid, join_out) = h.join(42, "  Captain_1  ");
        assert_eq!(join_out.tick, 0);
        assert_eq!(h.ws.tick, 1);
        assert_eq!(h.store.get_by_player_id(pid).unwrap().name, "Captain_1");

        // Place player on the beach just inland of coast at y = 500 (town 0)
        let (bx, by) = terrain::building_pos(0);
        let coast = terrain::coast_x(by);
        h.kin.xs[slot] = (coast - 10.0) as f32;
        h.kin.ys[slot] = by as f32;

        // Cast into shore water (+40 units east of coast, open water, within 80u)
        let cast_x = (coast + 40.0) as f32;
        let cast_y = by as f32;
        let out = h.step(&[InputEvent::Cast {
            conn_id: 42,
            x: cast_x,
            y: cast_y,
        }]);
        let frames = parse_unicast_frames(&out.unicast);
        assert!(frames
            .iter()
            .any(|&(s, op, ref p)| s == slot as u32 && op == S_FISH && p[0] == F_CAST_OK));
        assert_eq!(state_act(h.kin.states[slot]), ACT_WAITING);
        assert_ne!((h.kin.bob_xs[slot], h.kin.bob_ys[slot]), (0, 0));

        // Step until F_BITE arrives
        let mut got_bite = false;
        for _ in 0..400 {
            let out = h.step(&[]);
            let frames = parse_unicast_frames(&out.unicast);
            if frames
                .iter()
                .any(|&(s, op, ref p)| s == slot as u32 && op == S_FISH && p[0] == F_BITE)
            {
                got_bite = true;
                break;
            }
        }
        assert!(got_bite, "should receive F_BITE");
        assert_eq!(state_act(h.kin.states[slot]), ACT_BITING);

        // Hook the fish -> F_FIGHT
        let out = h.step(&[InputEvent::Hook { conn_id: 42 }]);
        let frames = parse_unicast_frames(&out.unicast);
        let fight_frame = frames
            .iter()
            .find(|&&(s, op, ref p)| s == slot as u32 && op == S_FISH && p[0] == F_FIGHT)
            .expect("F_FIGHT expected");
        let mut fr = Rd::new(&fight_frame.2[1..]);
        let seed = fr.u32().unwrap();
        let style = fr.u8().unwrap();
        let fp = FightParams {
            h: fr.f64().unwrap(),
            fill: fr.f64().unwrap(),
            drain: fr.f64().unwrap(),
            sc: fr.f64().unwrap(),
            rs: fr.f64().unwrap(),
            style,
            max_ticks: fr.u16().unwrap(),
        };

        // Generate winning toggles
        let mut fsim = sim::FightSim::new(seed, fp);
        let mut pressed = false;
        let mut toggles = Vec::new();
        let mut sim_ticks = 0;
        for t in 0..fp.max_ticks as u32 {
            let want = fsim.fish > fsim.bar + fp.h * 0.5;
            if want != pressed {
                pressed = want;
                toggles.push(t as u16);
            }
            if let Some(o) = fsim.step(pressed) {
                assert_eq!(o, Outcome::Landed);
                sim_ticks = t + 1;
                break;
            }
        }
        // Advance world ticks to match fight duration (60Hz -> 20Hz = /3)
        let wait_ticks = sim_ticks.div_ceil(3);
        for _ in 0..wait_ticks {
            h.step(&[]);
        }

        let out = h.step(&[InputEvent::FightEnd {
            conn_id: 42,
            toggles,
        }]);
        let frames = parse_unicast_frames(&out.unicast);
        assert!(frames
            .iter()
            .any(|&(s, op, ref p)| s == slot as u32 && op == S_FISH && p[0] == F_CAUGHT));
        assert_eq!(state_act(h.kin.states[slot]), ACT_IDLE);
        assert_eq!((h.kin.bob_xs[slot], h.kin.bob_ys[slot]), (0, 0));

        // Move to town building and use /cash dev cheat, then buy bay boat, open tackle box, pick card
        h.kin.xs[slot] = bx as f32;
        h.kin.ys[slot] = by as f32;
        let out_cheat = h.step(&[InputEvent::Chat {
            conn_id: 42,
            text: "/cash",
        }]);
        assert!(out_cheat.chats.is_empty(), "/cash must never broadcast");
        assert!(h.store.get_by_player_id(pid).unwrap().cents >= 1_000_000);

        // If fish was keepable, sell it
        if !h.store.get_by_player_id(pid).unwrap().cooler.is_empty() {
            let out_sell = h.step(&[InputEvent::Sell { conn_id: 42 }]);
            let frames = parse_unicast_frames(&out_sell.unicast);
            assert!(frames.iter().any(|&(s, op, _)| s == slot as u32 && op == S_WALLET));
            assert!(h.store.get_by_player_id(pid).unwrap().cooler.is_empty());
        }

        // Buy bay boat (level 1)
        let out_boat = h.step(&[InputEvent::BuyBoat {
            conn_id: 42,
            level: 1,
        }]);
        assert_eq!(h.store.get_by_player_id(pid).unwrap().boat_level, 1);
        assert_eq!(h.kin.boat_lvs[slot], 1);
        assert!(parse_broadcast_frames(&out_boat.broadcast)
            .iter()
            .any(|(op, p)| *op == S_FEED && p[0] == FEED_BOAT));

        // Open tackle box tier 0 & pick card 0
        let _out_box = h.step(&[InputEvent::OpenBox {
            conn_id: 42,
            tier: 0,
        }]);
        assert!(h.store.get_by_player_id(pid).unwrap().pending_box.is_some());
        let _out_pick = h.step(&[InputEvent::Pick {
            conn_id: 42,
            index: 0,
        }]);
        let p_after = h.store.get_by_player_id(pid).unwrap();
        assert!(p_after.pending_box.is_none());
        assert!(p_after.stats.iter().any(|&v| v > 0.0));

        // Chat + rate limiting
        let out_chat1 = h.step(&[InputEvent::Chat {
            conn_id: 42,
            text: "hello tidepool",
        }]);
        assert!(!out_chat1.chats.is_empty());
        let out_chat2 = h.step(&[InputEvent::Chat {
            conn_id: 42,
            text: "spam",
        }]);
        assert!(out_chat2.chats.is_empty());
        let frames_chat2 = parse_unicast_frames(&out_chat2.unicast);
        assert!(frames_chat2.iter().any(|&(s, op, ref p)| s == slot as u32
            && op == S_REJECT
            && p == &[C_CHAT, R_RATE]));
    }

    #[test]
    fn wire_batch_roundtrip_and_snapshot_layout() {
        let mut h = Harness::new(1, false);
        let (slot, pid, out) = h.join(77, "bob");

        // Snapshot header: u32 max_slots, u32 alive_count, then 1 x 28 bytes
        assert_eq!(out.snapshot.len(), 8 + SNAPSHOT_RECORD_BYTES);
        let mut r = Rd::new(&out.snapshot);
        assert_eq!(r.u32().unwrap(), 1);
        assert_eq!(r.u32().unwrap(), 1);
        assert_eq!(r.u32().unwrap(), slot as u32);
        assert_eq!(r.u32().unwrap(), pid);
        assert_eq!(r.u32().unwrap(), 77);
        let _x = r.f32().unwrap();
        let _y = r.f32().unwrap();
        assert_eq!(r.u32().unwrap(), 0); // move_seq
        assert_eq!(r.u8().unwrap(), pack_state(terrain::VESSEL_FOOT, ACT_IDLE));
        assert_eq!(r.u8().unwrap(), terrain::LAYER_FOOT);
        assert_eq!(r.i8().unwrap(), 0);
        assert_eq!(r.i8().unwrap(), 0);
        assert!(r.done());

        // Joins record: u32 slot, u32 player_id, u32 conn_id, str name
        let mut jr = Rd::new(&out.joins);
        assert_eq!(jr.u32().unwrap(), slot as u32);
        assert_eq!(jr.u32().unwrap(), pid);
        assert_eq!(jr.u32().unwrap(), 77);
        assert_eq!(jr.str().unwrap(), "bob");
        assert!(jr.done());

        // Input encode/decode round-trip for all 14 tags
        let all = vec![
            InputEvent::Open { conn_id: 1 },
            InputEvent::Close { conn_id: 2 },
            InputEvent::Hello { conn_id: 3, name: "alice" },
            InputEvent::Move { conn_id: 4, seq: 9, dx: 1.0, dy: -0.5 },
            InputEvent::Use { conn_id: 5, seq: 10 },
            InputEvent::Layer { conn_id: 6, seq: 11, layer: 1 },
            InputEvent::Cast { conn_id: 7, x: 1200.5, y: 500.25 },
            InputEvent::Hook { conn_id: 8 },
            InputEvent::FightEnd { conn_id: 9, toggles: vec![10, 42, 100] },
            InputEvent::Sell { conn_id: 10 },
            InputEvent::BuyBoat { conn_id: 11, level: 1 },
            InputEvent::OpenBox { conn_id: 12, tier: 2 },
            InputEvent::Pick { conn_id: 13, index: 1 },
            InputEvent::Chat { conn_id: 14, text: "hi!" },
        ];
        let mut enc = Vec::new();
        for ev in &all {
            encode_input(&mut enc, ev);
        }
        let mut dec = Vec::new();
        decode_inputs(&enc, |ev| dec.push(ev));
        assert_eq!(dec, all);
    }

    #[test]
    fn protocol_error_before_hello_and_pending_timeout_kill() {
        let mut h = Harness::new(1, false);
        // Move before HELLO -> kills conn_id
        let out = h.step(&[
            InputEvent::Open { conn_id: 50 },
            InputEvent::Move {
                conn_id: 50,
                seq: 1,
                dx: 1.0,
                dy: 0.0,
            },
        ]);
        assert_eq!(out.kills, vec![50]);

        // Open without HELLO -> killed after 100 ticks (5s)
        h.step(&[InputEvent::Open { conn_id: 51 }]);
        let mut killed = false;
        for _ in 0..120 {
            let o = h.step(&[]);
            if o.kills.contains(&51) {
                killed = true;
                break;
            }
        }
        assert!(killed, "silent connection must be killed after 5s");
    }

    #[test]
    fn dock_landing_auto_sells_cooler_and_pre_vs_post_bite_escape_reveal() {
        let mut h = Harness::new(7, false);
        let (slot, pid, _) = h.join(20, "dock_angler");

        // Place on dock 0, launch into skiff, put a fish in cooler, then land on foot -> auto-sells (W_SOLD)
        let (x0, x1, y0, y1) = terrain::dock_rect(0);
        h.kin.xs[slot] = ((x0 + x1) * 0.5) as f32;
        h.kin.ys[slot] = ((y0 + y1) * 0.5) as f32;
        h.step(&[InputEvent::Layer {
            conn_id: 20,
            seq: 1,
            layer: terrain::LAYER_SKIFF,
        }]);
        assert_eq!(h.kin.layers[slot], terrain::LAYER_SKIFF);

        let mut p = h.store.get_by_player_id(pid).unwrap();
        p.cooler.push(CoolerFish {
            species: 0,
            wh: 250,
            value_cents: 500,
        });
        h.store.update(p);

        let out_land = h.step(&[InputEvent::Layer {
            conn_id: 20,
            seq: 2,
            layer: terrain::LAYER_FOOT,
        }]);
        assert_eq!(h.kin.layers[slot], terrain::LAYER_FOOT);
        let p_after = h.store.get_by_player_id(pid).unwrap();
        assert!(p_after.cooler.is_empty());
        assert_eq!(p_after.cents, 500);
        // Check W_SOLD emitted in S_WALLET
        let frames = parse_unicast_frames(&out_land.unicast);
        let wallet = frames
            .iter()
            .find(|&&(s, op, _)| s == slot as u32 && op == S_WALLET)
            .expect("S_WALLET expected on dock landing");
        // Last 11 bytes of W_SOLD wallet payload: u8 kind (1), u16 n (1), u64 total (500)
        let tail = &wallet.2[wallet.2.len() - 11..];
        let mut wr = Rd::new(tail);
        assert_eq!(wr.u8().unwrap(), W_SOLD);
        assert_eq!(wr.u16().unwrap(), 1);
        assert_eq!(wr.u64().unwrap(), 500);

        // Pre-bite escape (moving while ACT_WAITING) -> reveals (0xFFFF, 0xFF)
        let (_, by) = terrain::building_pos(0);
        let coast = terrain::coast_x(by);
        h.kin.xs[slot] = (coast - 10.0) as f32;
        h.kin.ys[slot] = by as f32;
        h.step(&[InputEvent::Cast {
            conn_id: 20,
            x: (coast + 40.0) as f32,
            y: by as f32,
        }]);
        assert_eq!(state_act(h.kin.states[slot]), ACT_WAITING);
        let out_esc_pre = h.step(&[InputEvent::Move {
            conn_id: 20,
            seq: 10,
            dx: -1.0,
            dy: 0.0,
        }]);
        let frames_pre = parse_unicast_frames(&out_esc_pre.unicast);
        let esc_pre = frames_pre
            .iter()
            .find(|&&(s, op, ref p)| s == slot as u32 && op == S_FISH && p[0] == F_ESCAPED)
            .expect("F_ESCAPED pre-bite expected");
        let mut er = Rd::new(&esc_pre.2[1..]);
        assert_eq!(er.u8().unwrap(), ESC_MOVED);
        assert_eq!(er.u16().unwrap(), 0xFFFF);
        assert_eq!(er.u8().unwrap(), 0xFF);

        // Stop moving, cast again, wait for ACT_BITING, then move -> reveals actual species != 0xFFFF
        h.step(&[InputEvent::Move {
            conn_id: 20,
            seq: 11,
            dx: 0.0,
            dy: 0.0,
        }]);
        h.kin.xs[slot] = (coast - 10.0) as f32;
        h.kin.ys[slot] = by as f32;
        h.step(&[InputEvent::Cast {
            conn_id: 20,
            x: (coast + 40.0) as f32,
            y: by as f32,
        }]);
        for _ in 0..400 {
            h.step(&[]);
            if state_act(h.kin.states[slot]) == ACT_BITING {
                break;
            }
        }
        assert_eq!(state_act(h.kin.states[slot]), ACT_BITING);
        let out_esc_post = h.step(&[InputEvent::Move {
            conn_id: 20,
            seq: 12,
            dx: -1.0,
            dy: 0.0,
        }]);
        let frames_post = parse_unicast_frames(&out_esc_post.unicast);
        let esc_post = frames_post
            .iter()
            .find(|&&(s, op, ref p)| s == slot as u32 && op == S_FISH && p[0] == F_ESCAPED)
            .expect("F_ESCAPED post-bite expected");
        let mut er2 = Rd::new(&esc_post.2[1..]);
        assert_eq!(er2.u8().unwrap(), ESC_MOVED);
        assert_ne!(er2.u16().unwrap(), 0xFFFF);
        assert_ne!(er2.u8().unwrap(), 0xFF);
    }

    #[test]
    fn world_minimap_density_and_zone_frenzies() {
        let mut h = Harness::new(13, false);
        let (_slot, _pid, out0) = h.join(30, "scout");
        // Tick 0 has world_dirty == true -> S_WORLD broadcast with 1 frenzy (Big Frenzy) + 1024 density bytes
        let bframes = parse_broadcast_frames(&out0.broadcast);
        let world_f = bframes
            .iter()
            .find(|(op, _)| *op == S_WORLD)
            .expect("S_WORLD expected on tick 0");
        let mut wr = Rd::new(&world_f.1);
        assert_eq!(wr.u32().unwrap(), 0); // tick
        let n_fr = wr.u8().unwrap();
        assert_eq!(n_fr, 1);
        assert_eq!(wr.u8().unwrap(), 0); // zone 0 = big frenzy
        let _fx = wr.f32().unwrap();
        let _fy = wr.f32().unwrap();
        let _fr = wr.f32().unwrap();
        assert_eq!(wr.u32().unwrap(), 1200); // endTick
        let dens = wr.take(1024).unwrap();
        assert_eq!(dens.iter().map(|&b| b as u32).sum::<u32>(), 1);
        assert!(wr.done());

        // Trigger zone 1 frenzy by jumping to zf0_next
        h.ws.tick = h.ws.zf0_next;
        let out_zf = h.step(&[]);
        assert!(h.ws.zf0_active);
        let bframes2 = parse_broadcast_frames(&out_zf.broadcast);
        assert!(bframes2.iter().any(|(op, p)| *op == S_FEED && p[0] == FEED_FRENZY));
        assert!(bframes2.iter().any(|(op, _)| *op == S_WORLD));
    }
}
