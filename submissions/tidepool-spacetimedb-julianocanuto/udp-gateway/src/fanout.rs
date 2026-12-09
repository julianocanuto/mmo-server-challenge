//! High-throughput zero-alloc 20 Hz spatial-grid visibility & multi-core fan-out.
//!
//! Optimized for maximum player concurrency:
//! - 200x200 spatial grid (50-unit cells -> 160 KB `start[]`, only 7 rows scanned per viewer)
//! - True O(N) counting sort into a single cache-line-friendly `GridItem` array (zero alloc)
//! - Direct zero-copy `S_STATE`/`S_BOBBERS`/`S_TICK_END` packing into UDP GSO buffers

use crate::proto::{begin, end, Put, S_CHAT, S_INFO, S_LEAVE, STATE_RECORD};
use crate::udp::{self, NetStats, Session};
use crate::wire_batch::{decode_chats, decode_joins, decode_snapshot, decode_unicast};
use rayon::prelude::*;
use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;

pub const WORLD: f32 = 10_000.0;
pub const AOI: f32 = 150.0;
pub const AOI_KEEP: f32 = 155.0;
pub const NEAR: f32 = 50.0;
pub const FAR_EVERY: u32 = 4;
pub const CELL: f32 = 50.0;
pub const GRID: usize = (WORLD / CELL) as usize; // 200 (40,000 cells)
const CELLS: usize = GRID * GRID;
const NONE: u32 = u32::MAX;

/// LEAVE ids per frame over UDP (one frame must fit a datagram).
const LEAVE_UDP_IDS: usize = 300;

const FL_CHANGED: u8 = 1;
const FL_CHAT: u8 = 2;
const FL_DUE: u8 = 4;

#[inline]
fn cell_xy(x: f32, y: f32) -> (usize, usize) {
    let cx = ((x * (1.0 / CELL)) as usize).min(GRID - 1);
    let cy = ((y * (1.0 / CELL)) as usize).min(GRID - 1);
    (cx, cy)
}

/// Cache-line-friendly packed spatial grid entry (20 bytes, 1 sequential memory stream).
#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct GridItem {
    pub x: f32,
    pub y: f32,
    pub slot: u32,
    pub id: u32,
    pub fl: u8,
}

#[derive(Default)]
pub struct View {
    pub vis: Vec<(u32, u32)>, // (slot, id) visible last tick
    pub vis_new: Vec<(u32, u32)>,
    pub out: Vec<u8>,
    pub events: Vec<u8>,
}

impl View {
    fn reset(&mut self) {
        self.vis.clear();
        self.vis_new.clear();
        self.out.clear();
        self.events.clear();
    }
}

pub struct Grid {
    pub start: Vec<u32>,     // CELLS + 1
    pub cursor: Vec<u32>,    // CELLS (reused scatter cursor)
    pub slot_cell: Vec<u32>, // per-slot cell index
    pub items: Vec<GridItem>,
}

impl Grid {
    pub fn new() -> Self {
        Grid {
            start: vec![0; CELLS + 1],
            cursor: vec![0; CELLS],
            slot_cell: Vec::new(),
            items: Vec::new(),
        }
    }
}

thread_local! {
    static TL: RefCell<Tl> = RefCell::new(Tl::default());
}

#[derive(Default)]
pub struct Tl {
    stamp: Vec<u64>,
    gen: u32,
    sends: Vec<u32>,
    enters: Vec<u32>,
    chat_from: Vec<u32>,
    bobs: Vec<(u32, (i8, i8))>,
}

struct FanCtx<'a> {
    tick: u32,
    alive: &'a [bool],
    ids: &'a [u32],
    xs: &'a [f32],
    ys: &'a [f32],
    states: &'a [u8],
    layers: &'a [u8],
    move_seq: &'a [u32],
    names: &'a [String],
    chat_idx: &'a [u32],
    chats: &'a [String],
    recs: &'a [[u8; STATE_RECORD]],
    bob: &'a [(i8, i8)],
    grid: &'a Grid,
}

pub struct GatewayWorld {
    pub tick: u32,
    pub online: u32,
    // Flat SoA arrays indexed by slot
    pub alive: Vec<bool>,
    pub ids: Vec<u32>,
    pub xs: Vec<f32>,
    pub ys: Vec<f32>,
    pub states: Vec<u8>,
    pub prev_states: Vec<u8>,
    pub layers: Vec<u8>,
    pub move_seq: Vec<u32>,
    pub bob: Vec<(i8, i8)>,
    pub names: Vec<String>,
    pub chat_idx: Vec<u32>,
    pub recs: Vec<[u8; STATE_RECORD]>,
    pub changed: Vec<bool>,
    pub views: Vec<View>,
    pub slot_peer: Vec<Option<Arc<Session>>>,
    pub chats: Vec<String>,
    pub grid: Grid,
}

impl GatewayWorld {
    pub fn new() -> Self {
        GatewayWorld {
            tick: 0,
            online: 0,
            alive: Vec::new(),
            ids: Vec::new(),
            xs: Vec::new(),
            ys: Vec::new(),
            states: Vec::new(),
            prev_states: Vec::new(),
            layers: Vec::new(),
            move_seq: Vec::new(),
            bob: Vec::new(),
            names: Vec::new(),
            chat_idx: Vec::new(),
            recs: Vec::new(),
            changed: Vec::new(),
            views: Vec::new(),
            slot_peer: Vec::new(),
            chats: Vec::new(),
            grid: Grid::new(),
        }
    }

    fn ensure_slots(&mut self, len: usize) {
        if self.alive.len() >= len {
            return;
        }
        self.alive.resize(len, false);
        self.ids.resize(len, 0);
        self.xs.resize(len, 0.0);
        self.ys.resize(len, 0.0);
        self.states.resize(len, 0);
        self.prev_states.resize(len, 0);
        self.layers.resize(len, 0);
        self.move_seq.resize(len, 0);
        self.bob.resize(len, (0, 0));
        self.names.resize_with(len, String::new);
        self.chat_idx.resize(len, NONE);
        self.recs.resize(len, [0u8; STATE_RECORD]);
        self.changed.resize(len, false);
        self.views.resize_with(len, View::default);
        self.slot_peer.resize(len, None);
    }

    /// Apply one `TickOutput` from SpacetimeDB into local flat SoA arrays.
    #[allow(clippy::too_many_arguments)]
    pub fn apply_tick_output(
        &mut self,
        tick: u32,
        online: u32,
        snapshot: &[u8],
        joins: &[u8],
        leaves: &[u32],
        unicast: &[u8],
        chats: &[u8],
        kills: &[u32],
        conn_peers: &mut HashMap<u32, Arc<Session>>,
    ) {
        self.tick = tick;
        self.online = online;

        // 1. Kills
        for &conn_id in kills {
            if let Some(s) = conn_peers.get(&conn_id) {
                s.kill.store(true, Ordering::Relaxed);
            }
        }

        // 2. Leaves
        for &slot in leaves {
            let s = slot as usize;
            if s < self.alive.len() {
                self.alive[s] = false;
                self.views[s].reset();
                self.slot_peer[s] = None;
            }
        }

        // 3. Joins
        for j in decode_joins(joins) {
            let s = j.slot as usize;
            self.ensure_slots(s + 1);
            self.views[s].reset();
            self.ids[s] = j.player_id;
            self.prev_states[s] = 0;
            self.names[s].clear();
            self.names[s].push_str(j.name);
            self.slot_peer[s] = conn_peers.get(&j.conn_id).cloned();
        }

        // 4. Snapshot
        if let Some((max_slots, _alive_count, iter)) = decode_snapshot(snapshot) {
            self.ensure_slots(max_slots);
            self.alive.fill(false);
            for r in iter {
                let s = r.slot as usize;
                if s >= self.alive.len() {
                    self.ensure_slots(s + 1);
                }
                self.alive[s] = true;
                self.ids[s] = r.player_id;
                self.xs[s] = r.x;
                self.ys[s] = r.y;
                self.move_seq[s] = r.move_seq;
                self.states[s] = r.state;
                self.layers[s] = r.layer;
                self.bob[s] = (r.bob_x, r.bob_y);
                if self.slot_peer[s].is_none() {
                    self.slot_peer[s] = conn_peers.get(&r.conn_id).cloned();
                }
            }
        }

        // 5. Unicast reliable frames
        for u in decode_unicast(unicast) {
            let s = u.slot as usize;
            if s < self.views.len() {
                self.views[s].events.extend_from_slice(u.bytes);
            }
        }

        // 6. Chats
        self.chats.clear();
        for c in decode_chats(chats) {
            let s = c.slot as usize;
            if s < self.chat_idx.len() {
                self.chat_idx[s] = self.chats.len() as u32;
                self.chats.push(c.text.to_string());
            }
        }
    }

    /// Encode 13-byte STATE records and build the 200x200 spatial grid in O(N) counting sort
    /// with zero per-tick heap allocations after warmup.
    pub fn encode_and_grid(&mut self) {
        let n = self.alive.len();
        let gr = &mut self.grid;
        if gr.slot_cell.len() < n {
            gr.slot_cell.resize(n, 0);
        }
        gr.start.fill(0);

        let mut alive_count = 0usize;
        for i in 0..n {
            if !self.alive[i] {
                continue;
            }
            alive_count += 1;
            let id = self.ids[i];
            let x = self.xs[i];
            let y = self.ys[i];
            let st = self.states[i];

            let r = &mut self.recs[i];
            r[0..4].copy_from_slice(&id.to_le_bytes());
            r[4..8].copy_from_slice(&x.to_le_bytes());
            r[8..12].copy_from_slice(&y.to_le_bytes());
            r[12] = st;

            self.changed[i] = st != self.prev_states[i];
            self.prev_states[i] = st;

            let (cx, cy) = cell_xy(x, y);
            let cell = cy * GRID + cx;
            gr.slot_cell[i] = cell as u32;
            gr.start[cell + 1] += 1;
        }

        // Prefix sum
        let mut acc = 0u32;
        for s in gr.start.iter_mut() {
            acc += *s;
            *s = acc;
        }
        gr.cursor.copy_from_slice(&gr.start[..CELLS]);
        if gr.items.len() < alive_count {
            gr.items.resize(alive_count, GridItem::default());
        } else {
            gr.items.truncate(alive_count);
        }

        // Single scatter pass into packed GridItem array
        let tick = self.tick;
        for i in 0..n {
            if !self.alive[i] {
                continue;
            }
            let cell = gr.slot_cell[i] as usize;
            let pos = gr.cursor[cell] as usize;
            gr.cursor[cell] = (pos + 1) as u32;

            let id = self.ids[i];
            let mut f = 0u8;
            if self.changed[i] {
                f |= FL_CHANGED;
            }
            if self.chat_idx[i] != NONE {
                f |= FL_CHAT;
            }
            if tick.wrapping_add(id) % FAR_EVERY == 0 {
                f |= FL_DUE;
            }
            gr.items[pos] = GridItem {
                x: self.xs[i],
                y: self.ys[i],
                slot: i as u32,
                id,
                fl: f,
            };
        }
    }

    pub fn fanout(&mut self, broadcast: &[u8], stats: &NetStats) -> u64 {
        let bchunks = udp::chunk_broadcast(broadcast);
        let ctx = FanCtx {
            tick: self.tick,
            alive: &self.alive,
            ids: &self.ids,
            xs: &self.xs,
            ys: &self.ys,
            states: &self.states,
            layers: &self.layers,
            move_seq: &self.move_seq,
            names: &self.names,
            chat_idx: &self.chat_idx,
            chats: &self.chats,
            recs: &self.recs,
            bob: &self.bob,
            grid: &self.grid,
        };
        let slot_peer = &self.slot_peer;
        let bytes = self
            .views
            .par_iter_mut()
            .enumerate()
            .with_min_len(64)
            .map(|(v, view)| {
                if !ctx.alive[v] {
                    return 0u64;
                }
                TL.with(|tl| {
                    let tl = &mut *tl.borrow_mut();
                    build_view_scan(v, view, &ctx, tl);
                    let n = if let Some(s) = slot_peer[v].as_ref() {
                        udp::send_tick_direct(
                            s,
                            &view.events,
                            &bchunks,
                            &view.out,
                            &tl.sends,
                            ctx.recs,
                            &tl.bobs,
                            ctx.tick,
                            ctx.move_seq[v],
                            ctx.xs[v],
                            ctx.ys[v],
                            ctx.states[v],
                            ctx.layers[v],
                            stats,
                        )
                    } else {
                        0
                    };
                    view.events.clear();
                    view.out.clear();
                    n
                })
            })
            .sum::<u64>();
        udp::flush_workers(stats);
        bytes
    }

    pub fn end_tick(&mut self) {
        self.chat_idx.fill(NONE);
        self.chats.clear();
    }
}

/// Scans the 200x200 spatial grid around viewer `v`, populates reliable frames in `view.out`
/// (`INFO`, `LEAVE`, `CHAT`), and leaves `tl.sends` + `tl.bobs` ready for direct zero-copy
/// `Packer` writing.
fn build_view_scan(v: usize, view: &mut View, c: &FanCtx, tl: &mut Tl) {
    let n = c.alive.len();
    if tl.stamp.len() < n {
        tl.stamp.resize(n, 0);
    }
    tl.gen = tl.gen.wrapping_add(2);
    if tl.gen < 2 {
        tl.stamp.fill(0);
        tl.gen = 2;
    }
    let was = (tl.gen as u64) << 32;
    let kept = ((tl.gen + 1) as u64) << 32;
    for &(idx, id) in &view.vis {
        tl.stamp[idx as usize] = was | id as u64;
    }
    tl.sends.clear();
    tl.enters.clear();
    tl.chat_from.clear();
    tl.bobs.clear();
    view.vis_new.clear();

    let (vx, vy) = (c.xs[v], c.ys[v]);
    let tick = c.tick;
    const R: f32 = AOI_KEEP;
    const R2: f32 = AOI_KEEP * AOI_KEEP;
    const AOI2: f32 = AOI * AOI;
    const NEAR2: f32 = NEAR * NEAR;
    let (_, y0) = cell_xy(0.0, (vy - R).max(0.0));
    let (_, y1) = cell_xy(0.0, (vy + R).max(0.0));
    let g = c.grid;
    for gy in y0..=y1 {
        let top = gy as f32 * CELL;
        let bot = top + CELL;
        let dy = if vy < top {
            top - vy
        } else if vy > bot {
            vy - bot
        } else {
            0.0
        };
        if dy > R {
            continue;
        }
        let w = (R2 - dy * dy).sqrt() + 0.01;
        let (x0, _) = cell_xy((vx - w).max(0.0), 0.0);
        let (x1, _) = cell_xy((vx + w).max(0.0), 0.0);
        let row = gy * GRID;
        let a = g.start[row + x0] as usize;
        let b = g.start[row + x1 + 1] as usize;
        let items = &g.items[a..b];
        for item in items {
            let dx = item.x - vx;
            let dy = item.y - vy;
            let d2 = dx * dx + dy * dy;
            if d2 > R2 {
                continue;
            }
            let q = item.slot as usize;
            if q == v {
                continue;
            }
            let id = item.id;
            let seen = tl.stamp[q] == was | id as u64;
            if !seen && d2 > AOI2 {
                continue;
            }
            tl.stamp[q] = kept | id as u64;
            view.vis_new.push((item.slot, id));
            let f = item.fl;
            if !seen {
                tl.enters.push(item.slot);
                tl.sends.push(item.slot);
            } else if d2 <= NEAR2 || f & (FL_CHANGED | FL_DUE) != 0 {
                tl.sends.push(item.slot);
            }
            if f & FL_CHAT != 0 && d2 <= AOI2 {
                tl.chat_from.push(item.slot);
            }
        }
    }
    if c.chat_idx[v] != NONE {
        tl.chat_from.push(v as u32);
    }

    // Collect bobbers for players in this tick's STATE
    for &q in &tl.sends {
        let b = c.bob[q as usize];
        if b != (0, 0) {
            tl.bobs.push((c.ids[q as usize], b));
        }
    }

    let out = &mut view.out;
    for &q in &tl.enters {
        let q = q as usize;
        let a = begin(out, S_INFO);
        out.u32(c.ids[q]).str(&c.names[q]);
        end(out, a);
    }

    // Reliable LEAVE frames (<= 300 IDs per frame on UDP)
    let mut leaves_at = usize::MAX;
    let mut nleave = 0usize;
    for &(idx, id) in &view.vis {
        let i = idx as usize;
        let still = tl.stamp[i] == kept | id as u64;
        if !still {
            if leaves_at == usize::MAX || nleave == LEAVE_UDP_IDS {
                if leaves_at != usize::MAX {
                    patch_count(out, leaves_at, nleave);
                    end(out, leaves_at);
                }
                leaves_at = begin(out, S_LEAVE);
                out.u32(tick).u16(0);
                nleave = 0;
            }
            out.u32(id);
            nleave += 1;
        }
    }
    if leaves_at != usize::MAX {
        patch_count(out, leaves_at, nleave);
        end(out, leaves_at);
    }

    // Reliable CHAT frames
    for &q in &tl.chat_from {
        let q = q as usize;
        let a = begin(out, S_CHAT);
        out.u32(c.ids[q]).str(&c.chats[c.chat_idx[q] as usize]);
        end(out, a);
    }

    std::mem::swap(&mut view.vis, &mut view.vis_new);
}

#[inline]
fn patch_count(out: &mut [u8], at: usize, n: usize) {
    out[at + 7..at + 9].copy_from_slice(&(n as u16).to_le_bytes());
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::{for_each_frame, S_BOBBERS, S_STATE, S_TICK_END};
    use crate::udp::Packer;
    use crate::udp_wire::{parse_data, DGRAM_MAX};

    fn make_snap(slots: &[(u32, u32, f32, f32, u8, (i8, i8))]) -> Vec<u8> {
        let max_slots = slots.iter().map(|s| s.0 + 1).max().unwrap_or(0);
        let mut b = Vec::new();
        b.extend_from_slice(&max_slots.to_le_bytes());
        b.extend_from_slice(&(slots.len() as u32).to_le_bytes());
        for &(slot, id, x, y, state, (bx, by)) in slots {
            b.extend_from_slice(&slot.to_le_bytes());
            b.extend_from_slice(&id.to_le_bytes());
            b.extend_from_slice(&id.to_le_bytes());
            b.extend_from_slice(&x.to_le_bytes());
            b.extend_from_slice(&y.to_le_bytes());
            b.extend_from_slice(&1u32.to_le_bytes());
            b.push(state);
            b.push(0);
            b.push(bx as u8);
            b.push(by as u8);
        }
        b
    }

    fn make_joins(joins: &[(u32, u32, &str)]) -> Vec<u8> {
        let mut b = Vec::new();
        for &(slot, id, name) in joins {
            b.extend_from_slice(&slot.to_le_bytes());
            b.extend_from_slice(&id.to_le_bytes());
            b.extend_from_slice(&id.to_le_bytes());
            b.push(name.len() as u8);
            b.extend_from_slice(name.as_bytes());
        }
        b
    }

    fn parse_ops(buf: &[u8]) -> Vec<(u8, Vec<u8>)> {
        let mut out = Vec::new();
        let used = for_each_frame(buf, |op, p| {
            out.push((op, p.to_vec()));
            true
        })
        .unwrap();
        assert_eq!(used, buf.len());
        out
    }

    fn pack_unrel(w: &GatewayWorld, v: usize, tl: &Tl) -> Vec<(u8, Vec<u8>)> {
        let mut pk = Packer::new(Vec::new(), (1, 1, w.tick, 1));
        pk.write_state_direct(w.tick, &tl.sends, &w.recs);
        pk.write_bobbers_direct(w.tick, &tl.bobs);
        pk.write_tick_end_direct(w.tick, w.move_seq[v], w.xs[v], w.ys[v], w.states[v], w.layers[v]);
        let (buf, _segs) = pk.finish();
        let mut ops = Vec::new();
        for chunk in buf.chunks(DGRAM_MAX) {
            let d = parse_data(chunk).unwrap();
            ops.extend(parse_ops(d.unrel));
        }
        ops
    }

    fn state_ids(unrel_ops: &[(u8, Vec<u8>)]) -> Vec<u32> {
        let mut ids = Vec::new();
        for (op, p) in unrel_ops {
            if *op == S_STATE {
                let n = u16::from_le_bytes([p[4], p[5]]) as usize;
                for i in 0..n {
                    let off = 6 + i * STATE_RECORD;
                    ids.push(u32::from_le_bytes(p[off..off + 4].try_into().unwrap()));
                }
            }
        }
        ids
    }

    #[test]
    fn visibility_radius_hysteresis_and_cadence() {
        let mut w = GatewayWorld::new();
        let mut peers = HashMap::new();
        let joins = make_joins(&[
            (0, 10, "v0"),
            (1, 11, "near"),
            (2, 12, "far"),
            (3, 13, "edge"),
            (4, 14, "out"),
        ]);
        let snap0 = make_snap(&[
            (0, 10, 1000.0, 1000.0, 0, (0, 0)),
            (1, 11, 1030.0, 1000.0, 0, (5, -3)),
            (2, 12, 1100.0, 1000.0, 0, (0, 0)),
            (3, 13, 1152.0, 1000.0, 0, (0, 0)),
            (4, 14, 1160.0, 1000.0, 0, (0, 0)),
        ]);
        w.apply_tick_output(0, 5, &snap0, &joins, &[], &[], &[], &[], &mut peers);
        w.encode_and_grid();

        let mut tl = Tl::default();
        let ctx = FanCtx {
            tick: w.tick,
            alive: &w.alive,
            ids: &w.ids,
            xs: &w.xs,
            ys: &w.ys,
            states: &w.states,
            layers: &w.layers,
            move_seq: &w.move_seq,
            names: &w.names,
            chat_idx: &w.chat_idx,
            chats: &w.chats,
            recs: &w.recs,
            bob: &w.bob,
            grid: &w.grid,
        };
        let mut view = std::mem::take(&mut w.views[0]);
        build_view_scan(0, &mut view, &ctx, &mut tl);
        let rel_ops = parse_ops(&view.out);
        let unrel_ops = pack_unrel(&w, 0, &tl);
        let info_ids: Vec<u32> = rel_ops
            .iter()
            .filter(|(op, _)| *op == S_INFO)
            .map(|(_, p)| u32::from_le_bytes(p[0..4].try_into().unwrap()))
            .collect();
        assert_eq!(info_ids, vec![11, 12]);
        assert_eq!(state_ids(&unrel_ops), vec![11, 12]);
        assert!(unrel_ops.iter().any(|(op, _)| *op == S_BOBBERS));
        assert_eq!(unrel_ops.last().unwrap().0, S_TICK_END);
        view.out.clear();
        w.views[0] = view;
        w.end_tick();

        let mut far_hits = 0usize;
        for tick in 1..=4u32 {
            let x12 = if tick >= 2 { 1152.0 } else { 1100.0 };
            let snap = make_snap(&[
                (0, 10, 1000.0, 1000.0, 0, (0, 0)),
                (1, 11, 1030.0, 1000.0, 0, (0, 0)),
                (2, 12, x12, 1000.0, 0, (0, 0)),
            ]);
            w.apply_tick_output(tick, 3, &snap, &[], &[], &[], &[], &[], &mut peers);
            w.encode_and_grid();
            let ctx = FanCtx {
                tick: w.tick,
                alive: &w.alive,
                ids: &w.ids,
                xs: &w.xs,
                ys: &w.ys,
                states: &w.states,
                layers: &w.layers,
                move_seq: &w.move_seq,
                names: &w.names,
                chat_idx: &w.chat_idx,
                chats: &w.chats,
                recs: &w.recs,
                bob: &w.bob,
                grid: &w.grid,
            };
            let mut view = std::mem::take(&mut w.views[0]);
            build_view_scan(0, &mut view, &ctx, &mut tl);
            let unrel_ops = pack_unrel(&w, 0, &tl);
            let sids = state_ids(&unrel_ops);
            assert!(sids.contains(&11), "near player must update every tick");
            if sids.contains(&12) {
                far_hits += 1;
            }
            assert!(!parse_ops(&view.out).iter().any(|(op, _)| *op == S_LEAVE));
            view.out.clear();
            w.views[0] = view;
            w.end_tick();
        }
        assert_eq!(far_hits, 1, "far player must update exactly once per 4 ticks (5 Hz)");

        let snap5 = make_snap(&[
            (0, 10, 1000.0, 1000.0, 0, (0, 0)),
            (1, 11, 1030.0, 1000.0, 0, (0, 0)),
            (2, 12, 1156.0, 1000.0, 0, (0, 0)),
        ]);
        w.apply_tick_output(5, 3, &snap5, &[], &[], &[], &[], &[], &mut peers);
        w.encode_and_grid();
        let ctx = FanCtx {
            tick: w.tick,
            alive: &w.alive,
            ids: &w.ids,
            xs: &w.xs,
            ys: &w.ys,
            states: &w.states,
            layers: &w.layers,
            move_seq: &w.move_seq,
            names: &w.names,
            chat_idx: &w.chat_idx,
            chats: &w.chats,
            recs: &w.recs,
            bob: &w.bob,
            grid: &w.grid,
        };
        let mut view = std::mem::take(&mut w.views[0]);
        build_view_scan(0, &mut view, &ctx, &mut tl);
        let unrel_ops = pack_unrel(&w, 0, &tl);
        let leave_ops: Vec<_> = parse_ops(&view.out)
            .into_iter()
            .filter(|(op, _)| *op == S_LEAVE)
            .collect();
        assert_eq!(leave_ops.len(), 1);
        let left_id = u32::from_le_bytes(leave_ops[0].1[6..10].try_into().unwrap());
        assert_eq!(left_id, 12);
        assert!(!state_ids(&unrel_ops).contains(&12));
    }
}
