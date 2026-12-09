//! Core contract numbers (data/core.json), deterministic SplitMix64 PRNG,
//! TerrainMap, exact f32 movement, and seeded HotspotPath.

use serde::Deserialize;
use std::sync::OnceLock;

pub const MAX_LAYERS: u8 = 4;
pub const HOTSPOT_TRIES: u32 = 1000;

/// Deterministic SplitMix64 PRNG (no OS entropy / getrandom in WASM).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SplitMix64(pub u64);

impl SplitMix64 {
    #[inline]
    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Uniform in [0, 1) with 53 bits.
    #[inline]
    pub fn f64(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 * (1.0 / (1u64 << 53) as f64)
    }

    #[inline]
    pub fn below(&mut self, n: u32) -> u32 {
        ((self.next_u64() >> 32) * n as u64 >> 32) as u32
    }
}

#[derive(Deserialize, Debug, Clone)]
pub struct World {
    pub size: f64,
    pub tick_hz: u32,
    pub speed: f64,
    pub aoi: f64,
    pub aoi_keep: f64,
    pub near: f64,
    pub far_every: u32,
}

#[derive(Deserialize, Debug, Clone)]
pub struct Hotspot {
    pub every_ticks: u32,
    pub radius: f64,
    pub margin: f64,
    pub max_jump: f64,
}

#[derive(Deserialize, Debug, Clone)]
pub struct Outcome {
    pub name: String,
    pub weight: u32,
    pub reward: u64,
}

#[derive(Deserialize, Debug, Clone)]
pub struct Use {
    pub cooldown_ticks: u32,
    pub reply_ticks: u32,
    pub outcomes: Vec<Outcome>,
}

#[derive(Deserialize, Debug, Clone)]
pub struct Terrain {
    pub cell: f64,
    pub grid: usize,
    pub layers: u8,
    pub max_blocked: f64,
    pub window: usize,
}

#[derive(Deserialize, Debug, Clone)]
pub struct Core {
    pub world: World,
    pub terrain: Terrain,
    pub hotspot: Hotspot,
    #[serde(rename = "use")]
    pub use_: Use,
}

impl Core {
    pub fn step(&self) -> f64 {
        self.world.speed / self.world.tick_hz as f64
    }

    pub fn total_weight(&self) -> u32 {
        self.use_.outcomes.iter().map(|o| o.weight).sum()
    }

    /// The outcome for a uniform draw `u` in [0, 1).
    pub fn roll(&self, u: f64) -> usize {
        let total = self.total_weight() as f64;
        let mut acc = 0.0;
        for (i, o) in self.use_.outcomes.iter().enumerate() {
            acc += o.weight as f64 / total;
            if u < acc {
                return i;
            }
        }
        self.use_.outcomes.len() - 1
    }
}

static CORE: OnceLock<Core> = OnceLock::new();

pub fn core() -> &'static Core {
    CORE.get_or_init(|| {
        serde_json::from_str(include_str!("data/core.json")).expect("src/data/core.json")
    })
}

/// Core 400x400 terrain map (bit k = layer k allowed).
#[derive(Clone, Debug, PartialEq)]
pub struct TerrainMap {
    pub cells: Vec<u8>,
    pub grid: usize,
    pub free: u8,
    pub hot: u8,
}

impl TerrainMap {
    pub fn open() -> Self {
        let g = core().terrain.grid;
        TerrainMap {
            cells: vec![1; g * g],
            grid: g,
            free: 0xF,
            hot: 0xF,
        }
    }

    pub fn from_cells(cells: Vec<u8>, free: u8, hot: u8) -> Self {
        let g = core().terrain.grid;
        assert_eq!(cells.len(), g * g);
        TerrainMap {
            cells,
            grid: g,
            free: free & 0xF,
            hot: hot & 0xF,
        }
    }

    #[cfg(test)]
    pub fn set(&mut self, c: usize, r: usize, mask: u8) {
        self.cells[r * self.grid + c] = mask & 0xF;
    }

    #[inline]
    pub fn is_free(&self, layer: u8) -> bool {
        layer < MAX_LAYERS && (self.free >> layer) & 1 == 1
    }

    #[inline]
    pub fn is_hot(&self, cell: usize) -> bool {
        self.cells[cell] & self.hot != 0
    }

    #[inline]
    pub fn hot_at(&self, x: f64, y: f64) -> bool {
        let cs = core().terrain.cell;
        let g = self.grid as i64;
        let cl = |v: f64| ((v / cs).floor() as i64).clamp(0, g - 1);
        self.is_hot((cl(y) * g + cl(x)) as usize)
    }

    pub fn snap_hotspot(&self, x: f64, y: f64) -> (f64, f64) {
        let cs = core().terrain.cell;
        let g = self.grid as i64;
        let cl = |v: f64| ((v / cs).floor() as i64).clamp(0, g - 1);
        let (c0, r0) = (cl(x), cl(y));
        if self.is_hot((r0 * g + c0) as usize) {
            return (x, y);
        }
        let mut best: Option<(f64, usize)> = None;
        for ring in 1..g {
            if let Some((d, _)) = best {
                if (ring as f64 - 0.5) * cs > d {
                    break;
                }
            }
            for r in (r0 - ring).max(0)..=(r0 + ring).min(g - 1) {
                for c in (c0 - ring).max(0)..=(c0 + ring).min(g - 1) {
                    if (r - r0).abs() != ring && (c - c0).abs() != ring {
                        continue;
                    }
                    let i = (r * g + c) as usize;
                    if !self.is_hot(i) {
                        continue;
                    }
                    let (cx, cy) = ((c as f64 + 0.5) * cs, (r as f64 + 0.5) * cs);
                    let d = ((cx - x).powi(2) + (cy - y).powi(2)).sqrt();
                    if best.is_none_or(|(bd, bi)| d < bd || (d == bd && i < bi)) {
                        best = Some((d, i));
                    }
                }
            }
        }
        match best {
            Some((_, i)) => (
                ((i as i64 % g) as f64 + 0.5) * cs,
                ((i as i64 / g) as f64 + 0.5) * cs,
            ),
            None => (x, y),
        }
    }

    #[inline]
    pub fn cell_of(x: f32, y: f32) -> usize {
        let t = &core().terrain;
        let cs = t.cell as f32;
        let hi = (t.grid - 1) as f32;
        let c = (x / cs).floor().clamp(0.0, hi) as usize;
        let r = (y / cs).floor().clamp(0.0, hi) as usize;
        r * t.grid + c
    }

    #[inline]
    pub fn mask(&self, cell: usize) -> u8 {
        self.cells[cell]
    }

    #[inline]
    pub fn allowed(&self, cell: usize, layer: u8) -> bool {
        layer < MAX_LAYERS && (self.cells[cell] >> layer) & 1 == 1
    }

    #[inline]
    pub fn allowed_at(&self, x: f32, y: f32, layer: u8) -> bool {
        self.allowed(Self::cell_of(x, y), layer)
    }
}

/// Exact core movement: one tick from (x, y) in unit direction (dx, dy), clamped to [0, 10000].
#[inline]
pub fn step_pos(x: f32, y: f32, dx: f32, dy: f32) -> (f32, f32) {
    let c = core();
    let s = c.step() as f32;
    let size = c.world.size as f32;
    ((x + dx * s).clamp(0.0, size), (y + dy * s).clamp(0.0, size))
}

/// Exact core movement with terrain sliding in f32.
#[inline]
pub fn step_terrain(map: &TerrainMap, x: f32, y: f32, dx: f32, dy: f32, layer: u8) -> (f32, f32) {
    let (tx, ty) = step_pos(x, y, dx, dy);
    if map.allowed_at(tx, ty, layer) {
        return (tx, ty);
    }
    let c = core();
    let s = c.step() as f32;
    let size = c.world.size as f32;
    if dx != 0.0 {
        let sx = (x + dx * s).clamp(0.0, size);
        if map.allowed_at(sx, y, layer) {
            return (sx, y);
        }
    }
    if dy != 0.0 {
        let sy = (y + dy * s).clamp(0.0, size);
        if map.allowed_at(x, sy, layer) {
            return (x, sy);
        }
    }
    (x, y)
}

/// Normalize a MOVE direction in f32.
#[inline]
pub fn unit_dir(dx: f32, dy: f32) -> (f32, f32) {
    let len = (dx * dx + dy * dy).sqrt();
    if len > 1e-6 && len.is_finite() {
        (dx / len, dy / len)
    } else {
        (0.0, 0.0)
    }
}

/// Seeded hotspot path (60s / 1200-tick jumps).
#[derive(Clone, Debug)]
pub struct HotspotPath {
    pub rng: SplitMix64,
    pub k: u64,
    pub x: f64,
    pub y: f64,
}

impl HotspotPath {
    pub fn new(seed: u64, map: &TerrainMap) -> Self {
        let c = &core().hotspot;
        let size = core().world.size;
        let mut p = HotspotPath {
            rng: SplitMix64(seed),
            k: 0,
            x: 0.0,
            y: 0.0,
        };
        for _ in 0..HOTSPOT_TRIES {
            let (u, v) = (p.rng.f64(), p.rng.f64());
            (p.x, p.y) = (
                c.margin + (size - 2.0 * c.margin) * u,
                c.margin + (size - 2.0 * c.margin) * v,
            );
            if map.hot_at(p.x, p.y) {
                return p;
            }
        }
        (p.x, p.y) = map.snap_hotspot(p.x, p.y);
        p
    }

    pub fn from_parts(rng_state: u64, k: u64, x: f64, y: f64) -> Self {
        HotspotPath {
            rng: SplitMix64(rng_state),
            k,
            x,
            y,
        }
    }

    pub fn advance(&mut self, map: &TerrainMap) {
        let c = &core().hotspot;
        let size = core().world.size;
        let (lo, hi) = (c.margin, size - c.margin);
        let reflect = |v: f64| {
            let span = hi - lo;
            let mut t = (v - lo).rem_euclid(2.0 * span);
            if t > span {
                t = 2.0 * span - t;
            }
            lo + t
        };
        let (x0, y0) = (self.x, self.y);
        self.k += 1;
        for _ in 0..HOTSPOT_TRIES {
            let a = std::f64::consts::TAU * self.rng.f64();
            (self.x, self.y) = (
                reflect(x0 + a.cos() * c.max_jump),
                reflect(y0 + a.sin() * c.max_jump),
            );
            if map.hot_at(self.x, self.y) {
                return;
            }
        }
        (self.x, self.y) = map.snap_hotspot(self.x, self.y);
    }

    pub fn seek(&mut self, k: u64, map: &TerrainMap) {
        while self.k < k {
            self.advance(map);
        }
    }
}
