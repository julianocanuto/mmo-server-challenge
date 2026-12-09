//! Core terrain map loader and validator (docs/CORE.md -> Terrain).
//!
//! 400x400 grid of 25x25 cells covering the 10,000x10,000 world.
//! Each cell is a 4-bit hex bitmask of allowed layers (bit k = layer k).

use std::collections::VecDeque;

pub const TERRAIN_GRID: usize = 400;
pub const MAX_LAYERS: u8 = 4;
const MAX_BLOCKED: f64 = 0.2;
const WINDOW: usize = 10;
const FAR: u16 = u16::MAX;

#[derive(Clone, Debug, PartialEq)]
pub struct TerrainMap {
    pub cells: Vec<u8>,
    pub grid: usize,
    pub layers: u8,
    pub free: u8,
    pub hot: u8,
}

#[derive(Clone, Debug)]
pub struct MapStats {
    pub layers: u8,
    pub blocked: usize,
    pub cells: usize,
}

impl MapStats {
    pub fn blocked_share(&self) -> f64 {
        self.blocked as f64 / self.cells as f64
    }
}

impl TerrainMap {
    /// Default open map: every cell '1' (layer 0 only).
    pub fn open() -> Self {
        let g = TERRAIN_GRID;
        TerrainMap {
            cells: vec![1; g * g],
            grid: g,
            layers: 1,
            free: 0xF,
            hot: 0xF,
        }
    }

    pub fn load(path: &str) -> Result<Self, String> {
        let text = std::fs::read_to_string(path).map_err(|e| format!("{path}: {e}"))?;
        Self::parse(&text).map_err(|e| format!("{path}: {e}"))
    }

    pub fn parse(text: &str) -> Result<Self, String> {
        let g = TERRAIN_GRID;
        let lines: Vec<&str> = text.lines().map(|l| l.trim_end_matches('\r')).collect();
        let mut lines: Vec<&str> = match lines.iter().rposition(|l| !l.is_empty()) {
            Some(last) => lines[..=last].to_vec(),
            None => Vec::new(),
        };
        let (mut free, mut hot) = (0xFu8, None);
        while let Some(l) = lines.first().copied() {
            let mut it = l.split_whitespace();
            let (Some(key @ ("free" | "hotspot")), Some(v), None) =
                (it.next(), it.next(), it.next())
            else {
                break;
            };
            let Some(m) = u8::from_str_radix(v, 16).ok().filter(|&m| m > 0 && m <= 0xF) else {
                return Err(format!(
                    "header line {l:?}: expected `{key} <one hex digit 1-F>`"
                ));
            };
            if key == "free" {
                free = m;
            } else {
                hot = Some(m);
            }
            lines.remove(0);
        }
        if lines.len() != g {
            return Err(format!("expected {g} lines, found {}", lines.len()));
        }
        let mut cells = Vec::with_capacity(g * g);
        for (r, l) in lines.iter().enumerate() {
            if l.len() != g {
                return Err(format!(
                    "line {} has {} characters, expected {g}",
                    r + 1,
                    l.len()
                ));
            }
            for (c, ch) in l.chars().enumerate() {
                let Some(d) = ch.to_digit(16) else {
                    return Err(format!(
                        "line {} column {}: '{ch}' is not a hex digit",
                        r + 1,
                        c + 1
                    ));
                };
                cells.push(d as u8);
            }
        }
        let mut m = Self::from_cells(cells);
        m.free = free;
        m.hot = hot.unwrap_or(free);
        Ok(m)
    }

    pub fn from_cells(cells: Vec<u8>) -> Self {
        let g = TERRAIN_GRID;
        assert_eq!(cells.len(), g * g);
        let all = cells.iter().fold(0u8, |a, &c| a | c);
        let layers = (8 - all.leading_zeros() as u8).max(1);
        TerrainMap {
            cells,
            grid: g,
            layers,
            free: 0xF,
            hot: 0xF,
        }
    }

    fn restricted(&self) -> Self {
        let mut m = Self::from_cells(self.cells.iter().map(|&c| c & self.free).collect());
        m.free = self.free;
        m.hot = self.hot;
        m
    }

    #[inline]
    fn is_hot(&self, cell: usize) -> bool {
        self.cells[cell] & self.hot != 0
    }

    #[inline]
    fn allowed(&self, cell: usize, layer: u8) -> bool {
        layer < MAX_LAYERS && (self.cells[cell] >> layer) & 1 == 1
    }

    #[inline]
    fn neighbours(&self, cell: usize) -> [Option<usize>; 4] {
        let g = self.grid;
        let (c, r) = (cell % g, cell / g);
        [
            if c + 1 < g { Some(cell + 1) } else { None },
            if c > 0 { Some(cell - 1) } else { None },
            if r + 1 < g { Some(cell + g) } else { None },
            if r > 0 { Some(cell - g) } else { None },
        ]
    }

    fn count_reachable(&self, start_cell: usize, start_layer: u8) -> usize {
        let n = self.cells.len();
        let layers = self.layers as usize;
        let mut dist = vec![FAR; n * layers];
        let mut q = VecDeque::new();
        let idx = |c: usize, l: u8| c * layers + l as usize;
        dist[idx(start_cell, start_layer)] = 0;
        q.push_back((start_cell, start_layer));
        let mut reached = 1usize;
        while let Some((c, l)) = q.pop_front() {
            let d = dist[idx(c, l)].saturating_add(1);
            for nb in self.neighbours(c).into_iter().flatten() {
                if self.allowed(nb, l) {
                    let ni = idx(nb, l);
                    if dist[ni] == FAR {
                        dist[ni] = d;
                        reached += 1;
                        q.push_back((nb, l));
                    }
                }
            }
            let mask = self.cells[c];
            for nl in 0..self.layers {
                if nl != l && (mask >> nl) & 1 == 1 {
                    let ni = idx(c, nl);
                    if dist[ni] == FAR {
                        dist[ni] = d;
                        reached += 1;
                        q.push_back((c, nl));
                    }
                }
            }
        }
        reached
    }

    pub fn validate(&self) -> Result<MapStats, Vec<String>> {
        let mut errs = Vec::new();
        let n = self.cells.len();
        let blocked = self.cells.iter().filter(|&&c| c == 0).count();
        if blocked as f64 > MAX_BLOCKED * n as f64 {
            errs.push(format!(
                "{:.1}% of cells are blocked ('0'); at most {:.0}% may be",
                100.0 * blocked as f64 / n as f64,
                100.0 * MAX_BLOCKED
            ));
        }
        let w = WINDOW;
        let mut bad_windows = 0;
        let mut first_bad = None;
        for wy in 0..self.grid.div_ceil(w) {
            for wx in 0..self.grid.div_ceil(w) {
                let mut open = false;
                'win: for r in wy * w..((wy + 1) * w).min(self.grid) {
                    for c in wx * w..((wx + 1) * w).min(self.grid) {
                        if self.cells[r * self.grid + c] != 0 {
                            open = true;
                            break 'win;
                        }
                    }
                }
                if !open {
                    bad_windows += 1;
                    first_bad.get_or_insert((wx * w, wy * w));
                }
            }
        }
        if let Some((c, r)) = first_bad {
            errs.push(format!(
                "{bad_windows} aligned {w}x{w}-cell windows are fully blocked (first at column {c}, row {r})"
            ));
        }
        let states: usize = self.cells.iter().map(|c| c.count_ones() as usize).sum();
        if states == 0 {
            errs.push("no cell allows any layer".into());
        } else {
            let first = self.cells.iter().position(|&c| c != 0).unwrap();
            let layer = self.cells[first].trailing_zeros() as u8;
            let reached = self.count_reachable(first, layer);
            if reached != states {
                errs.push(format!(
                    "not connected: {} of {states} (cell, layer) states can't be reached",
                    states - reached
                ));
            }
        }
        if self.free & 1 == 0 {
            errs.push("layer 0 must be free: the `free` mask needs bit 0".into());
        }
        if self.hot & !self.free != 0 {
            errs.push(format!(
                "hotspot layers {:X} include locked layers (free is {:X})",
                self.hot, self.free
            ));
        }
        if !(0..n).any(|i| self.is_hot(i)) {
            errs.push("no cell allows a hotspot layer".into());
        }
        if self.free != 0xF && errs.is_empty() {
            let base = self.restricted();
            let fstates: usize = base.cells.iter().map(|c| c.count_ones() as usize).sum();
            if let Some(first) = base.cells.iter().position(|&c| c != 0) {
                let reached = base.count_reachable(first, base.cells[first].trailing_zeros() as u8);
                if reached != fstates {
                    errs.push(format!(
                        "free layers not connected: {} of {fstates} free states unreachable",
                        fstates - reached
                    ));
                }
            }
        }
        if errs.is_empty() {
            Ok(MapStats {
                layers: self.layers,
                blocked,
                cells: n,
            })
        } else {
            Err(errs)
        }
    }
}
