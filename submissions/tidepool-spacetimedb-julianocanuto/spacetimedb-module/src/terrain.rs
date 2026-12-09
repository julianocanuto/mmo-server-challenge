//! Tidepool coastline, docks, piers, zones, and layer-to-vessel mapping.

pub const WORLD: f32 = 10000.0;
pub const SHORE_WIDTH: f64 = 500.0;
pub const OFFSHORE_X: f64 = 4500.0;
pub const TOWN_COUNT: usize = 10;
pub const TOWN_SPACING: f64 = 1000.0;
pub const TOWN_FIRST_Y: f64 = 500.0;
pub const PIER_SPACING: f64 = 500.0;
pub const PIER_FIRST_Y: f64 = 250.0;
pub const CELL: f64 = 25.0;
pub const PIER_CELLS: f64 = 8.0;
pub const BUILDING_INLAND: f64 = 60.0;
pub const DOCK_DY: f64 = 40.0;
pub const DOCK_CELLS: f64 = 3.0;

pub const ZONE_SHORE: u8 = 0;
pub const ZONE_NEARSHORE: u8 = 1;
pub const ZONE_OFFSHORE: u8 = 2;

/// Vessel bits (low 2 bits of STATE flags).
pub const VESSEL_FOOT: u8 = 0;
pub const VESSEL_BAY: u8 = 1;
pub const VESSEL_OFFSHORE: u8 = 2;
pub const VESSEL_SKIFF: u8 = 3;

pub const LAYER_FOOT: u8 = 0;
pub const LAYER_SKIFF: u8 = 1;
pub const LAYER_BAY: u8 = 2;
pub const LAYER_OFFSHORE: u8 = 3;

pub const FREE_LAYERS: u8 = 0b0011;
pub const HOTSPOT_LAYERS: u8 = 0b0010;

const TAU: f64 = std::f64::consts::PI * 2.0;

#[inline]
pub fn coast_x(y: f64) -> f64 {
    1000.0 + 120.0 * (TAU * y / 2500.0).sin() + 60.0 * (TAU * y / 900.0).sin()
}

#[inline]
pub fn town_y(i: usize) -> f64 {
    TOWN_FIRST_Y + TOWN_SPACING * i as f64
}

#[inline]
pub fn nearest_town(y: f64) -> usize {
    let i = ((y - TOWN_FIRST_Y) / TOWN_SPACING).round();
    i.clamp(0.0, (TOWN_COUNT - 1) as f64) as usize
}

#[inline]
pub fn building_pos(i: usize) -> (f64, f64) {
    let ty = town_y(i);
    (coast_x(ty) - BUILDING_INLAND, ty)
}

#[inline]
fn coast_strip(y: f64, cells: f64) -> (f64, f64, f64, f64) {
    let y0 = (y / CELL).floor() * CELL;
    let x0 = (coast_x(y0 + CELL / 2.0) / CELL).floor() * CELL;
    (x0, x0 + cells * CELL, y0, y0 + CELL)
}

#[inline]
pub fn dock_rect(i: usize) -> (f64, f64, f64, f64) {
    coast_strip(town_y(i) + DOCK_DY, DOCK_CELLS)
}

#[inline]
pub fn on_dock(x: f64, y: f64) -> bool {
    let (x0, x1, y0, y1) = dock_rect(nearest_town(y - DOCK_DY));
    x >= x0 && x < x1 && y >= y0 && y < y1
}

#[inline]
pub fn pier_rect(k: usize) -> (f64, f64, f64, f64) {
    coast_strip(PIER_FIRST_Y + PIER_SPACING * k as f64, PIER_CELLS)
}

pub fn pier_count() -> usize {
    ((WORLD as f64 - PIER_FIRST_Y) / PIER_SPACING).floor() as usize + 1
}

#[inline]
pub fn on_pier(x: f64, y: f64) -> bool {
    let k = ((y - PIER_FIRST_Y) / PIER_SPACING).round();
    if k < 0.0 || k as usize >= pier_count() {
        return false;
    }
    let (x0, x1, y0, y1) = pier_rect(k as usize);
    x >= x0 && x < x1 && y >= y0 && y < y1
}

#[inline]
pub fn in_bounds(x: f64, y: f64) -> bool {
    x >= 0.0 && y >= 0.0 && x <= WORLD as f64 && y <= WORLD as f64
}

#[inline]
pub fn is_land(x: f64, y: f64) -> bool {
    x < coast_x(y)
}

#[inline]
pub fn zone_at(x: f64, y: f64) -> u8 {
    if x < coast_x(y) + SHORE_WIDTH {
        ZONE_SHORE
    } else if x < OFFSHORE_X {
        ZONE_NEARSHORE
    } else {
        ZONE_OFFSHORE
    }
}

#[inline]
pub fn is_open_water(x: f64, y: f64) -> bool {
    !is_land(x, y) && !on_pier(x, y) && !on_dock(x, y)
}

pub fn near_building(x: f64, y: f64, radius: f64) -> Option<usize> {
    let i = nearest_town(y);
    let (bx, by) = building_pos(i);
    let (dx, dy) = (x - bx, y - by);
    if dx * dx + dy * dy <= radius * radius {
        Some(i)
    } else {
        None
    }
}

#[inline]
pub fn boat_layer(level: u8) -> u8 {
    LAYER_SKIFF + level
}

/// Authoritative vessel bits: 0->0 (foot), 1->3 (skiff), 2->1 (bay), 3->2 (offshore).
#[inline]
pub fn vessel_of_layer(layer: u8) -> u8 {
    match layer {
        LAYER_SKIFF => VESSEL_SKIFF,
        LAYER_BAY => VESSEL_BAY,
        LAYER_OFFSHORE => VESSEL_OFFSHORE,
        _ => VESSEL_FOOT,
    }
}

/// Generate Tidepool's canonical 400x400 TerrainMap (free=3, hotspot=2).
pub fn tidepool_map() -> crate::core_game::TerrainMap {
    let t = &crate::core_game::core().terrain;
    let (g, cs) = (t.grid, t.cell);
    assert_eq!(cs, CELL);
    let mut cells = vec![0u8; g * g];
    for r in 0..g {
        for c in 0..g {
            let (cx, cy) = ((c as f64 + 0.5) * cs, (r as f64 + 0.5) * cs);
            cells[r * g + c] = if on_dock(cx, cy) {
                0xF
            } else if on_pier(cx, cy) || is_land(cx, cy) {
                0x1
            } else {
                match zone_at(cx, cy) {
                    ZONE_SHORE => 0xE,
                    ZONE_NEARSHORE => 0xC,
                    _ => 0x8,
                }
            };
        }
    }
    crate::core_game::TerrainMap::from_cells(cells, FREE_LAYERS, HOTSPOT_LAYERS)
}
