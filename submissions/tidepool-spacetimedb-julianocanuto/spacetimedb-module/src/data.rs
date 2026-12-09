//! Embedded `game_data.json` for Tidepool.

use serde::Deserialize;
use std::sync::OnceLock;

pub const GAME_DATA_JSON: &str = include_str!("data/game_data.json");

#[derive(Deserialize, Debug, Clone)]
pub struct World {
    pub size: f64,
    pub tick_hz: u32,
    pub aoi_radius: f64,
    pub aoi_hysteresis: f64,
    pub near_radius: f64,
    pub far_every_ticks: u32,
    pub cast_range: f64,
    pub interact_radius: f64,
    pub town_count: u32,
    pub town_spacing: f64,
    pub town_first_y: f64,
    pub pier_spacing: f64,
    pub pier_first_y: f64,
    pub pier_length: f64,
    pub pier_half_width: f64,
    pub shore_width: f64,
    pub offshore_x: f64,
    pub stock_cell: f64,
    pub big_frenzy_every_ticks: u32,
    pub big_frenzy_radius: f64,
    pub zone_frenzy_radius: f64,
    pub zone_frenzy_ticks: u32,
    pub structure_bite_factor: f64,
    pub density_every_ticks: u32,
    pub density_grid: u32,
    pub chat_cooldown_ticks: u32,
    pub chat_max_bytes: usize,
    pub name_max_bytes: usize,
}

#[derive(Deserialize, Debug, Clone)]
pub struct Zone {
    pub id: u8,
    pub key: String,
    pub name: String,
    pub boat_level: u8,
    pub dex_reward: u64,
}

#[derive(Deserialize, Debug, Clone)]
pub struct Rarity {
    pub id: u8,
    pub key: String,
    pub name: String,
    pub color: String,
    pub boost_lo: f64,
    pub boost_hi: f64,
}

#[derive(Deserialize, Debug, Clone)]
pub struct Stat {
    pub id: u8,
    pub key: String,
    pub name: String,
    pub description: String,
    pub cap: f64,
}

#[derive(Deserialize, Debug, Clone)]
pub struct Boat {
    pub level: u8,
    pub key: String,
    pub name: String,
    pub model: String,
    pub length_ft: u32,
    pub price: u64,
    pub cooler: u8,
    pub speed: f64,
}

#[derive(Deserialize, Debug, Clone)]
pub struct BoxTier {
    pub tier: u8,
    pub key: String,
    pub name: String,
    pub boat_level: u8,
    pub base_price: u64,
    pub p_common: f64,
    pub p_rare: f64,
    pub p_epic: f64,
    pub p_legendary: f64,
    pub epic_pity: u32,
    pub epic_soft: Option<u32>,
    pub legendary_pity: Option<u32>,
    pub legendary_soft: Option<u32>,
    pub max_bought: Option<u32>,
}

#[derive(Deserialize, Debug, Clone)]
pub struct Species {
    pub id: u16,
    pub zone: u8,
    pub name: String,
    pub typical_lo: f64,
    pub typical_hi: f64,
    pub record_lb: f64,
    pub price: Option<f64>,
    pub rarity: u8,
    pub fight: u8,
    pub difficulty: u32,
    pub spawn_weight: u32,
}

#[derive(Deserialize, Debug, Clone)]
pub struct Structure {
    pub kind: String,
    pub x: f64,
    pub y: f64,
    pub r: f64,
}

#[derive(Deserialize, Debug, Clone)]
pub struct Game {
    pub version: u32,
    pub world: World,
    pub zones: Vec<Zone>,
    pub rarities: Vec<Rarity>,
    pub stats: Vec<Stat>,
    pub boats: Vec<Boat>,
    pub boxes: Vec<BoxTier>,
    pub fight_styles: Vec<String>,
    pub species: Vec<Species>,
    pub structures: Vec<Structure>,
}

impl Game {
    pub fn species_in_zone(&self, zone: u8) -> impl Iterator<Item = &Species> {
        self.species.iter().filter(move |s| s.zone == zone)
    }
}

pub fn game() -> &'static Game {
    static G: OnceLock<Game> = OnceLock::new();
    G.get_or_init(|| {
        let g: Game =
            serde_json::from_str(GAME_DATA_JSON).expect("src/data/game_data.json is invalid");
        for (i, s) in g.species.iter().enumerate() {
            assert_eq!(s.id as usize, i, "species ids must be 0..n in order");
        }
        g
    })
}

pub const NUM_STATS: usize = 6;
pub const STAT_REEL: usize = 0;
pub const STAT_LINE: usize = 1;
pub const STAT_ROD: usize = 2;
pub const STAT_MARKET: usize = 3;
pub const STAT_LUCK: usize = 4;
pub const STAT_BITE: usize = 5;
