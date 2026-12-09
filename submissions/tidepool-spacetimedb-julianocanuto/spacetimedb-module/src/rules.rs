//! Tidepool game formulas, matching crates/common/src/rules.rs verbatim.

use crate::data::{game, BoxTier, Species, NUM_STATS};
use crate::sim::FightParams;

/// Diminishing returns: cap * (1 - e^(-total/cap)).
#[inline]
pub fn stat_eff(stat: usize, total: f64) -> f64 {
    let cap = game().stats[stat].cap;
    cap * (1.0 - (-total / cap).exp())
}

pub fn stat_effs(totals: &[f64]) -> Vec<f64> {
    let mut e = vec![0.0; NUM_STATS];
    for i in 0..NUM_STATS {
        e[i] = stat_eff(i, totals[i]);
    }
    e
}

#[inline]
pub fn round_to(v: f64, decimals: i32) -> f64 {
    let m = 10f64.powi(decimals);
    (v * m).round() / m
}

pub fn fight_difficulty(s: &Species, weight_lb: f64) -> f64 {
    let med = (s.typical_lo * s.typical_hi).sqrt();
    let extra = 0.25 * (weight_lb / med).ln().max(0.0) / (s.record_lb / med).ln();
    (s.difficulty as f64 / 100.0 + extra).min(1.0)
}

pub fn fight_params(s: &Species, difficulty: f64, rod: f64, reel: f64, line: f64) -> FightParams {
    FightParams {
        h: round_to(0.20 * (1.0 + rod), 6),
        fill: round_to(0.0025 * (1.0 + reel), 6),
        drain: round_to(0.0022 * (1.0 + 0.6 * difficulty) * (1.0 - line), 6),
        sc: round_to(0.6 + 0.9 * difficulty, 6),
        rs: round_to(1.3 - 0.7 * difficulty, 6),
        style: s.fight,
        max_ticks: 7200,
    }
}

pub fn hook_window_ms(s: &Species) -> u32 {
    (1500.0 - s.difficulty as f64 * 10.0)
        .clamp(500.0, 1500.0)
        .round() as u32
}

pub const HOOK_GRACE_MS: u32 = 250;
pub const BITE_TIMEOUT_EXTRA_MS: u32 = 400;
pub const FIGHT_TIMEOUT_S: u32 = 180;

pub fn bite_delay_s(u: f64, bite_eff: f64, stock: f64, frenzy: bool, structure: bool) -> f64 {
    let mut d = (3.0 + u * 12.0) * (1.0 - bite_eff) * (1.0 + (1.0 - stock) * 1.5);
    if frenzy {
        d *= 0.5;
    }
    if structure {
        d *= game().world.structure_bite_factor;
    }
    d.max(1.5)
}

pub fn structure_edge_dist(x: f64, y: f64) -> f64 {
    game()
        .structures
        .iter()
        .map(|s| ((x - s.x).powi(2) + (y - s.y).powi(2)).sqrt() - s.r)
        .fold(f64::INFINITY, f64::min)
}

pub fn on_structure(x: f64, y: f64) -> bool {
    structure_edge_dist(x, y) <= 0.0
}

pub const STOCK_MIN: f64 = 0.2;
pub const STOCK_PER_CATCH: f64 = 0.05;
pub const STOCK_REGROW_PER_S: f64 = 0.004;
pub const FRENZY_LUCK: f64 = 0.75;

pub fn species_weight(s: &Species, luck: f64, frenzy: bool) -> f64 {
    let rank = s.rarity as f64;
    s.spawn_weight as f64 * (1.0 + (luck + if frenzy { FRENZY_LUCK } else { 0.0 }) * rank)
}

pub const BAND_NORMAL: u8 = 0;
pub const BAND_TROPHY: u8 = 1;
pub const BAND_RECORD: u8 = 2;

pub fn band_thresholds(luck: f64) -> (f64, f64) {
    (0.0005 * (1.0 + 2.0 * luck), 0.0105 * (1.0 + luck))
}

pub fn roll_weight(s: &Species, luck: f64, u: f64, a: f64, b: f64) -> (u32, u8) {
    let (rec, tro) = band_thresholds(luck);
    let (w, band) = if u < rec {
        (s.record_lb * (0.85 + 0.15 * a), BAND_RECORD)
    } else if u < tro {
        (
            s.typical_hi + (s.record_lb - s.typical_hi) * 0.6 * a,
            BAND_TROPHY,
        )
    } else {
        let mu = (s.typical_lo.ln() + s.typical_hi.ln()) / 2.0;
        let sg = (s.typical_hi / s.typical_lo).ln() / 2.5631;
        let g = (-2.0 * (1.0 - a).ln()).sqrt() * (2.0 * std::f64::consts::PI * b).cos();
        (
            (mu + sg * g).exp().min(s.typical_hi * 1.35).max(0.2),
            BAND_NORMAL,
        )
    };
    let w = if w < 10.0 {
        round_to(w, 2)
    } else {
        round_to(w, 1)
    };
    ((w * 100.0).round() as u32, band)
}

pub fn fish_value_cents(s: &Species, weight_h: u32, market_eff: f64) -> u64 {
    match s.price {
        None => 0,
        Some(p) => (weight_h as f64 / 100.0 * p * (1.0 + market_eff) * 100.0).round() as u64,
    }
}

pub fn bounty_cents(s: &Species, weight_h: u32) -> u64 {
    if s.price.is_none() {
        weight_h as u64
    } else {
        0
    }
}

pub fn box_price_cents(b: &BoxTier, bought: u32) -> u64 {
    let x = 1.0 + 0.12 * bought as f64;
    (b.base_price as f64 * 100.0 * x * x.sqrt()).round() as u64
}

pub fn box_odds(b: &BoxTier, since_epic: u32, since_legendary: u32) -> [f64; 4] {
    let mut e = b.p_epic;
    let mut l = b.p_legendary;
    if let Some(soft) = b.epic_soft {
        if since_epic >= soft {
            e += (since_epic - soft + 1) as f64 * (0.34 - b.p_epic).max(0.0)
                / (b.epic_pity as i64 - soft as i64).max(1) as f64;
        }
    }
    if b.p_legendary > 0.0 {
        if let (Some(soft), Some(pity)) = (b.legendary_soft, b.legendary_pity) {
            if since_legendary >= soft {
                l += (since_legendary - soft + 1) as f64 * (0.34 - b.p_legendary).max(0.0)
                    / (pity as i64 - soft as i64).max(1) as f64;
            }
        }
    }
    l = l.min(1.0);
    e = e.min(1.0 - l);
    let r = b.p_rare.min(1.0 - l - e);
    let c = (1.0 - l - e - r).max(0.0);
    [c, r, e, l]
}

pub fn tier_from_u(odds: &[f64; 4], u: f64) -> u8 {
    if u < odds[3] {
        3
    } else if u < odds[3] + odds[2] {
        2
    } else if u < odds[3] + odds[2] + odds[1] {
        1
    } else {
        0
    }
}

pub fn boost_amount(rarity: u8, u: f64) -> f64 {
    let r = &game().rarities[rarity as usize];
    round_to(r.boost_lo + u * (r.boost_hi - r.boost_lo), 3)
}

pub fn looks_inhuman(toggles: usize, ticks: u32) -> bool {
    toggles as f64 / (ticks as f64 / 60.0).max(1.0) > 15.0
}

pub fn fight_time_ok(sim_ticks: u32, elapsed_s: f64) -> Result<(), u8> {
    let sim_s = sim_ticks as f64 / 60.0;
    if sim_s > elapsed_s + 1.5 {
        return Err(crate::proto::ESC_TOO_FAST);
    }
    if elapsed_s > sim_s * 1.15 + 3.0 {
        return Err(crate::proto::ESC_TOO_SLOW);
    }
    Ok(())
}
