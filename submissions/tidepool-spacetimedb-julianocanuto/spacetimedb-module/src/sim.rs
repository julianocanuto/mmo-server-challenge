//! Deterministic 60 Hz fight minigame, matching crates/common/src/sim.rs and web/sim.js bit for bit.

pub const STEADY: u8 = 0;
pub const DARTER: u8 = 1;
pub const BULLDOG: u8 = 2;
pub const RUNNER: u8 = 3;
pub const JUMPER: u8 = 4;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct FightParams {
    pub h: f64,
    pub fill: f64,
    pub drain: f64,
    pub sc: f64,
    pub rs: f64,
    pub style: u8,
    pub max_ticks: u16,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Landed,
    Escaped,
}

#[derive(Clone, Debug)]
pub struct FightSim {
    s: f64,
    p: FightParams,
    pub bar: f64,
    bv: f64,
    pub fish: f64,
    tgt: f64,
    spd: f64,
    timer: f64,
    pub prog: f64,
    pub t: u32,
    top: f64,
    pub inside: bool,
}

impl FightSim {
    pub fn new(seed: u32, p: FightParams) -> Self {
        FightSim {
            s: seed as f64,
            p,
            bar: 0.5 - p.h / 2.0,
            bv: 0.0,
            fish: 0.5,
            tgt: 0.5,
            spd: 0.0,
            timer: 0.0,
            prog: 0.3,
            t: 0,
            top: 1.0 - p.h,
            inside: false,
        }
    }

    #[inline]
    fn rnd(&mut self) -> f64 {
        self.s = (self.s * 1664525.0 + 1013904223.0) % 4294967296.0;
        self.s / 4294967296.0
    }

    fn retarget(&mut self) {
        let u1 = self.rnd();
        let u2 = self.rnd();
        let rs = self.p.rs;
        let sc = self.p.sc;
        match self.p.style {
            STEADY => {
                self.tgt = 0.2 + u1 * 0.6;
                self.timer = ((90.0 + u2 * 60.0) * rs).floor();
                self.spd = 0.015 * sc;
            }
            DARTER => {
                self.tgt = self.fish + (u1 - 0.5) * 0.5;
                if self.tgt < 0.05 {
                    self.tgt = 0.05;
                }
                if self.tgt > 0.95 {
                    self.tgt = 0.95;
                }
                self.timer = ((14.0 + u2 * 22.0) * rs).floor();
                self.spd = 0.09 * sc;
            }
            BULLDOG => {
                self.tgt = u1 * u1 * 0.7;
                self.timer = ((40.0 + u2 * 50.0) * rs).floor();
                self.spd = 0.035 * sc;
            }
            RUNNER => {
                if self.fish < 0.5 {
                    self.tgt = 0.75 + u1 * 0.2;
                } else {
                    self.tgt = 0.05 + u1 * 0.2;
                }
                self.timer = ((80.0 + u2 * 90.0) * rs).floor();
                self.spd = 0.012 * sc;
            }
            _ => {
                let u3 = self.rnd();
                if u1 < 0.3 {
                    self.tgt = 0.85 + u2 * 0.13;
                    self.timer = ((25.0 + u3 * 20.0) * rs).floor();
                    self.spd = 0.12 * sc;
                } else {
                    self.tgt = 0.15 + u2 * 0.35;
                    self.timer = ((50.0 + u3 * 60.0) * rs).floor();
                    self.spd = 0.02 * sc;
                }
            }
        }
    }

    #[inline]
    pub fn step(&mut self, pressed: bool) -> Option<Outcome> {
        if pressed {
            self.bv += 0.0011;
        } else {
            self.bv -= 0.0011;
        }
        self.bv *= 0.93;
        self.bar += self.bv;
        if self.bar < 0.0 {
            self.bar = 0.0;
            self.bv = 0.0;
        }
        if self.bar > self.top {
            self.bar = self.top;
            self.bv = 0.0;
        }
        self.timer -= 1.0;
        if self.timer <= 0.0 {
            self.retarget();
        }
        self.fish += (self.tgt - self.fish) * self.spd;
        self.inside = self.fish >= self.bar && self.fish <= self.bar + self.p.h;
        if self.inside {
            self.prog += self.p.fill;
        } else if self.t >= 60 {
            self.prog -= self.p.drain;
        }
        self.t += 1;
        if self.prog >= 1.0 {
            return Some(Outcome::Landed);
        }
        if self.prog <= 0.0 {
            return Some(Outcome::Escaped);
        }
        if self.t >= self.p.max_ticks as u32 {
            return Some(Outcome::Escaped);
        }
        None
    }
}

/// Replay toggle ticks (strictly increasing). Returns (outcome, ticks used).
pub fn replay(seed: u32, p: FightParams, toggles: &[u16]) -> (Outcome, u32) {
    let mut sim = FightSim::new(seed, p);
    let mut pressed = false;
    let mut ti = 0;
    for t in 0..p.max_ticks as u32 {
        while ti < toggles.len() && toggles[ti] as u32 <= t {
            pressed = !pressed;
            ti += 1;
        }
        if let Some(r) = sim.step(pressed) {
            return (r, t + 1);
        }
    }
    (Outcome::Escaped, p.max_ticks as u32)
}
