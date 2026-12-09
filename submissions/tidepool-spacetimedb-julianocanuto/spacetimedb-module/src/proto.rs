//! Wire protocol constants and little-endian frame encoder/decoder.

pub const MAX_PACKET: usize = 65535;

// Core, client -> server
pub const C_HELLO: u8 = 0x01;
pub const C_MOVE: u8 = 0x02;
pub const C_USE: u8 = 0x03;
pub const C_LAYER: u8 = 0x04;

// Core, server -> client
pub const S_WELCOME: u8 = 0x81;
pub const S_STATE: u8 = 0x82;
pub const S_LEAVE: u8 = 0x83;
pub const S_INFO: u8 = 0x84;
pub const S_RESULT: u8 = 0x85;
pub const S_HOTSPOT: u8 = 0x86;
pub const S_TICK_END: u8 = 0x87;
pub const S_REJECT: u8 = 0x88;

// Tidepool extensions, client -> server
pub const C_CAST: u8 = 0xA1;
pub const C_HOOK: u8 = 0xA2;
pub const C_FIGHT_END: u8 = 0xA3;
pub const C_SELL: u8 = 0xA4;
pub const C_BUY_BOAT: u8 = 0xA5;
pub const C_OPEN_BOX: u8 = 0xA6;
pub const C_PICK: u8 = 0xA7;
pub const C_CHAT: u8 = 0xA8;

// Tidepool extensions, server -> client
pub const S_FISH: u8 = 0xA1;
pub const S_WALLET: u8 = 0xA2;
pub const S_CHAT: u8 = 0xA3;
pub const S_FEED: u8 = 0xA4;
pub const S_WORLD: u8 = 0xA5;
pub const S_BOBBERS: u8 = 0xA6;

// FISH subtypes
pub const F_CAST_OK: u8 = 1;
pub const F_NIBBLE: u8 = 2;
pub const F_BITE: u8 = 3;
pub const F_FIGHT: u8 = 4;
pub const F_CAUGHT: u8 = 5;
pub const F_ESCAPED: u8 = 6;
pub const F_SPOOKED: u8 = 7;
pub const F_MISSED: u8 = 8;

// ESCAPED reasons
pub const ESC_LOST: u8 = 0;
pub const ESC_SPAT: u8 = 1;
pub const ESC_MOVED: u8 = 2;
pub const ESC_TIMEOUT: u8 = 3;
pub const ESC_TOO_FAST: u8 = 4;
pub const ESC_TOO_SLOW: u8 = 5;

// CAUGHT flags
pub const CF_FIRST: u8 = 1;
pub const CF_FRENZY: u8 = 2;
pub const CF_RELEASE: u8 = 4;
pub const CF_FLAGGED: u8 = 8;
pub const CF_PERSONAL_BEST: u8 = 16;

// WALLET kinds
pub const W_UPDATE: u8 = 0;
pub const W_SOLD: u8 = 1;
pub const W_BOAT: u8 = 2;
pub const W_BOX: u8 = 3;
pub const W_PICKED: u8 = 4;

// FEED types
pub const FEED_CATCH: u8 = 1;
pub const FEED_SERVER_BEST: u8 = 2;
pub const FEED_BOAT: u8 = 3;
pub const FEED_LEGENDARY_BOX: u8 = 4;
pub const FEED_DEX: u8 = 5;
pub const FEED_FRENZY: u8 = 6;

// REJECT reasons
pub const R_BAD_STATE: u8 = 1;
pub const R_OUT_OF_RANGE: u8 = 2;
pub const R_NOT_WATER: u8 = 3;
pub const R_ZONE_LOCKED: u8 = 4;
pub const R_COOLER_FULL: u8 = 5;
pub const R_NOT_AT_TOWN: u8 = 6;
pub const R_NO_MONEY: u8 = 7;
pub const R_ALREADY_OWNED: u8 = 8;
pub const R_NEED_BOAT: u8 = 9;
pub const R_SOLD_OUT: u8 = 10;
pub const R_EMPTY: u8 = 11;
pub const R_RATE: u8 = 12;
pub const R_BAD_INPUT: u8 = 13;
pub const R_PENDING_BOX: u8 = 14;
pub const R_TOO_SOON: u8 = 15;
pub const R_LAYER: u8 = 16;
pub const R_LAYER_LOCKED: u8 = 17;

// Activity, packed into the state byte: bits 0-1 vessel, bits 2-4 activity.
pub const ACT_IDLE: u8 = 0;
pub const ACT_WAITING: u8 = 1;
pub const ACT_BITING: u8 = 2;
pub const ACT_FIGHTING: u8 = 3;

#[inline]
pub fn pack_state(vessel: u8, act: u8) -> u8 {
    (vessel & 3) | ((act & 7) << 2)
}

#[inline]
pub fn state_vessel(s: u8) -> u8 {
    s & 3
}

#[inline]
pub fn state_act(s: u8) -> u8 {
    (s >> 2) & 7
}

#[inline]
pub fn begin(buf: &mut Vec<u8>, op: u8) -> usize {
    let at = buf.len();
    buf.extend_from_slice(&[0, 0, op]);
    at
}

#[inline]
pub fn end(buf: &mut [u8], at: usize) {
    let len = buf.len() - at - 2;
    debug_assert!(len <= MAX_PACKET);
    buf[at..at + 2].copy_from_slice(&(len as u16).to_le_bytes());
}

pub trait Put {
    fn u8(&mut self, v: u8) -> &mut Self;
    fn i8(&mut self, v: i8) -> &mut Self;
    fn u16(&mut self, v: u16) -> &mut Self;
    fn u32(&mut self, v: u32) -> &mut Self;
    fn u64(&mut self, v: u64) -> &mut Self;
    fn f32(&mut self, v: f32) -> &mut Self;
    fn f64(&mut self, v: f64) -> &mut Self;
    fn str(&mut self, s: &str) -> &mut Self;
}

impl Put for Vec<u8> {
    #[inline]
    fn u8(&mut self, v: u8) -> &mut Self {
        self.push(v);
        self
    }
    #[inline]
    fn i8(&mut self, v: i8) -> &mut Self {
        self.push(v as u8);
        self
    }
    #[inline]
    fn u16(&mut self, v: u16) -> &mut Self {
        self.extend_from_slice(&v.to_le_bytes());
        self
    }
    #[inline]
    fn u32(&mut self, v: u32) -> &mut Self {
        self.extend_from_slice(&v.to_le_bytes());
        self
    }
    #[inline]
    fn u64(&mut self, v: u64) -> &mut Self {
        self.extend_from_slice(&v.to_le_bytes());
        self
    }
    #[inline]
    fn f32(&mut self, v: f32) -> &mut Self {
        self.extend_from_slice(&v.to_le_bytes());
        self
    }
    #[inline]
    fn f64(&mut self, v: f64) -> &mut Self {
        self.extend_from_slice(&v.to_le_bytes());
        self
    }
    #[inline]
    fn str(&mut self, s: &str) -> &mut Self {
        let b = s.as_bytes();
        let n = b.len().min(255);
        self.push(n as u8);
        self.extend_from_slice(&b[..n]);
        self
    }
}

pub struct Rd<'a> {
    pub b: &'a [u8],
    pub p: usize,
}

impl<'a> Rd<'a> {
    pub fn new(b: &'a [u8]) -> Self {
        Rd { b, p: 0 }
    }

    #[inline]
    pub fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        if self.p + n > self.b.len() {
            return None;
        }
        let s = &self.b[self.p..self.p + n];
        self.p += n;
        Some(s)
    }

    #[inline]
    pub fn u8(&mut self) -> Option<u8> {
        self.take(1).map(|s| s[0])
    }

    #[inline]
    pub fn i8(&mut self) -> Option<i8> {
        self.take(1).map(|s| s[0] as i8)
    }

    #[inline]
    pub fn u16(&mut self) -> Option<u16> {
        self.take(2).map(|s| u16::from_le_bytes([s[0], s[1]]))
    }

    #[inline]
    pub fn u32(&mut self) -> Option<u32> {
        self.take(4).map(|s| u32::from_le_bytes(s.try_into().unwrap()))
    }

    #[inline]
    pub fn u64(&mut self) -> Option<u64> {
        self.take(8).map(|s| u64::from_le_bytes(s.try_into().unwrap()))
    }

    #[inline]
    pub fn f32(&mut self) -> Option<f32> {
        self.take(4).map(|s| f32::from_le_bytes(s.try_into().unwrap()))
    }

    #[inline]
    pub fn f64(&mut self) -> Option<f64> {
        self.take(8).map(|s| f64::from_le_bytes(s.try_into().unwrap()))
    }

    pub fn str(&mut self) -> Option<&'a str> {
        let n = self.u8()? as usize;
        std::str::from_utf8(self.take(n)?).ok()
    }

    #[inline]
    pub fn done(&self) -> bool {
        self.p == self.b.len()
    }
}
