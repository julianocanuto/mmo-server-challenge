//! Wire protocol, little-endian. Every packet (frame):
//! `u16 len` (bytes after this field) + `u8 opcode` + payload.
//! Strings are `u8 len` + UTF-8.
//!
//! Opcodes below 0xA0 are the core contract (docs/CORE.md).
//! 0xA0..=0xFF are Tidepool fishing extensions (docs/PROTOCOL.md).

#![allow(dead_code)]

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

/// Opcodes 0xA0..=0xFF (both directions) are reserved for extensions.
pub const EXT_FIRST: u8 = 0xA0;

/// Core STATE record: `u32 id, f32 x, f32 y, u8 flags`.
pub const STATE_RECORD: usize = 13;
pub const STATE_MAX_RECORDS: usize = 4000;
pub const LEAVE_MAX_IDS: usize = 16000;

// ---------------------------------------------------------------- writing

/// Begin a packet; returns its start index for `end`.
#[inline]
pub fn begin(buf: &mut Vec<u8>, op: u8) -> usize {
    let at = buf.len();
    buf.extend_from_slice(&[0, 0, op]);
    at
}

/// Patch the length of a packet started at `at`.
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

// ---------------------------------------------------------------- reading

pub struct Rd<'a> {
    pub b: &'a [u8],
    pub p: usize,
}

impl<'a> Rd<'a> {
    pub fn new(b: &'a [u8]) -> Self {
        Rd { b, p: 0 }
    }
    #[inline]
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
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
    pub fn done(&self) -> bool {
        self.p == self.b.len()
    }
}

/// Split complete frames off the front of `buf`. Calls `f(opcode, payload)`
/// for each; returns bytes consumed. Err on a zero-length frame or callback false.
pub fn for_each_frame(buf: &[u8], mut f: impl FnMut(u8, &[u8]) -> bool) -> Result<usize, ()> {
    let mut p = 0;
    while buf.len() - p >= 2 {
        let len = u16::from_le_bytes([buf[p], buf[p + 1]]) as usize;
        if len == 0 {
            return Err(());
        }
        if buf.len() - p - 2 < len {
            break;
        }
        let op = buf[p + 2];
        if !f(op, &buf[p + 3..p + 2 + len]) {
            return Err(());
        }
        p += 2 + len;
    }
    Ok(p)
}

// ---------------------------------------------------------------- client messages

#[derive(Debug, Clone, PartialEq)]
pub enum CMsg {
    Hello { name: String },
    Move { seq: u32, dx: f32, dy: f32 },
    Use { seq: u32 },
    Layer { seq: u32, layer: u8 },
    Cast { x: f32, y: f32 },
    Hook,
    FightEnd { toggles: Vec<u16> },
    Sell,
    BuyBoat { level: u8 },
    OpenBox { tier: u8 },
    Pick { index: u8 },
    Chat { text: String },
    /// Reserved extension opcode; ignored by the core game.
    Ext,
}

/// Parse a client packet. None = malformed (the connection is dropped).
pub fn parse_client(op: u8, p: &[u8]) -> Option<CMsg> {
    let mut r = Rd::new(p);
    let m = match op {
        C_HELLO => CMsg::Hello { name: r.str()?.to_string() },
        C_MOVE => {
            let seq = r.u32()?;
            let dx = r.f32()?;
            let dy = r.f32()?;
            if !dx.is_finite() || !dy.is_finite() {
                return None;
            }
            CMsg::Move { seq, dx, dy }
        }
        C_CAST => {
            let x = r.f32()?;
            let y = r.f32()?;
            if !x.is_finite() || !y.is_finite() {
                return None;
            }
            CMsg::Cast { x, y }
        }
        C_USE => CMsg::Use { seq: r.u32()? },
        C_LAYER => CMsg::Layer { seq: r.u32()?, layer: r.u8()? },
        C_HOOK => CMsg::Hook,
        C_FIGHT_END => {
            let n = r.u16()? as usize;
            if n > 7200 {
                return None;
            }
            let mut t = Vec::with_capacity(n);
            for _ in 0..n {
                t.push(r.u16()?);
            }
            CMsg::FightEnd { toggles: t }
        }
        C_SELL => CMsg::Sell,
        C_BUY_BOAT => CMsg::BuyBoat { level: r.u8()? },
        C_OPEN_BOX => CMsg::OpenBox { tier: r.u8()? },
        C_PICK => CMsg::Pick { index: r.u8()? },
        C_CHAT => CMsg::Chat { text: r.str()?.to_string() },
        op if op >= EXT_FIRST => return Some(CMsg::Ext),
        _ => return None,
    };
    if !r.done() {
        return None;
    }
    Some(m)
}

#[cfg(test)]
pub fn put_client(buf: &mut Vec<u8>, m: &CMsg) {
    match m {
        CMsg::Hello { name } => {
            let a = begin(buf, C_HELLO);
            buf.str(name);
            end(buf, a);
        }
        CMsg::Move { seq, dx, dy } => {
            let a = begin(buf, C_MOVE);
            buf.u32(*seq).f32(*dx).f32(*dy);
            end(buf, a);
        }
        CMsg::Use { seq } => {
            let a = begin(buf, C_USE);
            buf.u32(*seq);
            end(buf, a);
        }
        CMsg::Layer { seq, layer } => {
            let a = begin(buf, C_LAYER);
            buf.u32(*seq).u8(*layer);
            end(buf, a);
        }
        CMsg::Cast { x, y } => {
            let a = begin(buf, C_CAST);
            buf.f32(*x).f32(*y);
            end(buf, a);
        }
        CMsg::Hook => {
            let a = begin(buf, C_HOOK);
            end(buf, a);
        }
        CMsg::FightEnd { toggles } => {
            let a = begin(buf, C_FIGHT_END);
            buf.u16(toggles.len() as u16);
            for t in toggles {
                buf.u16(*t);
            }
            end(buf, a);
        }
        CMsg::Sell => {
            let a = begin(buf, C_SELL);
            end(buf, a);
        }
        CMsg::BuyBoat { level } => {
            let a = begin(buf, C_BUY_BOAT);
            buf.u8(*level);
            end(buf, a);
        }
        CMsg::OpenBox { tier } => {
            let a = begin(buf, C_OPEN_BOX);
            buf.u8(*tier);
            end(buf, a);
        }
        CMsg::Pick { index } => {
            let a = begin(buf, C_PICK);
            buf.u8(*index);
            end(buf, a);
        }
        CMsg::Chat { text } => {
            let a = begin(buf, C_CHAT);
            buf.str(text);
            end(buf, a);
        }
        CMsg::Ext => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn malformed_core_frames_are_rejected() {
        // Unknown opcode < 0xA0
        assert!(parse_client(0x05, &[]).is_none());
        assert!(parse_client(0x9F, &[1, 2, 3]).is_none());
        // Unknown opcode >= 0xA0 is ignored as Ext
        assert_eq!(parse_client(0xAF, &[1, 2, 3]), Some(CMsg::Ext));
        // Short payload
        assert!(parse_client(C_MOVE, &[0u8; 11]).is_none());
        assert!(parse_client(C_USE, &[0u8; 3]).is_none());
        assert!(parse_client(C_LAYER, &[0u8; 4]).is_none());
        // Trailing bytes
        assert!(parse_client(C_USE, &[0u8; 5]).is_none());
        assert!(parse_client(C_HOOK, &[1]).is_none());
        // Non-finite floats in MOVE / CAST
        let mut bad_move = Vec::new();
        bad_move.u32(1).f32(f32::NAN).f32(0.0);
        assert!(parse_client(C_MOVE, &bad_move).is_none());
        let mut bad_cast = Vec::new();
        bad_cast.f32(f32::INFINITY).f32(10.0);
        assert!(parse_client(C_CAST, &bad_cast).is_none());
        // FIGHT_END n > 7200
        let mut bad_fe = Vec::new();
        bad_fe.u16(7201);
        assert!(parse_client(C_FIGHT_END, &bad_fe).is_none());
        // Zero-length frame in for_each_frame
        assert!(for_each_frame(&[0, 0, C_HOOK], |_, _| true).is_err());
    }

    #[test]
    fn client_frame_roundtrip() {
        let msgs = vec![
            CMsg::Hello { name: "alice".into() },
            CMsg::Move { seq: 42, dx: 1.0, dy: -0.5 },
            CMsg::Use { seq: 7 },
            CMsg::Layer { seq: 8, layer: 1 },
            CMsg::Cast { x: 100.5, y: 200.25 },
            CMsg::Hook,
            CMsg::FightEnd { toggles: vec![10, 25, 99] },
            CMsg::Sell,
            CMsg::BuyBoat { level: 1 },
            CMsg::OpenBox { tier: 2 },
            CMsg::Pick { index: 1 },
            CMsg::Chat { text: "hi!".into() },
        ];
        let mut buf = Vec::new();
        for m in &msgs {
            put_client(&mut buf, m);
        }
        let mut parsed = Vec::new();
        let used = for_each_frame(&buf, |op, payload| {
            let m = parse_client(op, payload).unwrap();
            parsed.push(m);
            true
        })
        .unwrap();
        assert_eq!(used, buf.len());
        assert_eq!(parsed, msgs);
    }
}
