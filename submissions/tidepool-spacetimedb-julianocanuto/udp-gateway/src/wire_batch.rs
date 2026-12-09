//! Binary batch codec for `step_tick(inputs: Vec<u8>)` and `TickOutput`
//! matching DESIGN.md §5 byte-for-byte.

use crate::proto::CMsg;

// Input event tags (DESIGN.md §5.1)
pub const TAG_OPEN: u8 = 1;
pub const TAG_CLOSE: u8 = 2;
pub const TAG_HELLO: u8 = 3;
pub const TAG_MOVE: u8 = 4;
pub const TAG_USE: u8 = 5;
pub const TAG_LAYER: u8 = 6;
pub const TAG_CAST: u8 = 7;
pub const TAG_HOOK: u8 = 8;
pub const TAG_FIGHT_END: u8 = 9;
pub const TAG_SELL: u8 = 10;
pub const TAG_BUY_BOAT: u8 = 11;
pub const TAG_OPEN_BOX: u8 = 12;
pub const TAG_PICK: u8 = 13;
pub const TAG_CHAT: u8 = 14;

/// Size of one packed alive-slot record in `TickOutput.snapshot`.
pub const SNAPSHOT_RECORD_BYTES: usize = 28;

#[inline]
pub fn encode_open(buf: &mut Vec<u8>, conn_id: u32) {
    buf.push(TAG_OPEN);
    buf.extend_from_slice(&conn_id.to_le_bytes());
}

#[inline]
pub fn encode_close(buf: &mut Vec<u8>, conn_id: u32) {
    buf.push(TAG_CLOSE);
    buf.extend_from_slice(&conn_id.to_le_bytes());
}

#[inline]
pub fn encode_msg(buf: &mut Vec<u8>, conn_id: u32, msg: &CMsg) {
    match msg {
        CMsg::Hello { name } => {
            buf.push(TAG_HELLO);
            buf.extend_from_slice(&conn_id.to_le_bytes());
            let b = name.as_bytes();
            let n = b.len().min(255);
            buf.push(n as u8);
            buf.extend_from_slice(&b[..n]);
        }
        CMsg::Move { seq, dx, dy } => {
            buf.push(TAG_MOVE);
            buf.extend_from_slice(&conn_id.to_le_bytes());
            buf.extend_from_slice(&seq.to_le_bytes());
            buf.extend_from_slice(&dx.to_le_bytes());
            buf.extend_from_slice(&dy.to_le_bytes());
        }
        CMsg::Use { seq } => {
            buf.push(TAG_USE);
            buf.extend_from_slice(&conn_id.to_le_bytes());
            buf.extend_from_slice(&seq.to_le_bytes());
        }
        CMsg::Layer { seq, layer } => {
            buf.push(TAG_LAYER);
            buf.extend_from_slice(&conn_id.to_le_bytes());
            buf.extend_from_slice(&seq.to_le_bytes());
            buf.push(*layer);
        }
        CMsg::Cast { x, y } => {
            buf.push(TAG_CAST);
            buf.extend_from_slice(&conn_id.to_le_bytes());
            buf.extend_from_slice(&x.to_le_bytes());
            buf.extend_from_slice(&y.to_le_bytes());
        }
        CMsg::Hook => {
            buf.push(TAG_HOOK);
            buf.extend_from_slice(&conn_id.to_le_bytes());
        }
        CMsg::FightEnd { toggles } => {
            buf.push(TAG_FIGHT_END);
            buf.extend_from_slice(&conn_id.to_le_bytes());
            buf.extend_from_slice(&(toggles.len() as u16).to_le_bytes());
            for &t in toggles {
                buf.extend_from_slice(&t.to_le_bytes());
            }
        }
        CMsg::Sell => {
            buf.push(TAG_SELL);
            buf.extend_from_slice(&conn_id.to_le_bytes());
        }
        CMsg::BuyBoat { level } => {
            buf.push(TAG_BUY_BOAT);
            buf.extend_from_slice(&conn_id.to_le_bytes());
            buf.push(*level);
        }
        CMsg::OpenBox { tier } => {
            buf.push(TAG_OPEN_BOX);
            buf.extend_from_slice(&conn_id.to_le_bytes());
            buf.push(*tier);
        }
        CMsg::Pick { index } => {
            buf.push(TAG_PICK);
            buf.extend_from_slice(&conn_id.to_le_bytes());
            buf.push(*index);
        }
        CMsg::Chat { text } => {
            buf.push(TAG_CHAT);
            buf.extend_from_slice(&conn_id.to_le_bytes());
            let b = text.as_bytes();
            let n = b.len().min(255);
            buf.push(n as u8);
            buf.extend_from_slice(&b[..n]);
        }
        CMsg::Ext => {}
    }
}

// ---------------------------------------------------------------- TickOutput decoders

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SnapshotSlot {
    pub slot: u32,
    pub player_id: u32,
    pub conn_id: u32,
    pub x: f32,
    pub y: f32,
    pub move_seq: u32,
    pub state: u8,
    pub layer: u8,
    pub bob_x: i8,
    pub bob_y: i8,
}

/// Decode `TickOutput.snapshot`: returns `(max_slots, alive_count, iterator)`.
pub fn decode_snapshot(buf: &[u8]) -> Option<(usize, usize, SnapshotIter<'_>)> {
    if buf.len() < 8 {
        return None;
    }
    let max_slots = u32::from_le_bytes(buf[0..4].try_into().unwrap()) as usize;
    let alive_count = u32::from_le_bytes(buf[4..8].try_into().unwrap()) as usize;
    let body = &buf[8..];
    if body.len() < alive_count * SNAPSHOT_RECORD_BYTES {
        return None;
    }
    Some((
        max_slots,
        alive_count,
        SnapshotIter {
            buf: &body[..alive_count * SNAPSHOT_RECORD_BYTES],
            pos: 0,
        },
    ))
}

pub struct SnapshotIter<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Iterator for SnapshotIter<'a> {
    type Item = SnapshotSlot;
    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.pos + SNAPSHOT_RECORD_BYTES > self.buf.len() {
            return None;
        }
        let s = &self.buf[self.pos..self.pos + SNAPSHOT_RECORD_BYTES];
        self.pos += SNAPSHOT_RECORD_BYTES;
        Some(SnapshotSlot {
            slot: u32::from_le_bytes(s[0..4].try_into().unwrap()),
            player_id: u32::from_le_bytes(s[4..8].try_into().unwrap()),
            conn_id: u32::from_le_bytes(s[8..12].try_into().unwrap()),
            x: f32::from_le_bytes(s[12..16].try_into().unwrap()),
            y: f32::from_le_bytes(s[16..20].try_into().unwrap()),
            move_seq: u32::from_le_bytes(s[20..24].try_into().unwrap()),
            state: s[24],
            layer: s[25],
            bob_x: s[26] as i8,
            bob_y: s[27] as i8,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JoinRecord<'a> {
    pub slot: u32,
    pub player_id: u32,
    pub conn_id: u32,
    pub name: &'a str,
}

pub struct JoinIter<'a> {
    buf: &'a [u8],
    pos: usize,
}

pub fn decode_joins(buf: &[u8]) -> JoinIter<'_> {
    JoinIter { buf, pos: 0 }
}

impl<'a> Iterator for JoinIter<'a> {
    type Item = JoinRecord<'a>;
    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.pos + 13 > self.buf.len() {
            return None;
        }
        let s = &self.buf[self.pos..];
        let slot = u32::from_le_bytes(s[0..4].try_into().unwrap());
        let player_id = u32::from_le_bytes(s[4..8].try_into().unwrap());
        let conn_id = u32::from_le_bytes(s[8..12].try_into().unwrap());
        let n = s[12] as usize;
        if self.pos + 13 + n > self.buf.len() {
            return None;
        }
        let name = std::str::from_utf8(&s[13..13 + n]).unwrap_or("");
        self.pos += 13 + n;
        Some(JoinRecord {
            slot,
            player_id,
            conn_id,
            name,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UnicastRecord<'a> {
    pub slot: u32,
    pub bytes: &'a [u8],
}

pub struct UnicastIter<'a> {
    buf: &'a [u8],
    pos: usize,
}

pub fn decode_unicast(buf: &[u8]) -> UnicastIter<'_> {
    UnicastIter { buf, pos: 0 }
}

impl<'a> Iterator for UnicastIter<'a> {
    type Item = UnicastRecord<'a>;
    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.pos + 8 > self.buf.len() {
            return None;
        }
        let s = &self.buf[self.pos..];
        let slot = u32::from_le_bytes(s[0..4].try_into().unwrap());
        let len = u32::from_le_bytes(s[4..8].try_into().unwrap()) as usize;
        if self.pos + 8 + len > self.buf.len() {
            return None;
        }
        let bytes = &s[8..8 + len];
        self.pos += 8 + len;
        Some(UnicastRecord { slot, bytes })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ChatRecord<'a> {
    pub slot: u32,
    pub text: &'a str,
}

pub struct ChatIter<'a> {
    buf: &'a [u8],
    pos: usize,
}

pub fn decode_chats(buf: &[u8]) -> ChatIter<'_> {
    ChatIter { buf, pos: 0 }
}

impl<'a> Iterator for ChatIter<'a> {
    type Item = ChatRecord<'a>;
    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.pos + 5 > self.buf.len() {
            return None;
        }
        let s = &self.buf[self.pos..];
        let slot = u32::from_le_bytes(s[0..4].try_into().unwrap());
        let n = s[4] as usize;
        if self.pos + 5 + n > self.buf.len() {
            return None;
        }
        let text = std::str::from_utf8(&s[5..5 + n]).unwrap_or("");
        self.pos += 5 + n;
        Some(ChatRecord { slot, text })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encode_inputs_matches_design_spec() {
        let mut buf = Vec::new();
        encode_open(&mut buf, 10);
        encode_msg(&mut buf, 10, &CMsg::Hello { name: "bob".into() });
        encode_msg(&mut buf, 10, &CMsg::Move { seq: 5, dx: 1.0, dy: -2.0 });
        encode_msg(&mut buf, 10, &CMsg::Use { seq: 6 });
        encode_msg(&mut buf, 10, &CMsg::Layer { seq: 7, layer: 1 });
        encode_msg(&mut buf, 10, &CMsg::Cast { x: 12.5, y: 34.5 });
        encode_msg(&mut buf, 10, &CMsg::Hook);
        encode_msg(&mut buf, 10, &CMsg::FightEnd { toggles: vec![3, 9] });
        encode_msg(&mut buf, 10, &CMsg::Sell);
        encode_msg(&mut buf, 10, &CMsg::BuyBoat { level: 1 });
        encode_msg(&mut buf, 10, &CMsg::OpenBox { tier: 2 });
        encode_msg(&mut buf, 10, &CMsg::Pick { index: 0 });
        encode_msg(&mut buf, 10, &CMsg::Chat { text: "yo".into() });
        encode_close(&mut buf, 10);

        // Verify byte-by-byte layout
        let mut p = 0usize;
        let read_hdr = |b: &[u8], p: &mut usize| -> (u8, u32) {
            let tag = b[*p];
            let conn = u32::from_le_bytes(b[*p + 1..*p + 5].try_into().unwrap());
            *p += 5;
            (tag, conn)
        };
        assert_eq!(read_hdr(&buf, &mut p), (TAG_OPEN, 10));
        assert_eq!(read_hdr(&buf, &mut p), (TAG_HELLO, 10));
        assert_eq!(buf[p], 3);
        assert_eq!(&buf[p + 1..p + 4], b"bob");
        p += 4;
        assert_eq!(read_hdr(&buf, &mut p), (TAG_MOVE, 10));
        assert_eq!(u32::from_le_bytes(buf[p..p + 4].try_into().unwrap()), 5);
        assert_eq!(f32::from_le_bytes(buf[p + 4..p + 8].try_into().unwrap()), 1.0);
        assert_eq!(f32::from_le_bytes(buf[p + 8..p + 12].try_into().unwrap()), -2.0);
        p += 12;
        assert_eq!(read_hdr(&buf, &mut p), (TAG_USE, 10));
        assert_eq!(u32::from_le_bytes(buf[p..p + 4].try_into().unwrap()), 6);
        p += 4;
        assert_eq!(read_hdr(&buf, &mut p), (TAG_LAYER, 10));
        assert_eq!(u32::from_le_bytes(buf[p..p + 4].try_into().unwrap()), 7);
        assert_eq!(buf[p + 4], 1);
        p += 5;
        assert_eq!(read_hdr(&buf, &mut p), (TAG_CAST, 10));
        assert_eq!(f32::from_le_bytes(buf[p..p + 4].try_into().unwrap()), 12.5);
        assert_eq!(f32::from_le_bytes(buf[p + 4..p + 8].try_into().unwrap()), 34.5);
        p += 8;
        assert_eq!(read_hdr(&buf, &mut p), (TAG_HOOK, 10));
        assert_eq!(read_hdr(&buf, &mut p), (TAG_FIGHT_END, 10));
        assert_eq!(u16::from_le_bytes(buf[p..p + 2].try_into().unwrap()), 2);
        assert_eq!(u16::from_le_bytes(buf[p + 2..p + 4].try_into().unwrap()), 3);
        assert_eq!(u16::from_le_bytes(buf[p + 4..p + 6].try_into().unwrap()), 9);
        p += 6;
        assert_eq!(read_hdr(&buf, &mut p), (TAG_SELL, 10));
        assert_eq!(read_hdr(&buf, &mut p), (TAG_BUY_BOAT, 10));
        assert_eq!(buf[p], 1);
        p += 1;
        assert_eq!(read_hdr(&buf, &mut p), (TAG_OPEN_BOX, 10));
        assert_eq!(buf[p], 2);
        p += 1;
        assert_eq!(read_hdr(&buf, &mut p), (TAG_PICK, 10));
        assert_eq!(buf[p], 0);
        p += 1;
        assert_eq!(read_hdr(&buf, &mut p), (TAG_CHAT, 10));
        assert_eq!(buf[p], 2);
        assert_eq!(&buf[p + 1..p + 3], b"yo");
        p += 3;
        assert_eq!(read_hdr(&buf, &mut p), (TAG_CLOSE, 10));
        assert_eq!(p, buf.len());
    }

    #[test]
    fn decode_tick_output_fields() {
        // Snapshot
        let mut snap = Vec::new();
        snap.extend_from_slice(&4u32.to_le_bytes()); // max_slots
        snap.extend_from_slice(&1u32.to_le_bytes()); // alive_count
        snap.extend_from_slice(&2u32.to_le_bytes()); // slot
        snap.extend_from_slice(&99u32.to_le_bytes()); // player_id
        snap.extend_from_slice(&7u32.to_le_bytes()); // conn_id
        snap.extend_from_slice(&123.5f32.to_le_bytes());
        snap.extend_from_slice(&456.25f32.to_le_bytes());
        snap.extend_from_slice(&11u32.to_le_bytes()); // move_seq
        snap.push(0x07); // state
        snap.push(1); // layer
        snap.push((-5i8) as u8);
        snap.push(12i8 as u8);
        let (max_slots, alive_count, mut it) = decode_snapshot(&snap).unwrap();
        assert_eq!(max_slots, 4);
        assert_eq!(alive_count, 1);
        let rec = it.next().unwrap();
        assert_eq!(rec.slot, 2);
        assert_eq!(rec.player_id, 99);
        assert_eq!(rec.conn_id, 7);
        assert_eq!(rec.x, 123.5);
        assert_eq!(rec.y, 456.25);
        assert_eq!(rec.move_seq, 11);
        assert_eq!(rec.state, 0x07);
        assert_eq!(rec.layer, 1);
        assert_eq!(rec.bob_x, -5);
        assert_eq!(rec.bob_y, 12);
        assert!(it.next().is_none());

        // Joins
        let mut joins = Vec::new();
        joins.extend_from_slice(&2u32.to_le_bytes());
        joins.extend_from_slice(&99u32.to_le_bytes());
        joins.extend_from_slice(&7u32.to_le_bytes());
        joins.push(5);
        joins.extend_from_slice(b"alice");
        let j: Vec<_> = decode_joins(&joins).collect();
        assert_eq!(
            j,
            vec![JoinRecord {
                slot: 2,
                player_id: 99,
                conn_id: 7,
                name: "alice"
            }]
        );

        // Unicast
        let mut uni = Vec::new();
        uni.extend_from_slice(&2u32.to_le_bytes());
        uni.extend_from_slice(&3u32.to_le_bytes());
        uni.extend_from_slice(&[0xAA, 0xBB, 0xCC]);
        let u: Vec<_> = decode_unicast(&uni).collect();
        assert_eq!(
            u,
            vec![UnicastRecord {
                slot: 2,
                bytes: &[0xAA, 0xBB, 0xCC]
            }]
        );

        // Chats
        let mut chats = Vec::new();
        chats.extend_from_slice(&2u32.to_le_bytes());
        chats.push(5);
        chats.extend_from_slice(b"hello");
        let c: Vec<_> = decode_chats(&chats).collect();
        assert_eq!(c, vec![ChatRecord { slot: 2, text: "hello" }]);
    }
}
