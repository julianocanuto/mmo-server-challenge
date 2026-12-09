//! Binary batch formats for `step_tick(inputs)` and `TickOutput` (DESIGN.md §5).

use crate::proto::{Put, Rd};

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

pub const SNAPSHOT_RECORD_BYTES: usize = 28;

#[derive(Debug, Clone, PartialEq)]
pub enum InputEvent<'a> {
    Open { conn_id: u32 },
    Close { conn_id: u32 },
    Hello { conn_id: u32, name: &'a str },
    Move { conn_id: u32, seq: u32, dx: f32, dy: f32 },
    Use { conn_id: u32, seq: u32 },
    Layer { conn_id: u32, seq: u32, layer: u8 },
    Cast { conn_id: u32, x: f32, y: f32 },
    Hook { conn_id: u32 },
    FightEnd { conn_id: u32, toggles: Vec<u16> },
    Sell { conn_id: u32 },
    BuyBoat { conn_id: u32, level: u8 },
    OpenBox { conn_id: u32, tier: u8 },
    Pick { conn_id: u32, index: u8 },
    Chat { conn_id: u32, text: &'a str },
}

/// Decode sequential input records from `step_tick(inputs)` until EOF.
pub fn decode_inputs<'a>(buf: &'a [u8], mut f: impl FnMut(InputEvent<'a>)) {
    let mut r = Rd::new(buf);
    while !r.done() {
        let Some(tag) = r.u8() else { break };
        let Some(conn_id) = r.u32() else { break };
        let ev = match tag {
            TAG_OPEN => InputEvent::Open { conn_id },
            TAG_CLOSE => InputEvent::Close { conn_id },
            TAG_HELLO => {
                let Some(name) = r.str() else { break };
                InputEvent::Hello { conn_id, name }
            }
            TAG_MOVE => {
                let (Some(seq), Some(dx), Some(dy)) = (r.u32(), r.f32(), r.f32()) else {
                    break;
                };
                InputEvent::Move { conn_id, seq, dx, dy }
            }
            TAG_USE => {
                let Some(seq) = r.u32() else { break };
                InputEvent::Use { conn_id, seq }
            }
            TAG_LAYER => {
                let (Some(seq), Some(layer)) = (r.u32(), r.u8()) else {
                    break;
                };
                InputEvent::Layer { conn_id, seq, layer }
            }
            TAG_CAST => {
                let (Some(x), Some(y)) = (r.f32(), r.f32()) else {
                    break;
                };
                InputEvent::Cast { conn_id, x, y }
            }
            TAG_HOOK => InputEvent::Hook { conn_id },
            TAG_FIGHT_END => {
                let Some(n) = r.u16() else { break };
                let mut toggles = Vec::with_capacity(n as usize);
                let mut ok = true;
                for _ in 0..n {
                    if let Some(t) = r.u16() {
                        toggles.push(t);
                    } else {
                        ok = false;
                        break;
                    }
                }
                if !ok {
                    break;
                }
                InputEvent::FightEnd { conn_id, toggles }
            }
            TAG_SELL => InputEvent::Sell { conn_id },
            TAG_BUY_BOAT => {
                let Some(level) = r.u8() else { break };
                InputEvent::BuyBoat { conn_id, level }
            }
            TAG_OPEN_BOX => {
                let Some(tier) = r.u8() else { break };
                InputEvent::OpenBox { conn_id, tier }
            }
            TAG_PICK => {
                let Some(index) = r.u8() else { break };
                InputEvent::Pick { conn_id, index }
            }
            TAG_CHAT => {
                let Some(text) = r.str() else { break };
                InputEvent::Chat { conn_id, text }
            }
            _ => break,
        };
        f(ev);
    }
}

/// Encode an `InputEvent` into `buf` (used by tests and matches gateway's encoder).
pub fn encode_input(buf: &mut Vec<u8>, ev: &InputEvent<'_>) {
    match ev {
        InputEvent::Open { conn_id } => {
            buf.u8(TAG_OPEN).u32(*conn_id);
        }
        InputEvent::Close { conn_id } => {
            buf.u8(TAG_CLOSE).u32(*conn_id);
        }
        InputEvent::Hello { conn_id, name } => {
            buf.u8(TAG_HELLO).u32(*conn_id).str(name);
        }
        InputEvent::Move { conn_id, seq, dx, dy } => {
            buf.u8(TAG_MOVE).u32(*conn_id).u32(*seq).f32(*dx).f32(*dy);
        }
        InputEvent::Use { conn_id, seq } => {
            buf.u8(TAG_USE).u32(*conn_id).u32(*seq);
        }
        InputEvent::Layer { conn_id, seq, layer } => {
            buf.u8(TAG_LAYER).u32(*conn_id).u32(*seq).u8(*layer);
        }
        InputEvent::Cast { conn_id, x, y } => {
            buf.u8(TAG_CAST).u32(*conn_id).f32(*x).f32(*y);
        }
        InputEvent::Hook { conn_id } => {
            buf.u8(TAG_HOOK).u32(*conn_id);
        }
        InputEvent::FightEnd { conn_id, toggles } => {
            buf.u8(TAG_FIGHT_END)
                .u32(*conn_id)
                .u16(toggles.len() as u16);
            for &t in toggles {
                buf.u16(t);
            }
        }
        InputEvent::Sell { conn_id } => {
            buf.u8(TAG_SELL).u32(*conn_id);
        }
        InputEvent::BuyBoat { conn_id, level } => {
            buf.u8(TAG_BUY_BOAT).u32(*conn_id).u8(*level);
        }
        InputEvent::OpenBox { conn_id, tier } => {
            buf.u8(TAG_OPEN_BOX).u32(*conn_id).u8(*tier);
        }
        InputEvent::Pick { conn_id, index } => {
            buf.u8(TAG_PICK).u32(*conn_id).u8(*index);
        }
        InputEvent::Chat { conn_id, text } => {
            buf.u8(TAG_CHAT).u32(*conn_id).str(text);
        }
    }
}

/// Encode a single 28-byte snapshot record into `buf` with a single slice copy.
#[inline]
#[allow(clippy::too_many_arguments)]
pub fn push_snapshot_record(
    buf: &mut Vec<u8>,
    slot: u32,
    player_id: u32,
    conn_id: u32,
    x: f32,
    y: f32,
    move_seq: u32,
    state: u8,
    layer: u8,
    bob_x: i8,
    bob_y: i8,
) {
    let mut rec = [0u8; SNAPSHOT_RECORD_BYTES];
    rec[0..4].copy_from_slice(&slot.to_le_bytes());
    rec[4..8].copy_from_slice(&player_id.to_le_bytes());
    rec[8..12].copy_from_slice(&conn_id.to_le_bytes());
    rec[12..16].copy_from_slice(&x.to_le_bytes());
    rec[16..20].copy_from_slice(&y.to_le_bytes());
    rec[20..24].copy_from_slice(&move_seq.to_le_bytes());
    rec[24] = state;
    rec[25] = layer;
    rec[26] = bob_x as u8;
    rec[27] = bob_y as u8;
    buf.extend_from_slice(&rec);
}

#[inline]
pub fn push_join(buf: &mut Vec<u8>, slot: u32, player_id: u32, conn_id: u32, name: &str) {
    buf.u32(slot).u32(player_id).u32(conn_id).str(name);
}

#[inline]
pub fn push_unicast(buf: &mut Vec<u8>, slot: u32, bytes: &[u8]) {
    buf.u32(slot).u32(bytes.len() as u32);
    buf.extend_from_slice(bytes);
}

#[inline]
pub fn push_chat(buf: &mut Vec<u8>, slot: u32, text: &str) {
    buf.u32(slot).str(text);
}
