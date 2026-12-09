//! UDP transport wire format (exact match to docs/PROTOCOL.md & crates/common/src/udp.rs).

#![allow(dead_code)]

pub const K_HELLO: u8 = 1;
pub const K_CHALLENGE: u8 = 2;
pub const K_CONNECT: u8 = 3;
pub const K_ACCEPT: u8 = 4;
pub const K_DATA: u8 = 5;
pub const K_BYE: u8 = 6;

/// Largest datagram either side sends.
pub const DGRAM_MAX: usize = 1400;
/// Largest reliable message body (whole frames only).
pub const REL_MAX: usize = 1300;
pub const DATA_HDR: usize = 1 + 4 + 4 + 4 + 4 + 1 + 1 + 2;
/// Offset of the `nseg` byte in a DATA header.
pub const NSEG_AT: usize = 18;
pub const REL_HDR: usize = 4 + 2;
pub const HELLO_MIN: usize = 32;

#[inline]
pub fn put_data_header(
    out: &mut Vec<u8>,
    session: u32,
    ack: u32,
    tick: u32,
    rel_next: u32,
    seg: u8,
    nseg: u8,
) -> usize {
    out.push(K_DATA);
    out.extend_from_slice(&session.to_le_bytes());
    out.extend_from_slice(&ack.to_le_bytes());
    out.extend_from_slice(&tick.to_le_bytes());
    out.extend_from_slice(&rel_next.to_le_bytes());
    out.push(seg);
    out.push(nseg);
    let at = out.len();
    out.extend_from_slice(&0u16.to_le_bytes());
    at
}

#[inline]
pub fn set_nrel(out: &mut [u8], at: usize, n: u16) {
    out[at..at + 2].copy_from_slice(&n.to_le_bytes());
}

#[inline]
pub fn put_rel(out: &mut Vec<u8>, seq: u32, body: &[u8]) {
    out.extend_from_slice(&seq.to_le_bytes());
    out.extend_from_slice(&(body.len() as u16).to_le_bytes());
    out.extend_from_slice(body);
}

/// A parsed DATA datagram.
pub struct Data<'a> {
    pub session: u32,
    pub ack: u32,
    pub tick: u32,
    pub rel_next: u32,
    pub seg: u8,
    pub nseg: u8,
    pub rel: Vec<(u32, &'a [u8])>,
    pub unrel: &'a [u8],
}

pub struct DataHdr {
    pub session: u32,
    pub ack: u32,
    pub tick: u32,
    pub rel_next: u32,
    pub seg: u8,
    pub nseg: u8,
}

/// Zero-alloc DATA datagram parser: populates `rel_out` (cleared first) with `(seq, body)` slices.
#[inline]
pub fn parse_data_into<'a>(
    d: &'a [u8],
    rel_out: &mut Vec<(u32, &'a [u8])>,
) -> Option<(DataHdr, &'a [u8])> {
    if d.len() < DATA_HDR || d[0] != K_DATA {
        return None;
    }
    let u32at = |i: usize| u32::from_le_bytes(d[i..i + 4].try_into().unwrap());
    let hdr = DataHdr {
        session: u32at(1),
        ack: u32at(5),
        tick: u32at(9),
        rel_next: u32at(13),
        seg: d[17],
        nseg: d[18],
    };
    let nrel = u16::from_le_bytes([d[19], d[20]]) as usize;
    let mut p = DATA_HDR;
    rel_out.clear();
    for _ in 0..nrel {
        if d.len() < p + REL_HDR {
            return None;
        }
        let seq = u32at(p);
        let len = u16::from_le_bytes([d[p + 4], d[p + 5]]) as usize;
        p += REL_HDR;
        if d.len() < p + len {
            return None;
        }
        rel_out.push((seq, &d[p..p + len]));
        p += len;
    }
    let mut e = p;
    while e + 2 <= d.len() {
        let len = u16::from_le_bytes([d[e], d[e + 1]]) as usize;
        if len == 0 || e + 2 + len > d.len() {
            break;
        }
        e += 2 + len;
    }
    Some((hdr, &d[p..e]))
}

pub fn parse_data(d: &[u8]) -> Option<Data<'_>> {
    let mut rel = Vec::new();
    let (hdr, unrel) = parse_data_into(d, &mut rel)?;
    Some(Data {
        session: hdr.session,
        ack: hdr.ack,
        tick: hdr.tick,
        rel_next: hdr.rel_next,
        seg: hdr.seg,
        nseg: hdr.nseg,
        rel,
        unrel,
    })
}

/// Split a run of whole frames into chunks of at most `REL_MAX` bytes, cut at
/// frame boundaries. A single frame larger than that gets a chunk of its own.
pub fn split_frames(buf: &[u8], mut f: impl FnMut(&[u8])) {
    let mut start = 0;
    let mut p = 0;
    while p + 2 <= buf.len() {
        let len = 2 + u16::from_le_bytes([buf[p], buf[p + 1]]) as usize;
        if p + len > buf.len() {
            break;
        }
        if p + len - start > REL_MAX && p > start {
            f(&buf[start..p]);
            start = p;
        }
        p += len;
    }
    if p > start {
        f(&buf[start..p]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::for_each_frame;

    fn frame(op: u8, n: usize) -> Vec<u8> {
        let mut f = ((n + 1) as u16).to_le_bytes().to_vec();
        f.push(op);
        f.extend(std::iter::repeat(7u8).take(n));
        f
    }

    #[test]
    fn split_keeps_whole_frames_under_rel_max() {
        let mut buf = Vec::new();
        for i in 0..40 {
            buf.extend(frame(0x80 + (i % 3) as u8, 50 + i));
        }
        let mut total = 0;
        split_frames(&buf, |c| {
            assert!(c.len() <= REL_MAX);
            let used = for_each_frame(c, |_, _| true).unwrap();
            assert_eq!(used, c.len());
            total += c.len();
        });
        assert_eq!(total, buf.len());
    }
}
