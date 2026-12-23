//! Checksummed frames shared by the log and the segments.
//!
//! `magic u32 | len u32 | durable u64 | crc u32 | payload`
//!
//! `durable` is the log length that was already synced when the frame was
//! written. It separates a torn tail (never acknowledged) from damage to
//! acknowledged data.
use crate::engine::{Error, Op, Result};
use std::io::Read;

const MAGIC: u32 = 0x5653_4631;
pub const HEADER: usize = 20;

fn u32_at(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(b[at..at + 4].try_into().unwrap())
}

fn checksum(header: &[u8], payload: &[u8]) -> u32 {
    let mut h = crc32fast::Hasher::new();
    h.update(header);
    h.update(payload);
    h.finalize()
}

pub fn encode(out: &mut Vec<u8>, durable: u64, payload: &[u8]) -> Result<()> {
    let len = u32::try_from(payload.len()).map_err(|_| Error::TooLarge)?;
    let start = out.len();
    out.extend_from_slice(&MAGIC.to_le_bytes());
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&durable.to_le_bytes());
    let crc = checksum(&out[start..start + 16], payload);
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(payload);
    Ok(())
}

/// Payload length in a frame header.
pub fn payload_len(header: &[u8]) -> Option<usize> {
    (u32_at(header, 0) == MAGIC).then(|| u32_at(header, 4) as usize)
}

/// Returns (durable, payload, next offset) when a valid frame starts at `at`.
pub fn decode(buf: &[u8], at: usize) -> Option<(u64, &[u8], usize)> {
    let header = buf.get(at..at.checked_add(HEADER)?)?;
    if u32_at(header, 0) != MAGIC {
        return None;
    }
    let end = (at + HEADER).checked_add(u32_at(header, 4) as usize)?;
    let payload = buf.get(at + HEADER..end)?;
    if checksum(&header[..16], payload) != u32_at(header, 16) {
        return None;
    }
    let durable = u64::from_le_bytes(header[8..16].try_into().unwrap());
    Some((durable, payload, end))
}

/// Reads the next frame of a file as (kind, payload). None at the end.
pub fn read(from: &mut impl Read) -> std::io::Result<Option<(u64, Vec<u8>)>> {
    let damaged = || std::io::Error::from(std::io::ErrorKind::InvalidData);
    let mut raw = Vec::with_capacity(HEADER);
    from.by_ref().take(HEADER as u64).read_to_end(&mut raw)?;
    if raw.is_empty() {
        return Ok(None);
    }
    if raw.len() < HEADER {
        return Err(damaged());
    }
    let len = payload_len(&raw).ok_or_else(damaged)?;
    from.by_ref().take(len as u64).read_to_end(&mut raw)?;
    let (kind, _, _) = decode(&raw, 0).ok_or_else(damaged)?;
    raw.drain(..HEADER);
    Ok(Some((kind, raw)))
}

/// Reads a log. An invalid tail is dropped only if no later frame proves that
/// it had been synced. Also returns the length of the valid part.
pub fn read_log(buf: &[u8], name: &str) -> Result<(Vec<Vec<Op>>, u64)> {
    let mut batches = Vec::new();
    let mut at = 0;
    while at < buf.len() {
        match decode(buf, at) {
            Some((_, payload, next)) => {
                batches.push(decode_ops(payload).ok_or_else(|| Error::Corrupt(name.into()))?);
                at = next;
            }
            None => {
                for probe in at + 1..buf.len() {
                    if let Some((durable, _, _)) = decode(buf, probe) {
                        // A frame cannot vouch for what comes after it.
                        if durable > at as u64 && durable <= probe as u64 {
                            return Err(Error::Corrupt(format!("{name} at byte {at}")));
                        }
                    }
                }
                break;
            }
        }
    }
    Ok((batches, at as u64))
}

pub fn encode_ops(ops: &[Op]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    let len = |n: usize| u32::try_from(n).map_err(|_| Error::TooLarge);
    for op in ops {
        let (tag, key, value): (u8, &[u8], &[u8]) = match op {
            Op::Put(k, v) => (1, k, v),
            Op::Delete(k) => (2, k, &[]),
        };
        out.push(tag);
        out.extend_from_slice(&len(key.len())?.to_le_bytes());
        out.extend_from_slice(&len(value.len())?.to_le_bytes());
        out.extend_from_slice(key);
        out.extend_from_slice(value);
    }
    Ok(out)
}

pub fn decode_ops(buf: &[u8]) -> Option<Vec<Op>> {
    let mut ops = Vec::new();
    let mut at = 0;
    while at < buf.len() {
        let head = buf.get(at..at + 9)?;
        let klen = u32_at(head, 1) as usize;
        let vlen = u32_at(head, 5) as usize;
        let key = buf.get(at + 9..at + 9 + klen)?.to_vec();
        let value = buf.get(at + 9 + klen..at + 9 + klen + vlen)?.to_vec();
        ops.push(match head[0] {
            1 => Op::Put(key, value),
            2 => Op::Delete(key),
            _ => return None,
        });
        at += 9 + klen + vlen;
    }
    Some(ops)
}
