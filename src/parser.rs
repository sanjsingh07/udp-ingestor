use byteorder::{BigEndian, ByteOrder};

pub struct Packet<'a> {
    pub msg_id: u32,
    pub timestamp: u64,
    pub payload: &'a [u8],
}

pub struct OwnedPacket {
    pub msg_id: u32,
    pub timestamp: u64,
    pub payload: Box<[u8]>,  // Boxed slice = heap allocated, single allocation
}

pub fn parse_packet_into_owned(buf: &[u8]) -> Option<OwnedPacket> {
    if buf.len() < 13 { return None; }

    let msg_id = BigEndian::read_u32(&buf[0..4]);
    let timestamp = BigEndian::read_u64(&buf[4..12]);
    let payload_len = buf[12] as usize;

    if buf.len() < 13 + payload_len {
        return None;
    }

    let payload = buf[13..13 + payload_len].to_vec().into_boxed_slice();

    Some(OwnedPacket {
        msg_id,
        timestamp,
        payload,
    })
}

pub fn parse_packet(buf: &[u8]) -> Option<Packet> {
    if buf.len() < 13 {
        return None;
    }

    let msg_id = BigEndian::read_u32(&buf[0..4]);
    let timestamp = BigEndian::read_u64(&buf[4..12]);
    let payload_len = buf[12] as usize;

    if buf.len() < 13 + payload_len {
        return None;
    }

    let payload = &buf[13..13 + payload_len];

    Some(Packet {
        msg_id,
        timestamp,
        payload,
    })
}

