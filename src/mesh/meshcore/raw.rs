//! A MeshCore packet as the radio overheard it, straight off the air.
//!
//! The companion protocol reports every packet the radio hears, whoever it was
//! for, and this is how one is laid out: a header byte with the route type and
//! what it carries, the region codes on the routes that have them, a path
//! length byte, the hash of each repeater that passed it on, and then the
//! payload — which is encrypted, and stays that way here.
//!
//! That is enough for the one thing the relay does with them: a broadcast of
//! ours coming back with a repeater's hash appended to its path is that
//! repeater saying it carried the message. See [`watch_relays`].
//!
//! The layout is the firmware's `Packet`; this reading of it is lifted from
//! meshctl, which does rather more with these.
//!
//! [`watch_relays`]: super::MeshCoreBackend::watch_relays

/// Flooded, with region codes.
const ROUTE_TRANSPORT_FLOOD: u8 = 0;
/// Sent along a path given, with region codes.
const ROUTE_TRANSPORT_DIRECT: u8 = 3;

/// A text to a channel, which is the only kind a broadcast of ours can be.
pub const PAYLOAD_GRP_TXT: u8 = 0x05;

/// A packet as heard: how it was sent, how far it has come, and what it
/// carries, still sealed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RawPacket {
    /// How it is routed, in the header's low two bits.
    pub route: u8,
    /// What it carries: [`PAYLOAD_GRP_TXT`] and a dozen others.
    pub payload_type: u8,
    /// Its path length byte: how many hops in the low bits, and in the top two
    /// the size of each hop's hash, less one.
    pub path_len: u8,
    /// The hashes of the repeaters it went through, in order.
    pub path: Vec<u8>,
    /// What it carries, encrypted. Only ever hashed here, which is what makes
    /// the same packet recognizable across the hops that repeat it.
    pub payload: Vec<u8>,
}

impl RawPacket {
    /// Read a packet as the radio logs it, or decide this is not one.
    pub fn parse(raw: &[u8]) -> Option<Self> {
        let (&header, mut rest) = raw.split_first()?;
        let route = header & 0x03;
        let payload_type = (header >> 2) & 0x0f;

        // Two of the four routes carry a pair of region codes before the path.
        if matches!(route, ROUTE_TRANSPORT_FLOOD | ROUTE_TRANSPORT_DIRECT) {
            rest = rest.get(4..)?;
        }

        let (&path_len, rest) = rest.split_first()?;
        let size = usize::from(path_len >> 6) + 1;
        // Three is the only width the firmware never writes, so a packet
        // claiming it was read wrong.
        if size == 4 {
            return None;
        }
        let path = rest.get(..usize::from(path_len & 0x3f) * size)?.to_vec();
        let payload = rest.get(path.len()..)?.to_vec();
        if payload.is_empty() {
            return None;
        }

        Some(Self {
            route,
            payload_type,
            path_len,
            path,
            payload,
        })
    }

    /// Each repeater's hash on the path, cut to the width this packet uses.
    pub fn hops(&self) -> impl Iterator<Item = &[u8]> {
        let size = usize::from(self.path_len >> 6) + 1;
        self.path.chunks(size)
    }

    /// How many repeaters have carried it.
    pub fn carried(&self) -> usize {
        usize::from(self.path_len & 0x3f)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A channel message flooded through two repeaters, each hash one byte.
    #[test]
    fn a_flooded_packet_names_what_carried_it() {
        let packet = RawPacket::parse(&[
            // Route 1 (flood), payload type 5 (a channel message).
            0x15, // Two hops, hashes of one byte each.
            0x02, 0xaa, 0xbb, // And the sealed payload.
            0xde, 0xad, 0xbe, 0xef,
        ])
        .expect("that is a packet");

        assert_eq!(packet.payload_type, PAYLOAD_GRP_TXT);
        assert_eq!(packet.carried(), 2);
        assert_eq!(
            packet.hops().collect::<Vec<_>>(),
            [[0xaa].as_slice(), [0xbb].as_slice()]
        );
        assert_eq!(packet.payload, [0xde, 0xad, 0xbe, 0xef]);
    }

    /// The width is in the path length byte, so the same two bytes of path are
    /// one hop or two depending on it.
    #[test]
    fn a_wider_hash_is_fewer_hops() {
        let packet =
            RawPacket::parse(&[0x15, 0x01 | (1 << 6), 0xaa, 0xbb, 0x01]).expect("that is a packet");

        assert_eq!(packet.carried(), 1);
        assert_eq!(packet.hops().collect::<Vec<_>>(), [[0xaa, 0xbb].as_slice()]);
    }

    /// Routes 0 and 3 put a pair of region codes in front of the path, and
    /// reading those as the path would invent repeaters.
    #[test]
    fn region_codes_are_stepped_over() {
        let packet = RawPacket::parse(&[
            0x14, // Route 0, type 5.
            0x01, 0x02, 0x03, 0x04, // The region codes.
            0x01, 0xaa, // One hop.
            0x77, // The payload.
        ])
        .expect("that is a packet");

        assert_eq!(packet.hops().collect::<Vec<_>>(), [[0xaa].as_slice()]);
        assert_eq!(packet.payload, [0x77]);
    }

    #[test]
    fn what_is_not_a_packet_is_refused() {
        // Nothing at all, a header and no more, a path that is not there, and
        // a packet whose payload was cut off entirely.
        assert_eq!(RawPacket::parse(&[]), None);
        assert_eq!(RawPacket::parse(&[0x15]), None);
        assert_eq!(RawPacket::parse(&[0x15, 0x04, 0xaa]), None);
        assert_eq!(RawPacket::parse(&[0x15, 0x01, 0xaa]), None);
        // And the hash width the firmware never writes.
        assert_eq!(
            RawPacket::parse(&[0x15, 0x01 | (3 << 6), 0, 0, 0, 0, 1]),
            None
        );
    }
}
