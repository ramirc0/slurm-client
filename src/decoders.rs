//! Every decoder in one table, for the tests and the fuzz target that feed them bytes no server
//! sent.

use crate::error::DecodeError;
use crate::protocol::Protocol;
use crate::{auth, frame, rpc};

type Decoder = fn(&[u8], Protocol) -> Result<(), DecodeError>;

/// The decoder of each reply that `tests/fixtures` holds, under the fixture's name.
const RECORDED: [(&str, Decoder); 14] = [
    ("accounting-associations", |body, protocol| {
        rpc::accounting::associations(body, protocol).map(drop)
    }),
    ("accounting-jobs", |body, protocol| {
        rpc::accounting::jobs(body, protocol).map(drop)
    }),
    ("accounting-tres", |body, protocol| {
        rpc::accounting::tres(body, protocol).map(drop)
    }),
    ("configuration", |body, protocol| {
        rpc::configuration::decode(body, protocol).map(drop)
    }),
    ("jobs", |body, protocol| {
        rpc::jobs::decode(body, protocol).map(drop)
    }),
    ("licenses", |body, protocol| {
        rpc::licenses::decode(body, protocol).map(drop)
    }),
    ("nodes", |body, protocol| {
        rpc::nodes::decode(body, protocol).map(drop)
    }),
    ("partitions", |body, protocol| {
        rpc::partitions::decode(body, protocol).map(drop)
    }),
    ("priorities", |body, protocol| {
        rpc::priorities::decode(body, protocol).map(drop)
    }),
    ("reservations", |body, protocol| {
        rpc::reservations::decode(body, protocol).map(drop)
    }),
    ("shares", |body, protocol| {
        rpc::shares::decode(body, protocol).map(drop)
    }),
    ("statistics", |body, protocol| {
        rpc::statistics::decode(body, protocol).map(drop)
    }),
    ("steps", |body, protocol| {
        rpc::steps::decode(body, protocol).map(drop)
    }),
    ("submitted", |body, protocol| {
        rpc::job_description::submitted(body, protocol).map(drop)
    }),
];

/// The decoders of the replies no fixture holds.
const UNRECORDED: [Decoder; 6] = [
    |body, _| rpc::return_code(body).map(drop),
    |body, _| rpc::control::return_code_message(body).map(drop),
    |body, protocol| rpc::control::array_errors(body, protocol).map(drop),
    |body, _| rpc::accounting::verdict(body).map(drop),
    |frame, protocol| frame::reply(frame, protocol).map(drop),
    |body, _| auth::munge::credential(body).map(drop),
];

/// Runs every decoder over `bytes`, under each protocol version. A decoder may refuse the bytes.
/// It must return.
pub fn every(bytes: &[u8]) {
    for protocol in Protocol::NEWEST_FIRST {
        for (_, decode) in RECORDED {
            let _ = decode(bytes, protocol);
        }
        for decode in UNRECORDED {
            let _ = decode(bytes, protocol);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each recorded reply with the decoder and the protocol that read it.
    fn recorded() -> impl Iterator<Item = (&'static str, Decoder, Protocol, Vec<u8>)> {
        let releases = [("23.11", Protocol::V23_11), ("25.11", Protocol::V25_11)];
        RECORDED.into_iter().flat_map(move |(name, decode)| {
            releases.map(|(release, protocol)| {
                let path = format!(
                    "{}/tests/fixtures/{release}/{name}.bin",
                    env!("CARGO_MANIFEST_DIR")
                );
                (name, decode, protocol, std::fs::read(path).unwrap())
            })
        })
    }

    #[test]
    fn a_cut_reply_fails() {
        for (name, decode, protocol, reply) in recorded() {
            decode(&reply, protocol).unwrap();
            for len in 0..reply.len() {
                assert!(decode(&reply[..len], protocol).is_err(), "{name} {len}");
            }
        }
    }

    #[test]
    fn a_reply_with_any_field_overwritten_is_decoded_or_refused() {
        for (_, decode, protocol, reply) in recorded() {
            for width in [2, 4, 8] {
                // Zero, all ones as `INFINITE`, and `NO_VAL`, which ends in 0xfe.
                let mut values = [vec![0; width], vec![0xff; width], vec![0xff; width]];
                values[2][width - 1] = 0xfe;
                for at in 0..=reply.len().saturating_sub(width) {
                    for value in &values {
                        let mut changed = reply.clone();
                        changed[at..at + width].copy_from_slice(value);
                        let _ = decode(&changed, protocol);
                    }
                }
            }
        }
    }

    #[test]
    fn every_decoder_returns_on_every_recorded_reply() {
        for (_, _, _, reply) in recorded() {
            every(&reply);
        }
    }
}
