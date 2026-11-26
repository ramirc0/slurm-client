//! The bytes of the SACK socket protocol, as libslurm's `sack_create` speaks it. slurmd or sackd
//! answers on it at sites that sign requests with a shared key (`auth/slurm`).

use std::path::PathBuf;

use crate::pack::Pack;
use crate::protocol::Protocol;

/// Slurm's number for `auth/slurm`.
pub(crate) const PLUGIN: u32 = 103;

/// The sockets libslurm tries, in order, after `$SLURM_SACK_SOCKET`.
const SOCKETS: [&str; 3] = [
    "/run/slurm/sack.socket",
    "/run/slurmctld/sack.socket",
    "/run/slurmdbd/sack.socket",
];

const CREATE: u32 = 64_001;
const ANY: u32 = u32::MAX;

/// The first SACK socket that exists: `$SLURM_SACK_SOCKET` or one of libslurm's paths. When none
/// exists, the first path libslurm would try.
pub(crate) fn socket() -> PathBuf {
    let candidates = || {
        std::env::var_os("SLURM_SACK_SOCKET")
            .map(PathBuf::from)
            .into_iter()
            .chain(SOCKETS.iter().map(PathBuf::from))
    };
    candidates()
        .find(|path| path.exists())
        .or_else(|| candidates().next())
        .expect("SOCKETS is not empty")
}

/// A request for a token that any UID may verify, carrying `payload`. The reply is a 32-bit length
/// and the token.
pub(crate) fn request(protocol: Protocol, payload: &[u8]) -> Vec<u8> {
    let mut rest = Pack::default();
    rest.u32(CREATE).u32(ANY).mem(payload);
    let rest = rest.into_bytes();
    let mut request = Pack::default();
    // The length counts its own four bytes.
    request
        .u16(protocol.number())
        .u32(u32::try_from(rest.len() + 4).expect("a small request"))
        .raw(&rest);
    request.into_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_length_counts_itself() {
        let request = request(Protocol::V23_11, b"abc");
        assert_eq!(request[..2], [0x28, 0]);
        assert_eq!(request[2..6], [0, 0, 0, 19]);
        assert_eq!(request.len(), 2 + 19);
    }
}
