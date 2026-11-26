//! `REQUEST_LICENSE_INFO` and its reply.

use super::SHOW_ALL;
use crate::error::DecodeError;
use crate::hostlist::Hostlist;
use crate::license::License;
use crate::listing::{Listing, instant};
use crate::pack::{Pack, Unpack};
use crate::protocol::Protocol;

/// A request for every license, whatever its last update.
pub(crate) fn request(_protocol: Protocol) -> Vec<u8> {
    let mut body = Pack::default();
    body.time(0).u16(SHOW_ALL);
    body.into_bytes()
}

/// Decodes a `RESPONSE_LICENSE_INFO` body, as `_unpack_license_info_msg` does.
pub(crate) fn decode(body: &[u8], protocol: Protocol) -> Result<Listing<License>, DecodeError> {
    let u = &mut Unpack::new(body);
    let num_lic = u.u32()?;
    let last_update = u.time()?;
    let records = u.records(num_lic, |u| {
        let name = u.str()?.unwrap_or_default();
        let total = u.u32()?;
        let in_use = u.u32()?;
        let reserved = u.u32()?;
        let remote = u.u8()?;
        let last_consumed = u.u32()?;
        let last_deficit = u.u32()?;
        let last_update = u.opt_time()?;
        let (mode, nodes) = if protocol >= Protocol::V25_11 {
            (u.u8()?, u.str()?)
        } else {
            (0, None)
        };
        Ok(License {
            name,
            total,
            in_use,
            reserved,
            // The total can drop below the count in use while the cluster runs.
            available: total.saturating_sub(in_use.saturating_add(last_deficit)),
            remote: remote != 0,
            last_consumed,
            last_deficit,
            last_update,
            hierarchy_mode: mode,
            nodes: nodes.map(Hostlist::from),
        })
    })?;
    u.finish()?;
    Ok(Listing {
        updated: instant(last_update),
        records,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const FIXTURE: &[u8] = include_bytes!("../../tests/fixtures/23.11/licenses.bin");
    const FIXTURE_25_11: &[u8] = include_bytes!("../../tests/fixtures/25.11/licenses.bin");

    #[test]
    fn decodes_the_private_clusters_licenses() {
        insta::assert_debug_snapshot!(decode(FIXTURE, Protocol::V23_11).unwrap());
        insta::assert_debug_snapshot!(
            "licenses_25_11",
            decode(FIXTURE_25_11, Protocol::V25_11).unwrap()
        );
    }

    #[test]
    fn a_cut_reply_fails_without_panicking() {
        for (fixture, protocol) in [
            (FIXTURE, Protocol::V23_11),
            (FIXTURE_25_11, Protocol::V25_11),
        ] {
            for len in 0..fixture.len() {
                assert!(decode(&fixture[..len], protocol).is_err(), "{len}");
            }
        }
    }
}
