//! `REQUEST_RESERVATION_INFO` and its reply.

use std::time::Duration;

use crate::error::DecodeError;
use crate::limit::Limit;
use crate::listing::{Listing, instant};
use crate::pack::{Pack, Unpack};
use crate::protocol::Protocol;
use crate::reservation::{Reservation, ReservationFlags, ReservedCores};
use crate::tres::Tres;

/// A request for every reservation, whatever its last update.
pub(crate) fn request(_protocol: Protocol) -> Vec<u8> {
    let mut body = Pack::default();
    body.time(0);
    body.into_bytes()
}

/// Decodes a `RESPONSE_RESERVATION_INFO` body.
pub(crate) fn decode(body: &[u8], protocol: Protocol) -> Result<Listing<Reservation>, DecodeError> {
    let u = &mut Unpack::new(body);
    let record_count = u.u32()?;
    let last_update = u.time()?;
    let records = u.records(record_count, |u| reservation(u, protocol))?;
    u.finish()?;
    Ok(Listing {
        updated: instant(last_update),
        records,
    })
}

/// `_unpack_reserve_info_members`.
fn reservation(u: &mut Unpack, protocol: Protocol) -> Result<Reservation, DecodeError> {
    let accounts = u.csv()?;
    let burst_buffer = u.str()?;
    let comment = u.str()?;
    let core_cnt = u.u32()?;
    let end_time = u.opt_time()?;
    let features = u.str()?;
    let flags = u.u64()?;
    let licenses = u.str()?;
    let max_start_delay = u.u32()?;
    let name = u.str()?.unwrap_or_default();
    let node_cnt = u.opt_u32()?;
    let node_list = u.str()?.unwrap_or_default();
    let partition = u.str()?;
    let purge_comp_time = u.u32()?;
    let resv_watts = if protocol >= Protocol::V25_11 {
        None
    } else {
        u.limit_u32()?
    };
    let start_time = u.opt_time()?;
    let tres_str = u.str()?;
    let users = u.csv()?;
    let groups = u.csv()?;
    let (qos, allowed_parts) = if protocol >= Protocol::V25_11 {
        (u.csv()?, u.csv()?)
    } else {
        (Vec::new(), Vec::new())
    };
    let node_inx = u.bitmap()?.unwrap_or_default();
    let core_spec_cnt = u.u32()?;
    let core_spec = u.records(core_spec_cnt, |u| {
        let node_name = u.str()?.unwrap_or_default();
        let core_id = u.str()?.unwrap_or_default();
        Ok(ReservedCores {
            node: node_name,
            cores: core_id,
        })
    })?;

    let seconds = |seconds: u32| (seconds != 0).then(|| Duration::from_secs(u64::from(seconds)));
    Ok(Reservation {
        name,
        accounts,
        users,
        groups,
        qos,
        allowed_partitions: allowed_parts,
        burst_buffer,
        comment,
        core_count: core_cnt,
        cores: core_spec,
        start_time,
        end_time,
        features,
        flags: ReservationFlags::from_bits_retain(flags),
        licenses,
        max_start_delay: seconds(max_start_delay),
        node_count: node_cnt.unwrap_or(0),
        nodes: node_list.into(),
        node_indices: node_inx,
        partition,
        purge_after: seconds(purge_comp_time),
        watts: resv_watts.filter(|&watts| watts != Limit::Finite(0)),
        tres: tres_str.map(Tres::from),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const FIXTURE: &[u8] = include_bytes!("../../tests/fixtures/23.11/reservations.bin");
    const FIXTURE_25_11: &[u8] = include_bytes!("../../tests/fixtures/25.11/reservations.bin");

    #[test]
    fn decodes_the_private_clusters_reservation() {
        insta::assert_debug_snapshot!(decode(FIXTURE, Protocol::V23_11).unwrap());
        insta::assert_debug_snapshot!(
            "reservations_25_11",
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
