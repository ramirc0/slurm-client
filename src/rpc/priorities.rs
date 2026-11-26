//! `REQUEST_PRIORITY_FACTORS` and its reply.

use super::jobs::NICE_OFFSET;
use crate::error::DecodeError;
use crate::job::JobId;
use crate::pack::Unpack;
use crate::priority::{JobPriority, Priority, PriorityFactors, TresPriority};
use crate::protocol::Protocol;
use crate::user::Uid;

/// A request for the priority of every pending job. It has no body.
pub(crate) fn request(_protocol: Protocol) -> Vec<u8> {
    Vec::new()
}

/// Decodes a `RESPONSE_PRIORITY_FACTORS` body.
pub(crate) fn decode(body: &[u8], protocol: Protocol) -> Result<Vec<JobPriority>, DecodeError> {
    let u = &mut Unpack::new(body);
    let priority_factors_list = u.list(|u| job_priority(u, protocol))?;
    u.finish()?;
    Ok(priority_factors_list)
}

/// `_unpack_priority_factors_object`.
fn job_priority(u: &mut Unpack, protocol: Protocol) -> Result<JobPriority, DecodeError> {
    let account = u.str()?;
    let job_id = u.u32()?;
    let partition = u.str()?;
    let direct_prio = u.double()?;
    let prio_factors = if direct_prio == 0.0 {
        Priority::Weighed(factors(u, protocol)?)
    } else {
        Priority::Fixed(direct_prio)
    };
    let qos = u.str()?;
    let user_id = u.u32()?;

    Ok(JobPriority {
        job_id: JobId(job_id),
        user_id: Uid(user_id),
        account,
        partition,
        qos,
        priority: prio_factors,
    })
}

/// `_unpack_priority_factors`.
#[expect(clippy::similar_names, reason = "the walk keeps Slurm's field names")]
fn factors(u: &mut Unpack, _protocol: Protocol) -> Result<PriorityFactors, DecodeError> {
    let priority_age = u.double()?;
    let priority_assoc = u.double()?;
    let priority_fs = u.double()?;
    let priority_js = u.double()?;
    let priority_part = u.double()?;
    let priority_qos = u.double()?;
    let priority_site = u.u32()?;
    let priority_tres = u.double_array()?;
    let tres_names = u.str_array()?;
    let tres_weights = u.double_array()?;
    let nice = u.u32()?;

    Ok(PriorityFactors {
        age: priority_age,
        association: priority_assoc,
        fair_share: priority_fs,
        job_size: priority_js,
        partition: priority_part,
        qos: priority_qos,
        site: i64::from(priority_site) - NICE_OFFSET,
        nice: i64::from(nice) - NICE_OFFSET,
        tres: tres_names
            .into_iter()
            .zip(priority_tres)
            .zip(tres_weights)
            .map(|((name, priority), weight)| TresPriority {
                name,
                priority,
                weight,
            })
            .collect(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const FIXTURE: &[u8] = include_bytes!("../../tests/fixtures/23.11/priorities.bin");
    const FIXTURE_25_11: &[u8] = include_bytes!("../../tests/fixtures/25.11/priorities.bin");

    #[test]
    fn decodes_the_private_clusters_priorities() {
        insta::assert_debug_snapshot!(decode(FIXTURE, Protocol::V23_11).unwrap());
        insta::assert_debug_snapshot!(
            "priorities_25_11",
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
