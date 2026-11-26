//! `REQUEST_PARTITION_INFO` and its reply.

use std::time::Duration;

use super::SHOW_ALL;
use crate::error::DecodeError;
use crate::limit::Limit;
use crate::listing::{Listing, instant};
use crate::memory::Memory;
use crate::pack::{Pack, Unpack};
use crate::partition::{
    JobDefault, Oversubscribe, Partition, PartitionFlags, PartitionState, PreemptMode,
};
use crate::protocol::Protocol;
use crate::tres::Tres;

/// The bit of `max_share` that forces sharing.
const SHARED_FORCE: u16 = 0x8000;
const NO_VAL16: u16 = 0xfffe;

/// A request for every partition, hidden ones included, whatever their last update.
pub(crate) fn request(_protocol: Protocol) -> Vec<u8> {
    let mut body = Pack::default();
    body.time(0).u16(SHOW_ALL);
    body.into_bytes()
}

/// Decodes a `RESPONSE_PARTITION_INFO` body.
pub(crate) fn decode(body: &[u8], protocol: Protocol) -> Result<Listing<Partition>, DecodeError> {
    let u = &mut Unpack::new(body);
    let record_count = u.u32()?;
    let last_update = u.time()?;
    let records = u.records(record_count, |u| partition(u, protocol))?;
    u.finish()?;
    Ok(Listing {
        updated: instant(last_update),
        records,
    })
}

fn minutes(limit: Limit<u32>) -> Limit<Duration> {
    limit.map(|minutes| Duration::from_secs(u64::from(minutes) * 60))
}

fn seconds(limit: Limit<u32>) -> Limit<Duration> {
    limit.map(|seconds| Duration::from_secs(u64::from(seconds)))
}

/// `job_defaults_unpack`.
pub(super) fn job_default(u: &mut Unpack) -> Result<JobDefault, DecodeError> {
    let kind = u.u16()?;
    let value = u.u64()?;
    Ok(match kind {
        1 => JobDefault::CpusPerGpu(value),
        2 => JobDefault::MemoryPerGpu(value),
        _ => JobDefault::Unknown { kind, value },
    })
}

/// `_unpack_partition_info_members`.
fn partition(u: &mut Unpack, protocol: Protocol) -> Result<Partition, DecodeError> {
    let name = u.str()?.unwrap_or_default();
    let cpu_bind = u.u32()?;
    let grace_time = u.u32()?;
    let max_time = u.limit_u32()?;
    let default_time = u.limit_u32()?;
    let max_nodes = u.limit_u32()?;
    let min_nodes = u.u32()?;
    let total_nodes = u.u32()?;
    let total_cpus = u.u32()?;
    let def_mem_per_cpu = u.opt_u64()?;
    let max_cpus_per_node = u.limit_u32()?;
    let max_cpus_per_socket = u.limit_u32()?;
    let max_mem_per_cpu = u.opt_u64()?;
    let flags = if protocol >= Protocol::V25_11 {
        u.u32()?
    } else {
        u32::from(u.u16()?)
    };
    let max_share = u.u16()?;
    let over_time_limit = u.limit_u16()?;
    let preempt_mode = u.u16()?;
    let priority_job_factor = u.u16()?;
    let priority_tier = u.u16()?;
    let state_up = u.u16()?;
    let cr_type = u.u16()?;
    let resume_timeout = u.limit_u16()?;
    let suspend_timeout = u.limit_u16()?;
    let suspend_time = u.limit_u32()?;
    let allow_accounts = u.csv()?;
    let allow_groups = u.csv()?;
    let allow_alloc_nodes = u.csv()?;
    let allow_qos = u.csv()?;
    let qos_char = u.str()?;
    let alternate = u.str()?;
    let deny_accounts = u.csv()?;
    let deny_qos = u.csv()?;
    let nodes = u.str()?.unwrap_or_default();
    let nodesets = u.csv()?;
    let node_inx = u.bitmap()?.unwrap_or_default();
    let billing_weights_str = u.str()?;
    let topology_name = if protocol >= Protocol::V25_11 {
        u.str()?
    } else {
        None
    };
    let tres_fmt_str = u.str()?;
    let job_defaults_list = u.list(job_default)?;

    let wide = |limit: Limit<u16>| limit.map(u32::from);
    Ok(Partition {
        name,
        cpu_bind,
        grace_time: Duration::from_secs(u64::from(grace_time)),
        max_time: max_time.map(minutes),
        default_time: default_time.map(minutes),
        max_nodes,
        min_nodes,
        total_nodes,
        total_cpus,
        default_memory: Memory::from_wire(def_mem_per_cpu),
        max_cpus_per_node,
        max_cpus_per_socket,
        max_memory: Memory::from_wire(max_mem_per_cpu),
        flags: PartitionFlags::from_bits_retain(flags),
        oversubscribe: match (max_share & !SHARED_FORCE, max_share & SHARED_FORCE != 0) {
            (0, _) => Oversubscribe::Exclusive,
            (jobs, true) => Oversubscribe::Force(jobs),
            (1, false) => Oversubscribe::No,
            (jobs, false) => Oversubscribe::Yes(jobs),
        },
        over_time_limit: over_time_limit.map(wide).map(minutes),
        preempt_mode: (preempt_mode != NO_VAL16)
            .then(|| PreemptMode::from_bits_retain(preempt_mode)),
        priority_job_factor,
        priority_tier,
        state: match state_up {
            3 => PartitionState::Up,
            1 => PartitionState::Down,
            2 => PartitionState::Drain,
            0 => PartitionState::Inactive,
            other => PartitionState::Unknown(other),
        },
        select_type: cr_type,
        resume_timeout: resume_timeout.map(wide).map(seconds),
        suspend_timeout: suspend_timeout.map(wide).map(seconds),
        suspend_time: suspend_time.map(seconds),
        allow_accounts,
        allow_groups,
        allow_alloc_nodes,
        allow_qos,
        qos: qos_char,
        alternate,
        deny_accounts,
        deny_qos,
        nodes: nodes.into(),
        nodesets,
        node_indices: node_inx,
        billing_weights: billing_weights_str,
        topology: topology_name,
        tres: tres_fmt_str.map(Tres::from),
        job_defaults: job_defaults_list,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const FIXTURE: &[u8] = include_bytes!("../../tests/fixtures/23.11/partitions.bin");
    const FIXTURE_25_11: &[u8] = include_bytes!("../../tests/fixtures/25.11/partitions.bin");

    #[test]
    fn decodes_the_private_clusters_partitions() {
        insta::assert_debug_snapshot!(decode(FIXTURE, Protocol::V23_11).unwrap());
        insta::assert_debug_snapshot!(
            "partitions_25_11",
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
