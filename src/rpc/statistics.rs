//! `REQUEST_STATS_INFO` and its reply.

use std::time::Duration;

use crate::error::DecodeError;
use crate::message::MessageType;
use crate::pack::{Pack, Unpack};
use crate::protocol::Protocol;
use crate::statistics::{
    BackfillExits, BackfillStatistics, MessageStatistics, PendingRpcs, QueuedRpc,
    RpcQueueStatistics, SchedulerExits, SchedulerStatistics, Statistics, UserStatistics,
};
use crate::user::Uid;

/// Slurm's `STAT_COMMAND_GET`.
const GET: u16 = 1;

/// A request to read the counters.
pub(crate) fn request(_protocol: Protocol) -> Vec<u8> {
    let mut body = Pack::default();
    body.u16(GET);
    body.into_bytes()
}

fn microseconds(microseconds: impl Into<u64>) -> Duration {
    Duration::from_micros(microseconds.into())
}

/// A message type from a 32-bit field. One that does not fit reads as type zero.
fn message(id: u32) -> MessageType {
    MessageType(u16::try_from(id).unwrap_or(0))
}

/// Decodes a `RESPONSE_STATS_INFO` body, as `_unpack_stats_response_msg` does.
pub(crate) fn decode(body: &[u8], protocol: Protocol) -> Result<Statistics, DecodeError> {
    let u = &mut Unpack::new(body);
    let offset = u.offset();
    // Since 25.11 the counters always come.
    let parts_packed = if protocol >= Protocol::V25_11 {
        1
    } else {
        u.u32()?
    };
    if parts_packed == 0 {
        // Only the reply to a reset leaves the counters out, and this crate sends none.
        return Err(DecodeError::Unsupported {
            offset,
            what: "statistics without counters",
        });
    }
    let req_time = u.opt_time()?;
    let req_time_start = u.opt_time()?;
    let server_thread_count = u.u32()?;
    let agent_queue_size = u.u32()?;
    let agent_count = u.u32()?;
    let agent_thread_count = u.u32()?;
    let dbd_agent_queue_size = u.u32()?;
    let gettimeofday_latency = u.u32()?;
    let jobs_submitted = u.u32()?;
    let jobs_started = u.u32()?;
    let jobs_completed = u.u32()?;
    let jobs_canceled = u.u32()?;
    let jobs_failed = u.u32()?;
    let jobs_pending = u.u32()?;
    let jobs_running = u.u32()?;
    let job_states_ts = u.opt_time()?;
    let schedule_cycle_max = u.u32()?;
    let schedule_cycle_last = u.u32()?;
    let schedule_cycle_sum = if protocol >= Protocol::V25_11 {
        u.u64()?
    } else {
        u64::from(u.u32()?)
    };
    let schedule_cycle_counter = u.u32()?;
    let schedule_cycle_depth = u.u32()?;
    let schedule_exit = u.u32_array()?;
    let schedule_queue_len = u.u32()?;
    let bf_backfilled_jobs = u.u32()?;
    let bf_last_backfilled_jobs = u.u32()?;
    let bf_cycle_counter = u.u32()?;
    let bf_cycle_sum = u.u64()?;
    let bf_cycle_last = u.u32()?;
    let bf_last_depth = u.u32()?;
    let bf_last_depth_try = u.u32()?;
    let bf_queue_len = u.u32()?;
    let bf_cycle_max = u.u32()?;
    let bf_when_last_cycle = u.opt_time()?;
    let bf_depth_sum = u.u32()?;
    let bf_depth_try_sum = u.u32()?;
    let bf_queue_len_sum = u.u32()?;
    let bf_table_size = u.u32()?;
    let bf_table_size_sum = u.u32()?;
    let bf_active = u.u32()?;
    let bf_backfilled_het_jobs = u.u32()?;
    let bf_exit = u.u32_array()?;
    let _rpc_type_size = u.u32()?;
    let rpc_type_id = u.u16_array()?;
    let rpc_type_cnt = u.u32_array()?;
    let rpc_type_time = u.u64_array()?;
    let rpc_queue_enabled = protocol >= Protocol::V25_11 && u.u8()? != 0;
    let queues = if rpc_queue_enabled {
        let rpc_type_queued = u.u16_array()?;
        let rpc_type_dropped = u.u64_array()?;
        let rpc_type_cycle_last = u.u16_array()?;
        let rpc_type_cycle_max = u.u16_array()?;
        rpc_type_queued
            .into_iter()
            .zip(rpc_type_dropped)
            .zip(rpc_type_cycle_last)
            .zip(rpc_type_cycle_max)
            .map(
                |(((queued, dropped), cycle_last), cycle_max)| RpcQueueStatistics {
                    queued,
                    dropped,
                    cycle_last,
                    cycle_max,
                },
            )
            .collect()
    } else {
        Vec::new()
    };
    let mut queues = queues.into_iter();
    let _rpc_user_size = u.u32()?;
    let rpc_user_id = u.u32_array()?;
    let rpc_user_cnt = u.u32_array()?;
    let rpc_user_time = u.u64_array()?;
    let rpc_queue_type_id = u.u32_array()?;
    let rpc_queue_count = u.u32_array()?;
    let rpc_dump_types = u.u32_array()?;
    let rpc_dump_hostlist = u.str_array()?;
    u.finish()?;

    let exit = |exits: &[u32], reason: usize| exits.get(reason).copied().unwrap_or(0);
    Ok(Statistics {
        taken: req_time,
        since: req_time_start,
        server_threads: server_thread_count,
        agent_queue_size,
        agents: agent_count,
        agent_threads: agent_thread_count,
        dbd_agent_queue_size,
        gettimeofday_latency: microseconds(gettimeofday_latency),
        jobs_submitted,
        jobs_started,
        jobs_completed,
        jobs_canceled,
        jobs_failed,
        jobs_pending,
        jobs_running,
        job_states_time: job_states_ts,
        scheduler: SchedulerStatistics {
            cycle_max: microseconds(schedule_cycle_max),
            cycle_last: microseconds(schedule_cycle_last),
            cycle_sum: microseconds(schedule_cycle_sum),
            cycles: schedule_cycle_counter,
            depth_sum: schedule_cycle_depth,
            queue_length: schedule_queue_len,
            exits: SchedulerExits {
                end_of_queue: exit(&schedule_exit, 0),
                default_queue_depth: exit(&schedule_exit, 1),
                max_job_start: exit(&schedule_exit, 2),
                licenses: exit(&schedule_exit, 3),
                max_rpc_count: exit(&schedule_exit, 4),
                max_sched_time: exit(&schedule_exit, 5),
            },
        },
        backfill: BackfillStatistics {
            active: bf_active != 0,
            backfilled_jobs: bf_backfilled_jobs,
            last_backfilled_jobs: bf_last_backfilled_jobs,
            backfilled_het_jobs: bf_backfilled_het_jobs,
            cycles: bf_cycle_counter,
            cycle_sum: microseconds(bf_cycle_sum),
            cycle_last: microseconds(bf_cycle_last),
            cycle_max: microseconds(bf_cycle_max),
            last_cycle: bf_when_last_cycle,
            last_depth: bf_last_depth,
            last_depth_try: bf_last_depth_try,
            depth_sum: bf_depth_sum,
            depth_try_sum: bf_depth_try_sum,
            queue_length: bf_queue_len,
            queue_length_sum: bf_queue_len_sum,
            table_size: bf_table_size,
            table_size_sum: bf_table_size_sum,
            exits: BackfillExits {
                end_of_queue: exit(&bf_exit, 0),
                max_job_start: exit(&bf_exit, 1),
                max_job_test: exit(&bf_exit, 2),
                state_changed: exit(&bf_exit, 3),
                node_space_size: exit(&bf_exit, 4),
                max_time: exit(&bf_exit, 5),
            },
        },
        rpcs_by_type: rpc_type_id
            .into_iter()
            .zip(rpc_type_cnt)
            .zip(rpc_type_time)
            .map(|((id, count), time)| MessageStatistics {
                message: MessageType(id),
                count,
                time: microseconds(time),
                queue: queues.next(),
            })
            .collect(),
        rpcs_by_user: rpc_user_id
            .into_iter()
            .zip(rpc_user_cnt)
            .zip(rpc_user_time)
            .map(|((id, count), time)| UserStatistics {
                user: Uid(id),
                count,
                time: microseconds(time),
            })
            .collect(),
        pending_rpcs: rpc_queue_type_id
            .into_iter()
            .zip(rpc_queue_count)
            .map(|(id, count)| PendingRpcs {
                message: message(id),
                count,
            })
            .collect(),
        queued_rpcs: rpc_dump_types
            .into_iter()
            .zip(rpc_dump_hostlist)
            .map(|(id, nodes)| QueuedRpc {
                message: message(id),
                nodes: nodes.into(),
            })
            .collect(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const FIXTURE: &[u8] = include_bytes!("../../tests/fixtures/23.11/statistics.bin");
    const FIXTURE_25_11: &[u8] = include_bytes!("../../tests/fixtures/25.11/statistics.bin");

    #[test]
    fn decodes_the_private_clusters_statistics() {
        insta::assert_debug_snapshot!(decode(FIXTURE, Protocol::V23_11).unwrap());
        insta::assert_debug_snapshot!(
            "statistics_25_11",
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
