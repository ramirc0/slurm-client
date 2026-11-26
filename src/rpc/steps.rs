//! `REQUEST_JOB_STEP_INFO` and its reply.

use std::time::Duration;

use super::SHOW_ALL;
use super::jobs::{minutes, nonzero, state};
use crate::error::DecodeError;
use crate::job::JobId;
use crate::listing::{Listing, instant};
use crate::pack::{NO_VAL, Pack, Unpack};
use crate::protocol::Protocol;
use crate::step::{Step, StepId};
use crate::tres::Tres;
use crate::user::Uid;

/// A request for every step of every job, whatever its last update. `NO_VAL` in each part of the
/// step ID matches any.
pub(crate) fn request(protocol: Protocol) -> Vec<u8> {
    let mut body = Pack::default();
    body.time(0);
    super::step_id(&mut body, protocol, NO_VAL, NO_VAL, NO_VAL);
    body.u16(SHOW_ALL);
    body.into_bytes()
}

/// Decodes a `RESPONSE_JOB_STEP_INFO` body.
pub(crate) fn decode(body: &[u8], protocol: Protocol) -> Result<Listing<Step>, DecodeError> {
    let u = &mut Unpack::new(body);
    let job_step_count = u.u32()?;
    let last_update = u.time()?;
    let records = u.records(job_step_count, |u| step(u, protocol))?;
    // Jobs whose steps a step manager on their node holds, which this list then lacks. Asking
    // those managers is libslurm's `slurm_get_job_steps`, which this crate does not do.
    if protocol >= Protocol::V25_11 {
        let _stepmgr_jobs = u.list(|u| {
            let _sluid = u.u64()?;
            let _job_id = u.u32()?;
            let _step_id = u.u32()?;
            let _step_het_comp = u.u32()?;
            let _stepmgr = u.str()?;
            Ok(())
        })?;
    }
    u.finish()?;
    Ok(Listing {
        updated: instant(last_update),
        records,
    })
}

/// Which step a wire step ID names. Slurm keeps its last numbers for the special steps.
pub(super) fn step_id_of(step_id: u32) -> StepId {
    match step_id {
        0xffff_fffd => StepId::Pending,
        0xffff_fffc => StepId::Extern,
        0xffff_fffb => StepId::Batch,
        0xffff_fffa => StepId::Interactive,
        number => StepId::Number(number),
    }
}

/// `_unpack_job_step_info_members`.
fn step(u: &mut Unpack, protocol: Protocol) -> Result<Step, DecodeError> {
    let array_job_id = u.u32()?;
    let array_task_id = u.opt_u32()?;
    let sluid = if protocol >= Protocol::V25_11 {
        u.u64()?
    } else {
        0
    };
    let job_id = u.u32()?;
    let step_id = u.u32()?;
    let step_het_comp = u.opt_u32()?;
    let user_id = u.u32()?;
    let num_cpus = u.u32()?;
    let cpu_freq_min = u.opt_u32()?;
    let cpu_freq_max = u.opt_u32()?;
    let cpu_freq_gov = u.opt_u32()?;
    let num_tasks = u.u32()?;
    let task_dist = u.u32()?;
    let time_limit = u.limit_u32()?;
    let step_state = u.u32()?;
    let srun_pid = u.u32()?;
    let start_time = u.opt_time()?;
    let run_time = u.time()?;
    let cluster = u.str()?;
    let container = u.str()?;
    let container_id = u.str()?;
    let partition = u.str()?;
    let srun_host = u.str()?;
    let resv_ports = u.str()?;
    let nodes = u.str()?.unwrap_or_default();
    let name = u.str()?;
    let network = u.str()?;
    let node_inx = u.bitmap()?.unwrap_or_default();
    let tres_alloc_str = u.str()?;
    let start_protocol_ver = u.u16()?;
    let cpus_per_tres = u.str()?;
    let mem_per_tres = u.str()?;
    let (job_name, cwd, std_err, std_in, std_out) = if protocol >= Protocol::V25_11 {
        (u.str()?, u.str()?, u.str()?, u.str()?, u.str()?)
    } else {
        (None, None, None, None, None)
    };
    let submit_line = u.str()?;
    let tres_bind = u.str()?;
    let tres_freq = u.str()?;
    let tres_per_step = u.str()?;
    let tres_per_node = u.str()?;
    let tres_per_socket = u.str()?;
    let tres_per_task = u.str()?;

    Ok(Step {
        job_id: JobId(job_id),
        sluid: nonzero(sluid),
        job_name,
        work_dir: cwd,
        std_err,
        std_in,
        std_out,
        id: step_id_of(step_id),
        het_component: step_het_comp,
        array_job_id: nonzero(array_job_id).map(JobId),
        array_task_id,
        user_id: Uid(user_id),
        cpus: num_cpus,
        cpu_frequency_min: cpu_freq_min.and_then(nonzero),
        cpu_frequency_max: cpu_freq_max.and_then(nonzero),
        cpu_frequency_governor: cpu_freq_gov.and_then(nonzero),
        tasks: num_tasks,
        task_distribution: task_dist,
        time_limit: time_limit.map(|limit| limit.map(minutes)),
        state: state(step_state),
        srun_pid,
        srun_host,
        start_time,
        run_time: Duration::from_secs(u64::try_from(run_time).unwrap_or(0)),
        cluster,
        container,
        container_id,
        partition,
        reserved_ports: resv_ports,
        nodes: nodes.into(),
        node_indices: node_inx,
        name,
        network,
        submit_line,
        start_protocol_version: start_protocol_ver,
        tres_alloc: tres_alloc_str.map(Tres::from),
        cpus_per_tres: cpus_per_tres.map(Tres::from),
        mem_per_tres: mem_per_tres.map(Tres::from),
        tres_bind,
        tres_freq,
        tres_per_step: tres_per_step.map(Tres::from),
        tres_per_node: tres_per_node.map(Tres::from),
        tres_per_socket: tres_per_socket.map(Tres::from),
        tres_per_task: tres_per_task.map(Tres::from),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const FIXTURE: &[u8] = include_bytes!("../../tests/fixtures/23.11/steps.bin");
    const FIXTURE_25_11: &[u8] = include_bytes!("../../tests/fixtures/25.11/steps.bin");

    #[test]
    fn decodes_the_private_clusters_steps() {
        insta::assert_debug_snapshot!(decode(FIXTURE, Protocol::V23_11).unwrap());
        insta::assert_debug_snapshot!(
            "steps_25_11",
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
