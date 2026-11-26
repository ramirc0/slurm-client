//! `REQUEST_JOB_INFO`, `REQUEST_JOB_INFO_SINGLE`, `REQUEST_JOB_USER_INFO` and their reply.

use std::ops::RangeInclusive;
use std::time::Duration;

use super::{SHOW_ALL, SHOW_DETAIL};
use crate::error::DecodeError;
use crate::gres::Gres;
use crate::job::{
    ExitCode, Job, JobBaseState, JobFlags, JobId, JobResources, JobShared, JobState, JobStateFlags,
    MailFlags, MultiCore, StateReason,
};
use crate::listing::{Listing, instant};
use crate::memory::Memory;
use crate::pack::{NO_VAL, Pack, Unpack};
use crate::protocol::Protocol;
use crate::tres::Tres;
use crate::user::{Gid, Uid};

const JOB_STATE_BASE: u32 = 0xff;
/// What Slurm adds to a nice value and to a site factor, so both pack as unsigned.
pub(super) const NICE_OFFSET: i64 = 0x8000_0000;
/// The flag byte that precedes multi-core data.
const HAS_MULTI_CORE: u8 = 0xff;

/// A request for every job, with the resources each holds, whatever its last update.
pub(crate) fn request(_protocol: Protocol) -> Vec<u8> {
    let mut body = Pack::default();
    // The job ID list is null.
    body.time(0).u16(SHOW_ALL | SHOW_DETAIL).u32(NO_VAL);
    body.into_bytes()
}

/// A request for one job, or for every task of one array.
pub(crate) fn single_request(job: JobId, _protocol: Protocol) -> Vec<u8> {
    let mut body = Pack::default();
    body.u32(job.0).u16(SHOW_ALL | SHOW_DETAIL);
    body.into_bytes()
}

/// A request for one user's jobs.
pub(crate) fn user_request(user: Uid, _protocol: Protocol) -> Vec<u8> {
    let mut body = Pack::default();
    body.u32(user.0).u16(SHOW_ALL | SHOW_DETAIL);
    body.into_bytes()
}

/// Decodes a `RESPONSE_JOB_INFO` body.
pub(crate) fn decode(body: &[u8], protocol: Protocol) -> Result<Listing<Job>, DecodeError> {
    let u = &mut Unpack::new(body);
    let record_count = u.u32()?;
    let last_update = u.time()?;
    let last_backfill = u.time()?;
    let mut records = u.records(record_count, |u| job(u, protocol))?;
    u.finish()?;
    // As libslurm's `_unpack_job_info_msg` marks them.
    for job in &mut records {
        let evaluated = job
            .last_sched_eval
            .is_some_and(|at| instant(last_backfill) <= at);
        if job.flags.contains(JobFlags::BACKFILL_SCHED)
            && last_backfill != 0
            && job.state.base == JobBaseState::Pending
            && evaluated
        {
            job.flags |= JobFlags::BACKFILL_LAST;
        }
    }
    Ok(Listing {
        updated: instant(last_update),
        records,
    })
}

pub(super) fn seconds(seconds: u32) -> Duration {
    Duration::from_secs(u64::from(seconds))
}

pub(super) fn minutes(minutes: u32) -> Duration {
    Duration::from_secs(u64::from(minutes) * 60)
}

pub(super) fn nonzero<T: Default + PartialEq>(value: T) -> Option<T> {
    Some(value).filter(|value| *value != T::default())
}

pub(super) fn state(job_state: u32) -> JobState {
    JobState {
        base: match job_state & JOB_STATE_BASE {
            0 => JobBaseState::Pending,
            1 => JobBaseState::Running,
            2 => JobBaseState::Suspended,
            3 => JobBaseState::Completed,
            4 => JobBaseState::Cancelled,
            5 => JobBaseState::Failed,
            6 => JobBaseState::Timeout,
            7 => JobBaseState::NodeFail,
            8 => JobBaseState::Preempted,
            9 => JobBaseState::BootFail,
            10 => JobBaseState::Deadline,
            11 => JobBaseState::OutOfMemory,
            other => JobBaseState::Other(other),
        },
        flags: JobStateFlags::from_bits_retain(job_state & !JOB_STATE_BASE),
    }
}

/// A wait status, as `WIFSIGNALED`, `WTERMSIG` and `WEXITSTATUS` read it.
pub(super) fn exit_code(status: u32) -> ExitCode {
    match (status & 0x7f) as u8 {
        0 => ExitCode::Exited(((status >> 8) & 0xff) as u8),
        signal => ExitCode::Signaled(signal),
    }
}

/// The task numbers set in the hex mask the controller sends for an array's pending tasks, as
/// ranges. Anything but a mask means no tasks.
pub(super) fn array_tasks(array_task_str: Option<&str>) -> Vec<RangeInclusive<u32>> {
    let digits = array_task_str
        .and_then(|mask| mask.strip_prefix("0x"))
        .unwrap_or_default();
    let mut ranges: Vec<RangeInclusive<u32>> = Vec::new();
    for (position, digit) in digits.bytes().rev().enumerate() {
        let Some(nibble) = char::from(digit).to_digit(16) else {
            return Vec::new();
        };
        for bit in 0..4 {
            if nibble & (1 << bit) == 0 {
                continue;
            }
            let Ok(task) = u32::try_from(position * 4 + bit) else {
                return ranges;
            };
            match ranges.last_mut() {
                Some(last) if *last.end() + 1 == task => *last = *last.start()..=task,
                _ => ranges.push(task..=task),
            }
        }
    }
    ranges
}

/// `unpack_job_resources`.
fn resources(u: &mut Unpack, _protocol: Protocol) -> Result<Option<JobResources>, DecodeError> {
    let nhosts = u.u32()?;
    if nhosts == NO_VAL {
        return Ok(None);
    }
    let ncpus = u.u32()?;
    let node_req = u.u32()?;
    let nodes = u.str()?.unwrap_or_default();
    let whole_node = u.u8()?;
    let threads_per_core = u.opt_u16()?;
    let cr_type = u.u16()?;
    let cpu_array_reps = u.u32_array()?;
    let cpu_array_value = u.u16_array()?;
    let cpus = u.u16_array()?;
    let cpus_used = u.u16_array()?;
    let memory_allocated = u.u64_array()?;
    let memory_used = u.u64_array()?;
    let sockets_per_node = u.u16_array()?;
    let cores_per_socket = u.u16_array()?;
    let sock_core_rep_count = u.u32_array()?;
    let core_bitmap = u.bitmap()?.unwrap_or_default();
    let core_bitmap_used = u.bitmap()?.unwrap_or_default();
    Ok(Some(JobResources {
        node_count: nhosts,
        cpu_count: ncpus,
        node_req,
        nodes: nodes.into(),
        whole_node,
        threads_per_core,
        select_type: cr_type,
        cpu_array_reps,
        cpu_array_value,
        cpus,
        cpus_used,
        memory_allocated,
        memory_used,
        sockets_per_node,
        cores_per_socket,
        socket_core_reps: sock_core_rep_count,
        cores: core_bitmap,
        cores_used: core_bitmap_used,
    }))
}

/// `unpack_multi_core_data`.
fn multi_core(u: &mut Unpack) -> Result<Option<MultiCore>, DecodeError> {
    if u.u8()? != HAS_MULTI_CORE {
        return Ok(None);
    }
    let set = |value: u16| nonzero(value).filter(|&value| value < 0xfffe);
    Ok(Some(MultiCore {
        boards_per_node: set(u.u16()?),
        sockets_per_board: set(u.u16()?),
        sockets_per_node: set(u.u16()?),
        cores_per_socket: set(u.u16()?),
        threads_per_core: set(u.u16()?),
        tasks_per_board: set(u.u16()?),
        tasks_per_socket: set(u.u16()?),
        tasks_per_core: set(u.u16()?),
        plane_size: set(u.u16()?),
    }))
}

/// `_unpack_job_info_members`.
fn job(u: &mut Unpack, protocol: Protocol) -> Result<Job, DecodeError> {
    let array_job_id = u.u32()?;
    let array_task_id = u.opt_u32()?;
    let array_task_str = u.str()?;
    let array_max_tasks = u.u32()?;
    let assoc_id = u.u32()?;
    let _container = u.str()?;
    let container_id = u.str()?;
    let delay_boot = u.u32()?;
    let failed_node = u.str()?;
    let job_id = u.u32()?;
    let user_id = u.u32()?;
    let group_id = u.u32()?;
    let het_job_id = u.u32()?;
    let het_job_id_set = u.str()?;
    let het_job_offset = u.u32()?;
    let profile = u.u32()?;
    let job_state = u.u32()?;
    let batch_flag = u.u16()?;
    let state_reason = u.u32()?;
    let power_flags = u.u8()?;
    let reboot = u.u8()?;
    let restart_cnt = u.u16()?;
    let show_flags = u.u16()?;
    let deadline = u.opt_time()?;
    let alloc_sid = u.u32()?;
    let time_limit = u.limit_u32()?;
    let time_min = u.u32()?;
    let nice = u.u32()?;
    let submit_time = u.opt_time()?;
    let eligible_time = u.opt_time()?;
    let accrue_time = u.opt_time()?;
    let start_time = u.opt_time()?;
    let end_time = u.opt_time()?;
    let suspend_time = u.opt_time()?;
    let pre_sus_time = u.time()?;
    let resize_time = u.opt_time()?;
    let last_sched_eval = u.opt_time()?;
    let preempt_time = u.opt_time()?;
    let priority = u.u32()?;
    let billable_tres = u.double()?;
    let cluster = u.str()?;
    let nodes = u.str()?.unwrap_or_default();
    let sched_nodes = u.str()?.unwrap_or_default();
    let partition = u.str()?;
    let account = u.str()?;
    let admin_comment = u.str()?;
    let site_factor = u.u32()?;
    let network = u.str()?;
    let comment = u.str()?;
    let extra = u.str()?;
    // The controller packs the container a second time here, and libslurm keeps this one.
    let container = u.str()?;
    let batch_features = u.str()?;
    let batch_host = u.str()?;
    let burst_buffer = u.str()?;
    let burst_buffer_state = u.str()?;
    let system_comment = u.str()?;
    let qos = u.str()?;
    let preemptable_time = u.opt_time()?;
    let licenses = u.str()?;
    let state_desc = u.str()?;
    let resv_name = u.str()?;
    let mcs_label = u.str()?;
    let exit_status = u.u32()?;
    let derived_ec = u.u32()?;
    let gres_total = u.str()?;
    let job_resrcs = resources(u, protocol)?;
    let gres_detail_str = u.str_array()?;
    let name = u.str()?;
    let user_name = u.str()?;
    let wckey = u.str()?;
    let req_switch = u.u32()?;
    let wait4switch = u.u32()?;
    let alloc_node = u.str()?;
    let node_inx = u.bitmap()?.unwrap_or_default();
    let features = u.str()?;
    let prefer = u.str()?;
    let cluster_features = u.str()?;
    let work_dir = u.str()?;
    let dependency = u.str()?;
    let command = u.str()?;
    let num_cpus = u.u32()?;
    let max_cpus = u.u32()?;
    let num_nodes = u.u32()?;
    let max_nodes = u.u32()?;
    let job_size_str = u.bitmap()?.unwrap_or_default();
    let requeue = u.u16()?;
    let ntasks_per_node = u.u16()?;
    let ntasks_per_tres = u.u16()?;
    let num_tasks = u.u32()?;
    let shared = u.opt_u16()?;
    let cpu_freq_min = u.opt_u32()?;
    let cpu_freq_max = u.opt_u32()?;
    let cpu_freq_gov = u.opt_u32()?;
    let cronspec = u.str()?;
    let contiguous = u.u16()?;
    let core_spec = u.opt_u16()?;
    let cpus_per_task = u.opt_u16()?;
    let pn_min_cpus = u.u16()?;
    let pn_min_memory = u.opt_u64()?;
    let pn_min_tmp_disk = u.u32()?;
    let req_nodes = u.str()?;
    let req_node_inx = u.bitmap()?.unwrap_or_default();
    let exc_nodes = u.str()?;
    let exc_node_inx = u.bitmap()?.unwrap_or_default();
    let std_err = u.str()?;
    let std_in = u.str()?;
    let std_out = u.str()?;
    let mc_ptr = multi_core(u)?;
    let bitflags = u.u64()?;
    let tres_alloc_str = u.str()?;
    let tres_req_str = u.str()?;
    let start_protocol_ver = u.u16()?;
    let fed_origin_str = u.str()?;
    let fed_siblings_active = u.u64()?;
    let fed_siblings_active_str = u.str()?;
    let fed_siblings_viable = u.u64()?;
    let fed_siblings_viable_str = u.str()?;
    let cpus_per_tres = u.str()?;
    let mem_per_tres = u.str()?;
    let tres_bind = u.str()?;
    let tres_freq = u.str()?;
    let tres_per_job = u.str()?;
    let tres_per_node = u.str()?;
    let tres_per_socket = u.str()?;
    let tres_per_task = u.str()?;
    let mail_type = u.u16()?;
    let mail_user = u.str()?;
    let selinux_context = u.str()?;

    let unset16 = |value: u16| nonzero(value).filter(|&value| value < 0xfffe);
    let unset32 = |value: u32| nonzero(value).filter(|&value| value < NO_VAL);
    Ok(Job {
        id: JobId(job_id),
        array_job_id: nonzero(array_job_id).map(JobId),
        array_task_id,
        array_tasks: array_tasks(array_task_str.as_deref()),
        array_max_tasks: nonzero(array_max_tasks),
        association_id: assoc_id,
        container,
        container_id,
        delay_boot: seconds(delay_boot),
        failed_node,
        user_id: Uid(user_id),
        group_id: Gid(group_id),
        het_job_id: nonzero(het_job_id).map(JobId),
        het_job_id_set,
        het_job_offset,
        profile,
        state: state(job_state),
        batch: batch_flag != 0,
        state_reason: StateReason(state_reason),
        power_flags,
        reboot: reboot != 0,
        restart_count: restart_cnt,
        show_flags,
        deadline,
        alloc_sid,
        time_limit: time_limit.map(|limit| limit.map(minutes)),
        time_min: nonzero(time_min).map(minutes),
        nice: i64::from(nice) - NICE_OFFSET,
        submit_time,
        eligible_time,
        accrue_time,
        start_time,
        end_time,
        suspend_time,
        pre_suspend_time: Duration::from_secs(u64::try_from(pre_sus_time).unwrap_or(0)),
        resize_time,
        last_sched_eval,
        preempt_time,
        priority,
        billable_tres: Some(billable_tres).filter(|&billed| billed < f64::from(NO_VAL)),
        cluster,
        nodes: nodes.into(),
        scheduled_nodes: sched_nodes.into(),
        partition,
        account,
        admin_comment,
        site_factor: i64::from(site_factor) - NICE_OFFSET,
        network,
        comment,
        extra,
        batch_features,
        batch_host,
        burst_buffer,
        burst_buffer_state,
        system_comment,
        qos,
        preemptable_time,
        licenses,
        state_description: state_desc,
        reservation: resv_name,
        mcs_label,
        exit_code: exit_code(exit_status),
        derived_exit_code: exit_code(derived_ec),
        gres_total: gres_total.map(Gres::from),
        resources: job_resrcs,
        gres_detail: gres_detail_str.into_iter().map(Gres::from).collect(),
        name,
        user_name,
        wckey,
        required_switches: req_switch,
        wait_for_switches: seconds(wait4switch),
        alloc_node,
        node_indices: node_inx,
        features,
        prefer,
        cluster_features,
        work_dir,
        dependency,
        command,
        cpus: num_cpus,
        max_cpus: unset32(max_cpus),
        node_count: num_nodes,
        max_nodes: unset32(max_nodes),
        job_sizes: job_size_str,
        requeue: requeue != 0,
        tasks_per_node: unset16(ntasks_per_node),
        tasks_per_tres: unset16(ntasks_per_tres),
        tasks: unset32(num_tasks),
        shared: shared.map(|shared| match shared {
            0 => JobShared::No,
            1 => JobShared::Yes,
            2 => JobShared::User,
            3 => JobShared::Mcs,
            other => JobShared::Other(other),
        }),
        cpu_frequency_min: cpu_freq_min,
        cpu_frequency_max: cpu_freq_max,
        cpu_frequency_governor: cpu_freq_gov,
        cron: cronspec,
        contiguous: contiguous != 0,
        core_spec,
        cpus_per_task,
        min_cpus_per_node: pn_min_cpus,
        min_memory: Memory::from_wire(pn_min_memory),
        min_tmp_disk_per_node: pn_min_tmp_disk,
        required_nodes: req_nodes,
        required_node_indices: req_node_inx,
        excluded_nodes: exc_nodes,
        excluded_node_indices: exc_node_inx,
        std_err,
        std_in,
        std_out,
        multi_core: mc_ptr,
        flags: JobFlags::from_bits_retain(bitflags),
        tres_alloc: tres_alloc_str.map(Tres::from),
        tres_req: tres_req_str.map(Tres::from),
        start_protocol_version: start_protocol_ver,
        fed_origin: fed_origin_str,
        fed_siblings_active,
        fed_siblings_active_names: fed_siblings_active_str,
        fed_siblings_viable,
        fed_siblings_viable_names: fed_siblings_viable_str,
        cpus_per_tres: cpus_per_tres.map(Tres::from),
        mem_per_tres: mem_per_tres.map(Tres::from),
        tres_bind,
        tres_freq,
        tres_per_job: tres_per_job.map(Tres::from),
        tres_per_node: tres_per_node.map(Tres::from),
        tres_per_socket: tres_per_socket.map(Tres::from),
        tres_per_task: tres_per_task.map(Tres::from),
        mail_type: MailFlags::from_bits_retain(mail_type),
        mail_user,
        selinux_context,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn array_masks_become_ranges_of_task_numbers() {
        assert_eq!(array_tasks(Some("0x3D")), [0..=0, 2..=5]);
        assert_eq!(array_tasks(Some("0x100")), vec![8..=8]);
        assert_eq!(array_tasks(Some("1-3")), []);
        assert_eq!(array_tasks(Some("0xZ")), []);
        assert_eq!(array_tasks(None), []);
    }

    #[test]
    fn wait_statuses_split_into_status_and_signal() {
        assert_eq!(exit_code(0), ExitCode::Exited(0));
        assert_eq!(exit_code(2 << 8), ExitCode::Exited(2));
        assert_eq!(exit_code(9), ExitCode::Signaled(9));
        assert_eq!(exit_code(0x0f35), ExitCode::Signaled(53));
    }
}

#[cfg(test)]
mod fixture_tests {
    use super::*;

    const FIXTURE: &[u8] = include_bytes!("../../tests/fixtures/23.11/jobs.bin");

    #[test]
    fn decodes_the_private_clusters_jobs() {
        insta::assert_debug_snapshot!(decode(FIXTURE, Protocol::V23_11).unwrap());
    }

    #[test]
    fn a_cut_reply_fails_without_panicking() {
        for len in 0..FIXTURE.len() {
            assert!(decode(&FIXTURE[..len], Protocol::V23_11).is_err(), "{len}");
        }
    }
}
