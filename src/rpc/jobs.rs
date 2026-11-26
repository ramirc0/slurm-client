//! `REQUEST_JOB_INFO`, `REQUEST_JOB_INFO_SINGLE`, `REQUEST_JOB_USER_INFO` and their reply.

use std::ops::RangeInclusive;
use std::time::{Duration, SystemTime};

use super::{SHOW_ALL, SHOW_DETAIL};
use crate::error::DecodeError;
use crate::gres::Gres;
use crate::job::{
    ExitCode, Job, JobBaseState, JobFlags, JobId, JobResources, JobShared, JobState, JobStateFlags,
    MailFlags, MultiCore, StateReason,
};
use crate::limit::Limit;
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
pub(crate) fn single_request(job: JobId, protocol: Protocol) -> Vec<u8> {
    let mut body = Pack::default();
    if protocol >= Protocol::V25_11 {
        super::step_id(&mut body, protocol, job.0, NO_VAL, NO_VAL);
    } else {
        body.u32(job.0);
    }
    body.u16(SHOW_ALL | SHOW_DETAIL);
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
fn resources(u: &mut Unpack, protocol: Protocol) -> Result<Option<JobResources>, DecodeError> {
    let nhosts = u.u32()?;
    if nhosts == NO_VAL {
        return Ok(None);
    }
    let ncpus = u.u32()?;
    let next_step_node_inx = if protocol >= Protocol::V25_11 {
        u.opt_u32()?
    } else {
        None
    };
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
    let node_bitmap = if protocol >= Protocol::V25_11 {
        u.bitmap()?.unwrap_or_default()
    } else {
        Vec::new()
    };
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
        next_step_node_index: next_step_node_inx,
        node_indices: node_bitmap,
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

/// The fields of `job_info_t` as a walk reads them, under their C names. The two anchors pack them
/// in different orders, so each has its own walk, and both fill this.
struct Wire {
    array_job_id: u32,
    array_task_id: Option<u32>,
    array_task_str: Option<String>,
    array_max_tasks: u32,
    assoc_id: u32,
    container_id: Option<String>,
    delay_boot: u32,
    failed_node: Option<String>,
    job_id: u32,
    user_id: u32,
    group_id: u32,
    het_job_id: u32,
    het_job_id_set: Option<String>,
    het_job_offset: u32,
    profile: u32,
    job_state: u32,
    batch_flag: u16,
    state_reason: u32,
    power_flags: u8,
    reboot: u8,
    restart_cnt: u16,
    show_flags: u16,
    deadline: Option<SystemTime>,
    alloc_sid: u32,
    time_limit: Option<Limit<u32>>,
    time_min: u32,
    nice: u32,
    submit_time: Option<SystemTime>,
    eligible_time: Option<SystemTime>,
    accrue_time: Option<SystemTime>,
    start_time: Option<SystemTime>,
    end_time: Option<SystemTime>,
    suspend_time: Option<SystemTime>,
    pre_sus_time: i64,
    resize_time: Option<SystemTime>,
    last_sched_eval: Option<SystemTime>,
    preempt_time: Option<SystemTime>,
    priority: u32,
    billable_tres: f64,
    cluster: Option<String>,
    nodes: String,
    sched_nodes: String,
    partition: Option<String>,
    account: Option<String>,
    admin_comment: Option<String>,
    site_factor: u32,
    network: Option<String>,
    comment: Option<String>,
    extra: Option<String>,
    container: Option<String>,
    batch_features: Option<String>,
    batch_host: Option<String>,
    burst_buffer: Option<String>,
    burst_buffer_state: Option<String>,
    system_comment: Option<String>,
    qos: Option<String>,
    preemptable_time: Option<SystemTime>,
    licenses: Option<String>,
    state_desc: Option<String>,
    resv_name: Option<String>,
    mcs_label: Option<String>,
    exit_status: u32,
    derived_ec: u32,
    gres_total: Option<String>,
    job_resrcs: Option<JobResources>,
    gres_detail_str: Vec<String>,
    name: Option<String>,
    user_name: Option<String>,
    wckey: Option<String>,
    req_switch: u32,
    wait4switch: u32,
    alloc_node: Option<String>,
    node_inx: Vec<u32>,
    features: Option<String>,
    prefer: Option<String>,
    cluster_features: Option<String>,
    work_dir: Option<String>,
    dependency: Option<String>,
    command: Option<String>,
    num_cpus: u32,
    max_cpus: u32,
    num_nodes: u32,
    max_nodes: u32,
    job_size_str: Vec<u32>,
    requeue: u16,
    ntasks_per_node: u16,
    ntasks_per_tres: u16,
    num_tasks: u32,
    shared: Option<u16>,
    cpu_freq_min: Option<u32>,
    cpu_freq_max: Option<u32>,
    cpu_freq_gov: Option<u32>,
    cronspec: Option<String>,
    contiguous: u16,
    core_spec: Option<u16>,
    cpus_per_task: Option<u16>,
    pn_min_cpus: u16,
    pn_min_memory: Option<u64>,
    pn_min_tmp_disk: u32,
    req_nodes: Option<String>,
    req_node_inx: Vec<u32>,
    exc_nodes: Option<String>,
    exc_node_inx: Vec<u32>,
    std_err: Option<String>,
    std_in: Option<String>,
    std_out: Option<String>,
    mc_ptr: Option<MultiCore>,
    bitflags: u64,
    tres_alloc_str: Option<String>,
    tres_req_str: Option<String>,
    start_protocol_ver: u16,
    fed_origin_str: Option<String>,
    fed_siblings_active: u64,
    fed_siblings_active_str: Option<String>,
    fed_siblings_viable: u64,
    fed_siblings_viable_str: Option<String>,
    cpus_per_tres: Option<String>,
    mem_per_tres: Option<String>,
    tres_bind: Option<String>,
    tres_freq: Option<String>,
    tres_per_job: Option<String>,
    tres_per_node: Option<String>,
    tres_per_socket: Option<String>,
    tres_per_task: Option<String>,
    mail_type: u16,
    mail_user: Option<String>,
    selinux_context: Option<String>,
    sluid: u64,
    licenses_allocated: Option<String>,
    resv_ports: Option<String>,
    priority_array: Vec<u32>,
    priority_array_names: Option<String>,
    segment_size: u16,
    submit_line: Option<String>,
    oom_kill_step: Option<u16>,
}

/// The 23.11 arm of `_unpack_job_info_members`.
fn walk_23_11(u: &mut Unpack, protocol: Protocol) -> Result<Wire, DecodeError> {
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

    Ok(Wire {
        array_job_id,
        array_task_id,
        array_task_str,
        array_max_tasks,
        assoc_id,
        container_id,
        delay_boot,
        failed_node,
        job_id,
        user_id,
        group_id,
        het_job_id,
        het_job_id_set,
        het_job_offset,
        profile,
        job_state,
        batch_flag,
        state_reason,
        power_flags,
        reboot,
        restart_cnt,
        show_flags,
        deadline,
        alloc_sid,
        time_limit,
        time_min,
        nice,
        submit_time,
        eligible_time,
        accrue_time,
        start_time,
        end_time,
        suspend_time,
        pre_sus_time,
        resize_time,
        last_sched_eval,
        preempt_time,
        priority,
        billable_tres,
        cluster,
        nodes,
        sched_nodes,
        partition,
        account,
        admin_comment,
        site_factor,
        network,
        comment,
        extra,
        container,
        batch_features,
        batch_host,
        burst_buffer,
        burst_buffer_state,
        system_comment,
        qos,
        preemptable_time,
        licenses,
        state_desc,
        resv_name,
        mcs_label,
        exit_status,
        derived_ec,
        gres_total,
        job_resrcs,
        gres_detail_str,
        name,
        user_name,
        wckey,
        req_switch,
        wait4switch,
        alloc_node,
        node_inx,
        features,
        prefer,
        cluster_features,
        work_dir,
        dependency,
        command,
        num_cpus,
        max_cpus,
        num_nodes,
        max_nodes,
        job_size_str,
        requeue,
        ntasks_per_node,
        ntasks_per_tres,
        num_tasks,
        shared,
        cpu_freq_min,
        cpu_freq_max,
        cpu_freq_gov,
        cronspec,
        contiguous,
        core_spec,
        cpus_per_task,
        pn_min_cpus,
        pn_min_memory,
        pn_min_tmp_disk,
        req_nodes,
        req_node_inx,
        exc_nodes,
        exc_node_inx,
        std_err,
        std_in,
        std_out,
        mc_ptr,
        bitflags,
        tres_alloc_str,
        tres_req_str,
        start_protocol_ver,
        fed_origin_str,
        fed_siblings_active,
        fed_siblings_active_str,
        fed_siblings_viable,
        fed_siblings_viable_str,
        cpus_per_tres,
        mem_per_tres,
        tres_bind,
        tres_freq,
        tres_per_job,
        tres_per_node,
        tres_per_socket,
        tres_per_task,
        mail_type,
        mail_user,
        selinux_context,
        sluid: 0,
        licenses_allocated: None,
        resv_ports: None,
        priority_array: Vec::new(),
        priority_array_names: None,
        segment_size: 0,
        submit_line: None,
        oom_kill_step: None,
    })
}

/// What `job_record_pack_fed_details` packs for a job in a federation.
#[derive(Default)]
#[expect(clippy::struct_field_names, reason = "the fields keep Slurm's names")]
struct Federation {
    fed_origin_str: Option<String>,
    fed_siblings_active: u64,
    fed_siblings_active_str: Option<String>,
    fed_siblings_viable: u64,
    fed_siblings_viable_str: Option<String>,
}

/// Reads what `job_record_pack_fed_details` packs.
fn federation(u: &mut Unpack) -> Result<Federation, DecodeError> {
    let fed_origin_str = u.str()?;
    let fed_siblings_active = u.u64()?;
    let fed_siblings_active_str = u.str()?;
    let fed_siblings_viable = u.u64()?;
    let fed_siblings_viable_str = u.str()?;
    Ok(Federation {
        fed_origin_str,
        fed_siblings_active,
        fed_siblings_active_str,
        fed_siblings_viable,
        fed_siblings_viable_str,
    })
}

/// What the controller packs from a job's details, which it keeps until the job ends.
#[derive(Default)]
struct Details {
    accrue_time: Option<SystemTime>,
    eligible_time: Option<SystemTime>,
    cluster_features: Option<String>,
    cpu_freq_gov: Option<u32>,
    cpu_freq_max: Option<u32>,
    cpu_freq_min: Option<u32>,
    dependency: Option<String>,
    job_size_str: Vec<u32>,
    nice: u32,
    ntasks_per_node: u16,
    ntasks_per_tres: u16,
    requeue: u16,
    segment_size: u16,
    submit_time: Option<SystemTime>,
    work_dir: Option<String>,
    features: Option<String>,
    prefer: Option<String>,
    command: Option<String>,
    submit_line: Option<String>,
    num_cpus: u32,
    max_cpus: u32,
    num_nodes: u32,
    max_nodes: u32,
    num_tasks: u32,
    shared: Option<u16>,
    cronspec: Option<String>,
}

/// Reads what `job_record_pack_details_common` and the fields after it pack.
fn details(u: &mut Unpack) -> Result<Details, DecodeError> {
    let accrue_time = u.opt_time()?;
    let eligible_time = u.opt_time()?;
    let cluster_features = u.str()?;
    let cpu_freq_gov = u.opt_u32()?;
    let cpu_freq_max = u.opt_u32()?;
    let cpu_freq_min = u.opt_u32()?;
    let dependency = u.str()?;
    let job_size_str = u.bitmap()?.unwrap_or_default();
    let nice = u.u32()?;
    let ntasks_per_node = u.u16()?;
    let ntasks_per_tres = u.u16()?;
    let requeue = u.u16()?;
    let segment_size = u.u16()?;
    let submit_time = u.opt_time()?;
    let work_dir = u.str()?;
    let features = u.str()?;
    let prefer = u.str()?;
    let command = u.str()?;
    let submit_line = u.str()?;
    let num_cpus = u.u32()?;
    let max_cpus = u.u32()?;
    let num_nodes = u.u32()?;
    let max_nodes = u.u32()?;
    let num_tasks = u.u32()?;
    let shared = u.opt_u16()?;
    let cronspec = u.str()?;
    Ok(Details {
        accrue_time,
        eligible_time,
        cluster_features,
        cpu_freq_gov,
        cpu_freq_max,
        cpu_freq_min,
        dependency,
        job_size_str,
        nice,
        ntasks_per_node,
        ntasks_per_tres,
        requeue,
        segment_size,
        submit_time,
        work_dir,
        features,
        prefer,
        command,
        submit_line,
        num_cpus,
        max_cpus,
        num_nodes,
        max_nodes,
        num_tasks,
        shared,
        cronspec,
    })
}

/// The 25.11 arm of `_unpack_job_info_members`.
fn walk_25_11(u: &mut Unpack, protocol: Protocol) -> Result<Wire, DecodeError> {
    let sluid = u.u64()?;
    let job_id = u.u32()?;
    let _step_id = u.u32()?;
    let _step_het_comp = u.u32()?;
    let account = u.str()?;
    let admin_comment = u.str()?;
    let alloc_node = u.str()?;
    let alloc_sid = u.u32()?;
    let array_job_id = u.u32()?;
    let array_task_id = u.opt_u32()?;
    let assoc_id = u.u32()?;
    let batch_features = u.str()?;
    let batch_flag = u.u16()?;
    let batch_host = u.str()?;
    let bitflags = u.u64()?;
    let burst_buffer = u.str()?;
    let burst_buffer_state = u.str()?;
    let billable_tres = u.double()?;
    let comment = u.str()?;
    let container = u.str()?;
    let container_id = u.str()?;
    let cpus_per_tres = u.str()?;
    let deadline = u.opt_time()?;
    let delay_boot = u.u32()?;
    let derived_ec = u.u32()?;
    let exit_status = u.u32()?;
    let extra = u.str()?;
    let failed_node = u.str()?;
    let federation = if u.u8()? == 0 {
        Federation::default()
    } else {
        federation(u)?
    };
    let gres_total = u.str()?;
    let group_id = u.u32()?;
    let het_job_id = u.u32()?;
    let het_job_id_set = u.str()?;
    let het_job_offset = u.u32()?;
    let job_state = u.u32()?;
    let last_sched_eval = u.opt_time()?;
    let licenses = u.str()?;
    let licenses_allocated = u.str()?;
    let mail_type = u.u16()?;
    let mail_user = u.str()?;
    let mcs_label = u.str()?;
    let mem_per_tres = u.str()?;
    let name = u.str()?;
    let network = u.str()?;
    let preempt_time = u.opt_time()?;
    let pre_sus_time = u.time()?;
    let priority = u.u32()?;
    let profile = u.u32()?;
    let reboot = u.u8()?;
    let req_switch = u.u32()?;
    let resize_time = u.opt_time()?;
    let restart_cnt = u.u16()?;
    let resv_name = u.str()?;
    let resv_ports = u.str()?;
    let selinux_context = u.str()?;
    let site_factor = u.u32()?;
    let start_protocol_ver = u.u16()?;
    let state_desc = u.str()?;
    let state_reason = u.u32()?;
    let suspend_time = u.opt_time()?;
    let system_comment = u.str()?;
    let time_min = u.u32()?;
    let tres_bind = u.str()?;
    let tres_alloc_str = u.str()?;
    let tres_req_str = u.str()?;
    let tres_freq = u.str()?;
    let tres_per_job = u.str()?;
    let tres_per_node = u.str()?;
    let tres_per_socket = u.str()?;
    let tres_per_task = u.str()?;
    let user_id = u.u32()?;
    let user_name = u.str()?;
    let wait4switch = u.u32()?;
    let wckey = u.str()?;
    let array_task_str = u.str()?;
    let array_max_tasks = u.u32()?;
    let time_limit = u.limit_u32()?;
    let start_time = u.opt_time()?;
    let end_time = u.opt_time()?;
    let priority_array = u.u32_array()?;
    let priority_array_names = u.str()?;
    let cluster = u.str()?;
    let nodes = u.str()?.unwrap_or_default();
    let sched_nodes = u.str()?.unwrap_or_default();
    let partition = u.str()?;
    let qos = u.str()?;
    let preemptable_time = u.opt_time()?;
    let job_resrcs = resources(u, protocol)?;
    let gres_detail_str = u.str_array()?;
    let node_inx = u.bitmap()?.unwrap_or_default();
    // A job whose details the controller has dropped comes with three of them.
    let details = if u.u8()? == 0 {
        let num_cpus = u.u32()?;
        let num_nodes = u.u32()?;
        let nice = u.u32()?;
        Details {
            nice,
            num_cpus,
            num_nodes,
            ..Details::default()
        }
    } else {
        details(u)?
    };
    let contiguous = u.u16()?;
    let core_spec = u.opt_u16()?;
    let cpus_per_task = u.opt_u16()?;
    let pn_min_cpus = u.u16()?;
    let pn_min_memory = u.opt_u64()?;
    let pn_min_tmp_disk = u.u32()?;
    let oom_kill_step = u.opt_u16()?;
    let req_nodes = u.str()?;
    let req_node_inx = u.bitmap()?.unwrap_or_default();
    let exc_nodes = u.str()?;
    let exc_node_inx = u.bitmap()?.unwrap_or_default();
    let std_err = u.str()?;
    let std_in = u.str()?;
    let std_out = u.str()?;
    let mc_ptr = multi_core(u)?;

    Ok(Wire {
        array_job_id,
        array_task_id,
        array_task_str,
        array_max_tasks,
        assoc_id,
        container_id,
        delay_boot,
        failed_node,
        job_id,
        user_id,
        group_id,
        het_job_id,
        het_job_id_set,
        het_job_offset,
        profile,
        job_state,
        batch_flag,
        state_reason,
        power_flags: 0,
        reboot,
        restart_cnt,
        show_flags: 0,
        deadline,
        alloc_sid,
        time_limit,
        time_min,
        nice: details.nice,
        submit_time: details.submit_time,
        eligible_time: details.eligible_time,
        accrue_time: details.accrue_time,
        start_time,
        end_time,
        suspend_time,
        pre_sus_time,
        resize_time,
        last_sched_eval,
        preempt_time,
        priority,
        billable_tres,
        cluster,
        nodes,
        sched_nodes,
        partition,
        account,
        admin_comment,
        site_factor,
        network,
        comment,
        extra,
        container,
        batch_features,
        batch_host,
        burst_buffer,
        burst_buffer_state,
        system_comment,
        qos,
        preemptable_time,
        licenses,
        state_desc,
        resv_name,
        mcs_label,
        exit_status,
        derived_ec,
        gres_total,
        job_resrcs,
        gres_detail_str,
        name,
        user_name,
        wckey,
        req_switch,
        wait4switch,
        alloc_node,
        node_inx,
        features: details.features,
        prefer: details.prefer,
        cluster_features: details.cluster_features,
        work_dir: details.work_dir,
        dependency: details.dependency,
        command: details.command,
        num_cpus: details.num_cpus,
        max_cpus: details.max_cpus,
        num_nodes: details.num_nodes,
        max_nodes: details.max_nodes,
        job_size_str: details.job_size_str,
        requeue: details.requeue,
        ntasks_per_node: details.ntasks_per_node,
        ntasks_per_tres: details.ntasks_per_tres,
        num_tasks: details.num_tasks,
        shared: details.shared,
        cpu_freq_min: details.cpu_freq_min,
        cpu_freq_max: details.cpu_freq_max,
        cpu_freq_gov: details.cpu_freq_gov,
        cronspec: details.cronspec,
        contiguous,
        core_spec,
        cpus_per_task,
        pn_min_cpus,
        pn_min_memory,
        pn_min_tmp_disk,
        req_nodes,
        req_node_inx,
        exc_nodes,
        exc_node_inx,
        std_err,
        std_in,
        std_out,
        mc_ptr,
        bitflags,
        tres_alloc_str,
        tres_req_str,
        start_protocol_ver,
        fed_origin_str: federation.fed_origin_str,
        fed_siblings_active: federation.fed_siblings_active,
        fed_siblings_active_str: federation.fed_siblings_active_str,
        fed_siblings_viable: federation.fed_siblings_viable,
        fed_siblings_viable_str: federation.fed_siblings_viable_str,
        cpus_per_tres,
        mem_per_tres,
        tres_bind,
        tres_freq,
        tres_per_job,
        tres_per_node,
        tres_per_socket,
        tres_per_task,
        mail_type,
        mail_user,
        selinux_context,
        sluid,
        licenses_allocated,
        resv_ports,
        priority_array,
        priority_array_names,
        segment_size: details.segment_size,
        submit_line: details.submit_line,
        oom_kill_step,
    })
}

/// `_unpack_job_info_members`.
fn job(u: &mut Unpack, protocol: Protocol) -> Result<Job, DecodeError> {
    let wire = if protocol >= Protocol::V25_11 {
        walk_25_11(u, protocol)?
    } else {
        walk_23_11(u, protocol)?
    };
    let Wire {
        array_job_id,
        array_task_id,
        array_task_str,
        array_max_tasks,
        assoc_id,
        container_id,
        delay_boot,
        failed_node,
        job_id,
        user_id,
        group_id,
        het_job_id,
        het_job_id_set,
        het_job_offset,
        profile,
        job_state,
        batch_flag,
        state_reason,
        power_flags,
        reboot,
        restart_cnt,
        show_flags,
        deadline,
        alloc_sid,
        time_limit,
        time_min,
        nice,
        submit_time,
        eligible_time,
        accrue_time,
        start_time,
        end_time,
        suspend_time,
        pre_sus_time,
        resize_time,
        last_sched_eval,
        preempt_time,
        priority,
        billable_tres,
        cluster,
        nodes,
        sched_nodes,
        partition,
        account,
        admin_comment,
        site_factor,
        network,
        comment,
        extra,
        container,
        batch_features,
        batch_host,
        burst_buffer,
        burst_buffer_state,
        system_comment,
        qos,
        preemptable_time,
        licenses,
        state_desc,
        resv_name,
        mcs_label,
        exit_status,
        derived_ec,
        gres_total,
        job_resrcs,
        gres_detail_str,
        name,
        user_name,
        wckey,
        req_switch,
        wait4switch,
        alloc_node,
        node_inx,
        features,
        prefer,
        cluster_features,
        work_dir,
        dependency,
        command,
        num_cpus,
        max_cpus,
        num_nodes,
        max_nodes,
        job_size_str,
        requeue,
        ntasks_per_node,
        ntasks_per_tres,
        num_tasks,
        shared,
        cpu_freq_min,
        cpu_freq_max,
        cpu_freq_gov,
        cronspec,
        contiguous,
        core_spec,
        cpus_per_task,
        pn_min_cpus,
        pn_min_memory,
        pn_min_tmp_disk,
        req_nodes,
        req_node_inx,
        exc_nodes,
        exc_node_inx,
        std_err,
        std_in,
        std_out,
        mc_ptr,
        bitflags,
        tres_alloc_str,
        tres_req_str,
        start_protocol_ver,
        fed_origin_str,
        fed_siblings_active,
        fed_siblings_active_str,
        fed_siblings_viable,
        fed_siblings_viable_str,
        cpus_per_tres,
        mem_per_tres,
        tres_bind,
        tres_freq,
        tres_per_job,
        tres_per_node,
        tres_per_socket,
        tres_per_task,
        mail_type,
        mail_user,
        selinux_context,
        sluid,
        licenses_allocated,
        resv_ports,
        priority_array,
        priority_array_names,
        segment_size,
        submit_line,
        oom_kill_step,
    } = wire;

    let unset16 = |value: u16| nonzero(value).filter(|&value| value < 0xfffe);
    let unset32 = |value: u32| nonzero(value).filter(|&value| value < NO_VAL);
    Ok(Job {
        id: JobId(job_id),
        sluid: nonzero(sluid),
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
        partition_priorities: priority_array_names
            .iter()
            .flat_map(|names| names.split(','))
            .map(str::to_owned)
            .zip(priority_array)
            .collect(),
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
        licenses_allocated,
        state_description: state_desc,
        reservation: resv_name,
        reserved_ports: resv_ports,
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
        submit_line,
        segment_size: nonzero(segment_size),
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
        oom_kill_step,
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
    const FIXTURE_25_11: &[u8] = include_bytes!("../../tests/fixtures/25.11/jobs.bin");

    #[test]
    fn decodes_the_private_clusters_jobs() {
        insta::assert_debug_snapshot!(decode(FIXTURE, Protocol::V23_11).unwrap());
        insta::assert_debug_snapshot!(
            "jobs_25_11",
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
