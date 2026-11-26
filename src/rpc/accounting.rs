//! The messages of slurmdbd's persistent connection.

use std::time::{Duration, SystemTime};

use super::jobs::{array_tasks, exit_code, minutes, nonzero, seconds, state};
use super::shares::raw_shares;
use super::steps::step_id_of;
use crate::accounting::{JobQuery, JobRecord, JobRecordFlags, StepRecord, StepUsage, TresUsage};
use crate::association::{Association, AssociationFlags};
use crate::error::{DecodeError, ReturnCode};
use crate::job::{JobBaseState, JobId, StateReason};
use crate::listing::instant;
use crate::memory::Memory;
use crate::pack::{INFINITE, NO_VAL, Pack, Unpack};
use crate::protocol::Protocol;
use crate::tres::{Tres, TresKind};
use crate::user::{Gid, Uid};

/// Slurm's `PERSIST_TYPE_DBD`.
const PERSIST_TYPE_DBD: u16 = 1;

/// Slurm's `SLURMDB_JOB_FLAG_NOTSET`, which a job condition packs to match any scheduler.
const SLURMDB_JOB_FLAG_NOTSET: u32 = 1;
const JOBCOND_FLAG_DUP: u32 = 1;
const JOBCOND_FLAG_NO_STEP: u32 = 1 << 1;
/// Without this, slurmdbd clips each job's start and end to the query's window.
const JOBCOND_FLAG_NO_TRUNC: u32 = 1 << 2;

/// The body of `SLURM_PERSIST_INIT`, as `slurm_persist_pack_init_req_msg` writes it. A client
/// listens on no port.
pub(crate) fn init(cluster: Option<&str>, protocol: Protocol) -> Vec<u8> {
    let mut body = Pack::default();
    body.u16(protocol.number())
        .str(cluster)
        .u16(PERSIST_TYPE_DBD)
        .u16(0);
    body.into_bytes()
}

/// slurmdbd's verdict on a request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Verdict {
    pub(crate) code: ReturnCode,
    pub(crate) comment: Option<String>,
}

/// Decodes a `PERSIST_RC` body, as `slurm_persist_unpack_rc_msg` does.
pub(crate) fn verdict(body: &[u8]) -> Result<Verdict, DecodeError> {
    let u = &mut Unpack::new(body);
    let comment = u.str()?;
    let _flags = u.u16()?;
    let rc = u.u32()?;
    let _ret_info = u.u16()?;
    u.finish()?;
    Ok(Verdict {
        code: ReturnCode(rc),
        comment,
    })
}

/// A `slurmdb_tres_cond_t` that matches every resource, deleted ones included. Old jobs can hold a
/// resource that was deleted since.
pub(crate) fn tres_request(_protocol: Protocol) -> Vec<u8> {
    let mut body = Pack::default();
    body.u64(0)
        .u32(NO_VAL)
        .u32(NO_VAL)
        .u32(NO_VAL)
        .u32(NO_VAL)
        .u16(1);
    body.into_bytes()
}

/// What a reply that lists records decodes to: the records and slurmdbd's return code.
pub(crate) type Listed<T> = Result<(Vec<T>, ReturnCode), DecodeError>;

/// Decodes a `DBD_GOT_TRES` body: a list of `slurmdb_tres_rec_t` and a return code.
pub(crate) fn tres(body: &[u8], _protocol: Protocol) -> Listed<TresKind> {
    let u = &mut Unpack::new(body);
    let my_list = u.list(|u| {
        let alloc_secs = u.u64()?;
        let count = u.opt_u64()?;
        let id = u.u32()?;
        let name = u.str()?;
        let kind = u.str()?.unwrap_or_default();
        Ok(TresKind {
            id,
            kind,
            name,
            count,
            allocated_seconds: alloc_secs,
        })
    })?;
    let return_code = u.u32()?;
    u.finish()?;
    Ok((my_list, ReturnCode(return_code)))
}

/// Appends a list of strings as `_pack_list_of_str` does. An empty list goes as a null one, which
/// matches anything.
fn str_list<T: ToString>(body: &mut Pack, items: &[T]) {
    if items.is_empty() {
        body.u32(NO_VAL);
        return;
    }
    body.u32(u32::try_from(items.len()).expect("under 4 billion items"));
    for item in items {
        body.str(Some(&item.to_string()));
    }
}

fn seconds_since_epoch(time: SystemTime) -> i64 {
    time.duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |since| {
            i64::try_from(since.as_secs()).unwrap_or(i64::MAX)
        })
}

/// A `slurmdb_job_cond_t` for `query`, as `slurmdb_pack_job_cond` writes it. The window is
/// completed as `slurmdb_job_cond_def_start_end` completes sacct's: it ends at `now` unless the
/// query says when, and slurmdbd excludes the end, so an end at `now` or at the start moves one
/// second on. A query that names no cluster reads `cluster`, as sacct reads its own.
///
/// # Panics
///
/// Panics when the query names four billion values or more for one field.
pub(crate) fn jobs_request(
    query: &JobQuery,
    cluster: Option<&str>,
    now: SystemTime,
    protocol: Protocol,
) -> Vec<u8> {
    let now = seconds_since_epoch(now);
    let usage_start = query.since.map_or(0, seconds_since_epoch);
    let mut usage_end = query.until.map_or(now, seconds_since_epoch);
    if usage_end == usage_start || usage_end == now {
        usage_end += 1;
    }
    let mut flags = JOBCOND_FLAG_NO_TRUNC;
    if query.every_attempt {
        flags |= JOBCOND_FLAG_DUP;
    }
    if query.without_steps {
        flags |= JOBCOND_FLAG_NO_STEP;
    }
    let none: &[&str] = &[];

    let mut body = Pack::default();
    str_list(&mut body, &query.accounts);
    str_list(&mut body, none); // associd_list
    str_list(&mut body, cluster.as_slice());
    str_list(&mut body, none); // constraint_list
    body.u32(0); // cpus_max
    body.u32(0); // cpus_min
    body.u32(SLURMDB_JOB_FLAG_NOTSET); // db_flags
    body.u32(0); // exitcode
    body.u32(flags);
    str_list(&mut body, none); // format_list
    str_list(&mut body, none); // groupid_list
    str_list(&mut body, none); // jobname_list
    body.u32(0); // nodes_max
    body.u32(0); // nodes_min
    str_list(&mut body, &query.partitions);
    str_list(&mut body, none); // qos_list
    str_list(&mut body, none); // reason_list
    str_list(&mut body, none); // resv_list
    str_list(&mut body, none); // resvid_list
    if query.jobs.is_empty() {
        body.u32(NO_VAL);
    } else {
        body.u32(u32::try_from(query.jobs.len()).expect("under 4 billion jobs"));
        for job in &query.jobs {
            // `slurm_pack_selected_step`: the job with any step and component, then any task and
            // offset. 25.11 ends with a null bitmap of array tasks.
            super::step_id(&mut body, protocol, job.0, NO_VAL, NO_VAL);
            body.u32(NO_VAL).u32(NO_VAL);
            if protocol >= Protocol::V25_11 {
                body.u32(NO_VAL);
            }
        }
    }
    str_list(&mut body, none); // state_list
    body.u32(0); // timelimit_max
    body.u32(0); // timelimit_min
    body.time(usage_end);
    body.time(usage_start);
    body.str(None); // used_nodes
    str_list(&mut body, &query.users);
    str_list(&mut body, none); // wckey_list
    body.into_bytes()
}

/// Decodes a `DBD_GOT_JOBS` body: a list of `slurmdb_job_rec_t` and a return code.
pub(crate) fn jobs(body: &[u8], protocol: Protocol) -> Listed<JobRecord> {
    let u = &mut Unpack::new(body);
    let my_list = u.list(|u| job(u, protocol))?;
    let return_code = u.u32()?;
    u.finish()?;
    Ok((my_list, ReturnCode(return_code)))
}

/// The user who cancelled a job or step. slurmdbd sends -1 when nobody did.
fn requester(requid: u32) -> Option<Uid> {
    Some(requid).filter(|&uid| uid != INFINITE).map(Uid)
}

fn cpu_time(sec: u64, usec: u64) -> Duration {
    Duration::from_secs(sec).saturating_add(Duration::from_micros(usec))
}

/// A `slurmdb_assoc_cond_t` for every association on `cluster`, or on every cluster without one,
/// as `slurmdb_pack_assoc_cond` writes it. Each record comes with the limits it inherits and
/// without usage.
pub(crate) fn associations_request(cluster: Option<&str>, protocol: Protocol) -> Vec<u8> {
    let none: &[&str] = &[];
    let mut body = Pack::default();
    if protocol >= Protocol::V25_11 {
        body.u8(1); // the condition is not null
    }
    str_list(&mut body, none); // acct_list
    str_list(&mut body, cluster.as_slice());
    str_list(&mut body, none); // def_qos_id_list
    if protocol >= Protocol::V25_11 {
        body.u32(0); // flags, which replace the six switches below
    }
    str_list(&mut body, none); // format_list
    str_list(&mut body, none); // id_list
    if protocol < Protocol::V25_11 {
        body.u16(0); // only_defs
    }
    str_list(&mut body, none); // partition_list
    str_list(&mut body, none); // parent_acct_list
    str_list(&mut body, none); // qos_list
    body.time(0); // usage_end
    body.time(0); // usage_start
    str_list(&mut body, none); // user_list
    if protocol >= Protocol::V25_11 {
        return body.into_bytes();
    }
    body.u16(0); // with_usage
    body.u16(0); // with_deleted
    body.u16(0); // with_raw_qos
    body.u16(0); // with_sub_accts
    body.u16(0); // without_parent_info
    body.u16(0); // without_parent_limits
    body.into_bytes()
}

/// Decodes a `DBD_GOT_ASSOCS` body: a list of `slurmdb_assoc_rec_t` and a return code.
pub(crate) fn associations(body: &[u8], protocol: Protocol) -> Listed<Association> {
    let u = &mut Unpack::new(body);
    let my_list = u.list(|u| association(u, protocol))?;
    let return_code = u.u32()?;
    u.finish()?;
    Ok((my_list, ReturnCode(return_code)))
}

/// `slurmdb_unpack_accounting_rec`. The request asks for no usage, so slurmdbd sends none, and
/// what a record would hold is read past.
fn usage_record(u: &mut Unpack, protocol: Protocol) -> Result<(), DecodeError> {
    let _alloc_secs = u.u64()?;
    let _tres_alloc_secs = u.u64()?;
    let _tres_count = u.u64()?;
    let _tres_id = u.u32()?;
    let _tres_name = u.str()?;
    let _tres_type = u.str()?;
    let _id = u.u32()?;
    if protocol >= Protocol::V25_11 {
        let _id_alt = u.u32()?;
    }
    let _period_start = u.time()?;
    Ok(())
}

/// `slurmdb_unpack_assoc_rec_members`.
#[expect(clippy::similar_names, reason = "the walk keeps Slurm's field names")]
fn association(u: &mut Unpack, protocol: Protocol) -> Result<Association, DecodeError> {
    let _accounting_list = u.list(|u| usage_record(u, protocol))?;
    let acct = text(u)?;
    let cluster = text(u)?;
    let comment = text(u)?;
    let def_qos_id = u.u32()?;
    let flags = if protocol >= Protocol::V25_11 {
        u.u32()?
    } else {
        u32::from(u.u16()?)
    };
    let shares_raw = u.u32()?;
    let grp_tres_mins = text(u)?;
    let grp_tres_run_mins = text(u)?;
    let grp_tres = text(u)?;
    let grp_jobs = u.limit_u32()?;
    let grp_jobs_accrue = u.limit_u32()?;
    let grp_submit_jobs = u.limit_u32()?;
    let grp_wall = u.limit_u32()?;
    let id = u.u32()?;
    let is_def = u.u16()?;
    let lineage = text(u)?;
    let max_tres_mins_pj = text(u)?;
    let max_tres_run_mins = text(u)?;
    let max_tres_pj = text(u)?;
    let max_tres_pn = text(u)?;
    let max_jobs = u.limit_u32()?;
    let max_jobs_accrue = u.limit_u32()?;
    let min_prio_thresh = u.limit_u32()?;
    let max_submit_jobs = u.limit_u32()?;
    let max_wall_pj = u.limit_u32()?;
    let parent_acct = text(u)?;
    let parent_id = u.u32()?;
    let partition = text(u)?;
    let priority = u.u32()?;
    let qos_list = u.list(|u| Ok(u.str()?.unwrap_or_default()))?;
    let uid = u.u32()?;
    let user = text(u)?;

    let set = |value: u32| nonzero(value).filter(|&value| value < NO_VAL);
    Ok(Association {
        id,
        cluster,
        account: acct,
        user,
        user_id: set(uid).map(Uid),
        partition,
        parent_account: parent_acct,
        parent_id: set(parent_id),
        lineage,
        comment,
        is_default: is_def == 1,
        flags: AssociationFlags::from_bits_retain(flags),
        raw_shares: raw_shares(shares_raw),
        priority: Some(priority).filter(|&priority| priority < NO_VAL),
        default_qos_id: set(def_qos_id),
        qos_ids: qos_list.iter().filter_map(|id| id.parse().ok()).collect(),
        group_tres: grp_tres.map(Tres::from),
        group_tres_minutes: grp_tres_mins.map(Tres::from),
        group_tres_running_minutes: grp_tres_run_mins.map(Tres::from),
        group_jobs: grp_jobs,
        group_jobs_accruing: grp_jobs_accrue,
        group_submitted_jobs: grp_submit_jobs,
        group_wall: grp_wall.map(|limit| limit.map(minutes)),
        max_tres_per_job: max_tres_pj.map(Tres::from),
        max_tres_per_node: max_tres_pn.map(Tres::from),
        max_tres_minutes_per_job: max_tres_mins_pj.map(Tres::from),
        max_tres_running_minutes: max_tres_run_mins.map(Tres::from),
        max_jobs,
        max_jobs_accruing: max_jobs_accrue,
        max_submitted_jobs: max_submit_jobs,
        max_wall_per_job: max_wall_pj.map(|limit| limit.map(minutes)),
        min_priority_threshold: min_prio_thresh,
    })
}

/// A string, with an empty one as `None`. slurmdbd sends an unset database column as an empty
/// string, where the controller would send a null one.
fn text(u: &mut Unpack) -> Result<Option<String>, DecodeError> {
    Ok(u.str()?.filter(|text| !text.is_empty()))
}

/// `slurmdb_unpack_job_rec`.
#[expect(clippy::similar_names, reason = "the walk keeps Slurm's field names")]
fn job(u: &mut Unpack, protocol: Protocol) -> Result<JobRecord, DecodeError> {
    let account = text(u)?;
    let admin_comment = text(u)?;
    let alloc_nodes = u.u32()?;
    let array_job_id = u.u32()?;
    let array_max_tasks = u.u32()?;
    let array_task_id = u.opt_u32()?;
    let array_task_str = text(u)?;
    let associd = u.u32()?;
    let blockid = text(u)?;
    let cluster = text(u)?;
    let constraints = text(u)?;
    let container = text(u)?;
    let db_index = u.u64()?;
    let derived_ec = u.u32()?;
    let derived_es = text(u)?;
    let elapsed = u.u32()?;
    let eligible = u.opt_time()?;
    let end = u.opt_time()?;
    let env = text(u)?;
    let exitcode = u.u32()?;
    let extra = text(u)?;
    let failed_node = text(u)?;
    let flags = u.u32()?;
    let gid = u.u32()?;
    let jobid = u.u32()?;
    let jobname = text(u)?;
    let licenses = text(u)?;
    let lineage = text(u)?;
    let mcs_label = text(u)?;
    let nodes = text(u)?.unwrap_or_default();
    let het_job_id = u.u32()?;
    let het_job_offset = u.opt_u32()?;
    let partition = text(u)?;
    let priority = u.u32()?;
    let qosid = u.u32()?;
    let qos_req = if protocol >= Protocol::V25_11 {
        text(u)?
    } else {
        None
    };
    let req_cpus = u.u32()?;
    let req_mem = u.opt_u64()?;
    let requid = u.u32()?;
    let restart_cnt = if protocol >= Protocol::V25_11 {
        u.u16()?
    } else {
        0
    };
    let resv_name = text(u)?;
    let resvid = u.u32()?;
    let resv_req = if protocol >= Protocol::V25_11 {
        text(u)?
    } else {
        None
    };
    let script = text(u)?;
    let show_full = u.u32()?;
    let start = u.time()?;
    let job_state = u.u32()?;
    let state_reason_prev = u.u32()?;
    let steps = u.list(|u| step(u, protocol))?;
    let (segment_size, std_err, std_in, std_out) = if protocol >= Protocol::V25_11 {
        (u.u16()?, text(u)?, text(u)?, text(u)?)
    } else {
        (0, None, None, None)
    };
    let submit = u.opt_time()?;
    let submit_line = text(u)?;
    let suspended = u.u32()?;
    let system_comment = text(u)?;
    let sys_cpu_sec = u.u64()?;
    let sys_cpu_usec = u.u64()?;
    let timelimit = u.limit_u32()?;
    let tot_cpu_sec = u.u64()?;
    let tot_cpu_usec = u.u64()?;
    let tres_alloc_str = text(u)?;
    let tres_req_str = text(u)?;
    let uid = u.u32()?;
    let user = text(u)?;
    let user_cpu_sec = u.u64()?;
    let user_cpu_usec = u.u64()?;
    let wckey = text(u)?;
    let wckeyid = u.u32()?;
    let work_dir = text(u)?;

    // slurmdbd sends a job's own CPU times as zero. sacct adds those of its ended steps.
    let ended = |step: &&StepRecord| {
        !matches!(
            step.state.base,
            JobBaseState::Pending | JobBaseState::Running | JobBaseState::Suspended
        )
    };
    let with_steps = |job: Duration, of: fn(&StepRecord) -> Duration| {
        steps
            .iter()
            .filter(ended)
            .fold(job, |sum, step| sum.saturating_add(of(step)))
    };
    let user_cpu = with_steps(cpu_time(user_cpu_sec, user_cpu_usec), |step| step.user_cpu);
    let system_cpu = with_steps(cpu_time(sys_cpu_sec, sys_cpu_usec), |step| step.system_cpu);
    let total_cpu = with_steps(cpu_time(tot_cpu_sec, tot_cpu_usec), |step| step.total_cpu);

    Ok(JobRecord {
        id: JobId(jobid),
        db_index,
        cluster,
        name: jobname,
        account,
        association_id: associd,
        lineage,
        user_id: Uid(uid),
        user_name: user,
        group_id: Gid(gid),
        array_job_id: nonzero(array_job_id).map(JobId),
        array_task_id,
        array_tasks: array_tasks(array_task_str.as_deref()),
        array_max_tasks: nonzero(array_max_tasks),
        het_job_id: nonzero(het_job_id).map(JobId),
        het_job_offset,
        state: state(job_state),
        state_reason: StateReason(state_reason_prev),
        flags: JobRecordFlags::from_bits_retain(flags),
        exit_code: exit_code(exitcode),
        derived_exit_code: exit_code(derived_ec),
        cancelled_by: requester(requid),
        failed_node,
        submit_time: submit,
        eligible_time: eligible,
        // slurmdbd sends `NO_VAL` for a job cancelled before it ran.
        start_time: Some(start)
            .filter(|&start| start != 0 && start != i64::from(NO_VAL))
            .map(instant),
        end_time: end,
        elapsed: seconds(elapsed),
        suspended: seconds(suspended),
        time_limit: timelimit.map(|limit| limit.map(minutes)),
        user_cpu,
        system_cpu,
        total_cpu,
        partition,
        priority,
        qos_id: qosid,
        qos_requested: qos_req,
        restart_count: restart_cnt,
        reservation_requested: resv_req,
        segment_size: nonzero(segment_size),
        std_err,
        std_in,
        std_out,
        reservation: resv_name,
        reservation_id: resvid,
        wckey,
        wckey_id: wckeyid,
        nodes: nodes.into(),
        allocated_nodes: alloc_nodes,
        required_cpus: req_cpus,
        required_memory: Memory::from_wire(req_mem),
        tres_alloc: tres_alloc_str.map(Tres::from),
        tres_req: tres_req_str.map(Tres::from),
        licenses,
        constraints,
        container,
        mcs_label,
        block_id: blockid,
        work_dir,
        submit_line,
        script,
        environment: env,
        comment: derived_es,
        admin_comment,
        system_comment,
        extra,
        show_full: show_full != 0,
        steps,
    })
}

/// `slurmdb_unpack_step_rec`.
#[expect(clippy::similar_names, reason = "the walk keeps Slurm's field names")]
fn step(u: &mut Unpack, protocol: Protocol) -> Result<StepRecord, DecodeError> {
    let container = text(u)?;
    let elapsed = u.u32()?;
    let end = u.opt_time()?;
    let exitcode = u.u32()?;
    let nnodes = u.u32()?;
    let nodes = text(u)?.unwrap_or_default();
    let ntasks = u.u32()?;
    let req_cpufreq_min = u.opt_u32()?;
    let req_cpufreq_max = u.opt_u32()?;
    let req_cpufreq_gov = u.opt_u32()?;
    let requid = u.u32()?;
    let stats = usage(u, protocol)?;
    let start = u.opt_time()?;
    let step_state = u.u16()?;
    let sluid = if protocol >= Protocol::V25_11 {
        u.u64()?
    } else {
        0
    };
    let job_id = u.u32()?;
    let step_id = u.u32()?;
    let step_het_comp = u.opt_u32()?;
    let stepname = text(u)?;
    let (cwd, std_err, std_in, std_out) = if protocol >= Protocol::V25_11 {
        (text(u)?, text(u)?, text(u)?, text(u)?)
    } else {
        (None, None, None, None)
    };
    let submit_line = text(u)?;
    let suspended = u.u32()?;
    let sys_cpu_sec = u.u64()?;
    let sys_cpu_usec = u.u32()?;
    let task_dist = u.u32()?;
    let timelimit = if protocol >= Protocol::V25_11 {
        u.limit_u32()?
    } else {
        None
    };
    let tot_cpu_sec = u.u64()?;
    let tot_cpu_usec = u.u32()?;
    let tres_alloc_str = text(u)?;
    let user_cpu_sec = u.u64()?;
    let user_cpu_usec = u.u32()?;

    Ok(StepRecord {
        job_id: JobId(job_id),
        sluid: nonzero(sluid),
        work_dir: cwd,
        std_err,
        std_in,
        std_out,
        time_limit: timelimit.map(|limit| limit.map(minutes)),
        id: step_id_of(step_id),
        het_component: step_het_comp,
        name: stepname,
        state: state(u32::from(step_state)),
        exit_code: exit_code(exitcode),
        cancelled_by: requester(requid),
        start_time: start,
        end_time: end,
        elapsed: seconds(elapsed),
        suspended: seconds(suspended),
        user_cpu: cpu_time(user_cpu_sec, u64::from(user_cpu_usec)),
        system_cpu: cpu_time(sys_cpu_sec, u64::from(sys_cpu_usec)),
        total_cpu: cpu_time(tot_cpu_sec, u64::from(tot_cpu_usec)),
        nodes: nodes.into(),
        node_count: nnodes,
        tasks: ntasks,
        task_distribution: task_dist,
        cpu_frequency_min: req_cpufreq_min.and_then(nonzero),
        cpu_frequency_max: req_cpufreq_max.and_then(nonzero),
        cpu_frequency_governor: req_cpufreq_gov.and_then(nonzero),
        tres_alloc: tres_alloc_str.map(Tres::from),
        usage: stats,
        container,
        submit_line,
    })
}

/// `_unpack_slurmdb_stats`.
fn usage(u: &mut Unpack, _protocol: Protocol) -> Result<StepUsage, DecodeError> {
    let act_cpufreq = u.double()?;
    let consumed_energy = u.opt_u64()?;
    let tres_usage_in = tres_usage(u)?;
    let tres_usage_out = tres_usage(u)?;
    Ok(StepUsage {
        cpu_frequency: act_cpufreq,
        consumed_energy,
        tres_in: tres_usage_in,
        tres_out: tres_usage_out,
    })
}

/// The eight lists that `_unpack_slurmdb_stats` reads for each direction.
fn tres_usage(u: &mut Unpack) -> Result<TresUsage, DecodeError> {
    let ave = text(u)?;
    let max = text(u)?;
    let max_nodeid = text(u)?;
    let max_taskid = text(u)?;
    let min = text(u)?;
    let min_nodeid = text(u)?;
    let min_taskid = text(u)?;
    let tot = text(u)?;
    Ok(TresUsage {
        average: ave.map(Tres::from),
        max: max.map(Tres::from),
        max_node: max_nodeid.map(Tres::from),
        max_task: max_taskid.map(Tres::from),
        min: min.map(Tres::from),
        min_node: min_nodeid.map(Tres::from),
        min_task: min_taskid.map(Tres::from),
        total: tot.map(Tres::from),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const FIXTURE: &[u8] = include_bytes!("../../tests/fixtures/23.11/accounting-tres.bin");
    const FIXTURE_25_11: &[u8] = include_bytes!("../../tests/fixtures/25.11/accounting-tres.bin");

    #[test]
    fn decodes_the_private_clusters_tres() {
        insta::assert_debug_snapshot!(tres(FIXTURE, Protocol::V23_11).unwrap());
        insta::assert_debug_snapshot!(
            "accounting_tres_25_11",
            tres(FIXTURE_25_11, Protocol::V25_11).unwrap()
        );
    }

    #[test]
    fn a_cut_reply_fails_without_panicking() {
        for (fixture, protocol) in [
            (FIXTURE, Protocol::V23_11),
            (FIXTURE_25_11, Protocol::V25_11),
        ] {
            for len in 0..fixture.len() {
                assert!(tres(&fixture[..len], protocol).is_err(), "{len}");
            }
        }
    }

    const JOBS: &[u8] = include_bytes!("../../tests/fixtures/23.11/accounting-jobs.bin");
    const JOBS_25_11: &[u8] = include_bytes!("../../tests/fixtures/25.11/accounting-jobs.bin");

    #[test]
    fn decodes_the_private_clusters_accounting_jobs() {
        insta::assert_debug_snapshot!(jobs(JOBS, Protocol::V23_11).unwrap());
        insta::assert_debug_snapshot!(
            "accounting_jobs_25_11",
            jobs(JOBS_25_11, Protocol::V25_11).unwrap()
        );
    }

    #[test]
    fn a_cut_jobs_reply_fails_without_panicking() {
        for (fixture, protocol) in [(JOBS, Protocol::V23_11), (JOBS_25_11, Protocol::V25_11)] {
            for len in 0..fixture.len() {
                assert!(jobs(&fixture[..len], protocol).is_err(), "{len}");
            }
        }
    }

    const ASSOCIATIONS: &[u8] =
        include_bytes!("../../tests/fixtures/23.11/accounting-associations.bin");
    const ASSOCIATIONS_25_11: &[u8] =
        include_bytes!("../../tests/fixtures/25.11/accounting-associations.bin");

    #[test]
    fn decodes_the_private_clusters_associations() {
        insta::assert_debug_snapshot!(associations(ASSOCIATIONS, Protocol::V23_11).unwrap());
        insta::assert_debug_snapshot!(
            "accounting_associations_25_11",
            associations(ASSOCIATIONS_25_11, Protocol::V25_11).unwrap()
        );
    }

    #[test]
    fn a_cut_associations_reply_fails_without_panicking() {
        for (fixture, protocol) in [
            (ASSOCIATIONS, Protocol::V23_11),
            (ASSOCIATIONS_25_11, Protocol::V25_11),
        ] {
            for len in 0..fixture.len() {
                let cut = associations(&fixture[..len], protocol);
                assert!(cut.is_err(), "{len}");
            }
        }
    }

    #[test]
    fn an_association_with_usage_records_decodes() {
        let (all, _) = associations(ASSOCIATIONS, Protocol::V23_11).unwrap();
        // The first record, with its null usage list replaced by a list of one.
        let mut body = Pack::default();
        body.u32(1).u32(1);
        body.u64(60).u64(0).u64(4).u32(1).str(None).str(Some("cpu"));
        body.u32(7).time(1_794_000_000);
        let rest = association_len(ASSOCIATIONS);
        body.raw(&ASSOCIATIONS[8..rest]).u32(0);
        let (with_usage, _) = associations(&body.into_bytes(), Protocol::V23_11).unwrap();
        assert_eq!(with_usage, all[..1]);
    }

    /// Where the first association of a reply ends.
    fn association_len(body: &[u8]) -> usize {
        let u = &mut Unpack::new(body);
        assert!(u.u32().unwrap() > 0);
        association(u, Protocol::V23_11).unwrap();
        u.offset()
    }

    #[test]
    fn the_associations_request_names_the_cluster_and_asks_for_no_usage() {
        let mut expected = Pack::default();
        expected.u32(NO_VAL).u32(1).str(Some("test"));
        expected.u32(NO_VAL).u32(NO_VAL).u32(NO_VAL).u16(0);
        expected.u32(NO_VAL).u32(NO_VAL).u32(NO_VAL);
        expected.time(0).time(0).u32(NO_VAL);
        expected.u16(0).u16(0).u16(0).u16(0).u16(0).u16(0);
        assert_eq!(
            associations_request(Some("test"), Protocol::V23_11),
            expected.into_bytes()
        );
    }

    fn at(seconds: u64) -> SystemTime {
        SystemTime::UNIX_EPOCH + Duration::from_secs(seconds)
    }

    /// A job condition's fields in wire order, with each list as its items.
    #[derive(Debug, PartialEq)]
    struct Condition {
        lists: Vec<Vec<String>>,
        flags: u32,
        jobs: Vec<[u32; 5]>,
        usage_end: i64,
        usage_start: i64,
    }

    /// Reads a job condition back as `slurmdb_unpack_job_cond` does.
    fn condition(body: &[u8]) -> Condition {
        let u = &mut Unpack::new(body);
        let mut lists = Vec::new();
        let mut strs = |u: &mut Unpack, count: usize| {
            for _ in 0..count {
                lists.push(u.list(|u| Ok(u.str()?.unwrap())).unwrap());
            }
        };
        strs(u, 4);
        assert_eq!((u.u32().unwrap(), u.u32().unwrap()), (0, 0), "cpus");
        assert_eq!(u.u32().unwrap(), SLURMDB_JOB_FLAG_NOTSET);
        assert_eq!(u.u32().unwrap(), 0, "exitcode");
        let flags = u.u32().unwrap();
        strs(u, 3);
        assert_eq!((u.u32().unwrap(), u.u32().unwrap()), (0, 0), "nodes");
        strs(u, 5);
        let jobs = u
            .list(|u| Ok([u.u32()?, u.u32()?, u.u32()?, u.u32()?, u.u32()?]))
            .unwrap();
        strs(u, 1);
        assert_eq!((u.u32().unwrap(), u.u32().unwrap()), (0, 0), "timelimit");
        let usage_end = u.time().unwrap();
        let usage_start = u.time().unwrap();
        assert_eq!(u.str().unwrap(), None, "used_nodes");
        strs(u, 2);
        u.finish().unwrap();
        Condition {
            lists,
            flags,
            jobs,
            usage_end,
            usage_start,
        }
    }

    #[test]
    fn a_query_packs_its_filters_and_a_window_that_ends_now() {
        let query = JobQuery::since(at(1_000))
            .account("lab")
            .user(Uid(1001))
            .partition("debug")
            .partition("long");
        let packed = condition(&jobs_request(
            &query,
            Some("test"),
            at(5_000),
            Protocol::V23_11,
        ));
        let mut lists = vec![Vec::new(); 15];
        lists[0] = vec!["lab".to_owned()];
        lists[2] = vec!["test".to_owned()];
        lists[7] = vec!["debug".to_owned(), "long".to_owned()];
        lists[13] = vec!["1001".to_owned()];
        assert_eq!(
            packed,
            Condition {
                lists,
                flags: JOBCOND_FLAG_NO_TRUNC,
                jobs: Vec::new(),
                usage_end: 5_001,
                usage_start: 1_000,
            }
        );
    }

    #[test]
    fn a_query_by_id_spans_all_time_and_an_end_is_exclusive() {
        let query = JobQuery::by_id([JobId(7)]).without_steps().every_attempt();
        let packed = condition(&jobs_request(&query, None, at(5_000), Protocol::V23_11));
        assert_eq!(packed.lists, vec![Vec::<String>::new(); 15]);
        assert_eq!(
            packed.flags,
            JOBCOND_FLAG_NO_TRUNC | JOBCOND_FLAG_DUP | JOBCOND_FLAG_NO_STEP
        );
        assert_eq!(packed.jobs, [[7, NO_VAL, NO_VAL, NO_VAL, NO_VAL]]);
        assert_eq!((packed.usage_start, packed.usage_end), (0, 5_001));

        let window = |query: &JobQuery| {
            let packed = condition(&jobs_request(query, None, at(5_000), Protocol::V23_11));
            (packed.usage_start, packed.usage_end)
        };
        let closed = JobQuery::since(at(1_000)).until(at(2_000));
        assert_eq!(window(&closed), (1_000, 2_000));
        let instant = JobQuery::since(at(1_000)).until(at(1_000));
        assert_eq!(window(&instant), (1_000, 1_001));
    }

    #[test]
    fn a_verdict_carries_slurmdbds_comment() {
        let mut body = Pack::default();
        body.str(Some("no such cluster")).u16(0).u32(1).u16(0);
        let verdict = verdict(&body.into_bytes()).unwrap();
        assert_eq!(verdict.code, ReturnCode(1));
        assert_eq!(verdict.comment.as_deref(), Some("no such cluster"));
    }
}
