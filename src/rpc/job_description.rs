//! `REQUEST_UPDATE_JOB`, whose body is a `job_desc_msg_t`, as `_pack_job_desc_msg` writes it.

use std::time::{Duration, SystemTime};

use super::jobs::NICE_OFFSET;
use crate::limit::Limit;
use crate::listing::seconds_since_epoch;
use crate::pack::{NO_VAL, Pack};
use crate::protocol::Protocol;

/// Slurm's `SLURM_AUTH_NOBODY`, the user and group of a request that names neither.
const NOBODY: u32 = 99;
/// Slurm's `NO_VAL8`.
const NO_VAL8: u8 = 0xfe;

const USE_DEFAULT_ACCT: u64 = 1 << 25;
const USE_DEFAULT_PART: u64 = 1 << 26;
const USE_DEFAULT_QOS: u64 = 1 << 27;
const USE_DEFAULT_WCKEY: u64 = 1 << 28;

/// The fields of a `job_desc_msg_t` that this crate sets, under their C names. Every other field
/// goes out as `slurm_init_job_desc_msg` leaves it, which tells the controller to keep what the job
/// has.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct JobDescription {
    /// The job the request is about, as scontrol names jobs.
    pub(crate) job_id_str: Option<String>,
    pub(crate) name: Option<String>,
    /// The kind of hold, as one of Slurm's `ALLOC_SID_*_HOLD` values.
    pub(crate) alloc_sid: Option<u32>,
    pub(crate) partition: Option<String>,
    /// Zero holds the job and unlimited releases it.
    pub(crate) priority: Option<Limit<u32>>,
    pub(crate) account: Option<String>,
    pub(crate) comment: Option<String>,
    pub(crate) nice: Option<i32>,
    pub(crate) qos: Option<String>,
    pub(crate) time_limit: Option<Limit<Duration>>,
    pub(crate) begin_time: Option<SystemTime>,
}

/// Packs a job description.
///
/// # Panics
///
/// Panics when a string is 4 GiB or longer.
pub(crate) fn encode(job: &JobDescription, protocol: Protocol) -> Vec<u8> {
    let v25_11 = protocol >= Protocol::V25_11;
    // `_pack_job_desc_msg` sets these itself, for each choice the request leaves to the controller.
    let mut bitflags = USE_DEFAULT_WCKEY;
    if job.account.is_none() {
        bitflags |= USE_DEFAULT_ACCT;
    }
    if job.partition.is_none() {
        bitflags |= USE_DEFAULT_PART;
    }
    if job.qos.is_none() {
        bitflags |= USE_DEFAULT_QOS;
    }
    let nice = job
        .nice
        .map(|nice| u32::try_from(NICE_OFFSET + i64::from(nice)).expect("an i32 past the offset"));
    let time_limit = job
        .time_limit
        .map(|limit| limit.map(|limit| u32::try_from(limit.as_secs() / 60).unwrap_or(NO_VAL - 1)));

    let mut b = Pack::default();
    if v25_11 {
        super::step_id(&mut b, protocol, NO_VAL, NO_VAL, NO_VAL);
    }
    b.opt_u32(None); // site_factor
    b.str(None); // batch_features
    b.str(None); // cluster_features
    b.str(None); // clusters
    b.opt_u16(None); // contiguous
    b.str(None); // container
    b.str(None); // container_id
    b.opt_u16(None); // core_spec
    b.opt_u32(None); // task_dist
    b.opt_u16(None); // kill_on_node_fail
    b.str(None); // features
    b.u64(0); // fed_siblings_active
    b.u64(0); // fed_siblings_viable
    if !v25_11 {
        b.opt_u32(None); // job_id
    }
    b.str(job.job_id_str.as_deref());
    b.str(job.name.as_deref());

    b.str(None); // alloc_node
    b.opt_u32(job.alloc_sid);
    b.str(None); // array_inx
    b.str(None); // burst_buffer
    b.opt_u16(None); // pn_min_cpus
    b.opt_u64(None); // pn_min_memory
    if v25_11 {
        b.u16(0); // oom_kill_step
    }
    b.opt_u32(None); // pn_min_tmp_disk
    if !v25_11 {
        b.u8(0); // power_flags
    }
    b.str(None); // prefer

    b.opt_u32(None); // cpu_freq_min
    b.opt_u32(None); // cpu_freq_max
    b.opt_u32(None); // cpu_freq_gov

    b.str(job.partition.as_deref());
    b.limit_u32(job.priority);
    b.str(None); // dependency
    b.str(job.account.as_deref());
    b.str(None); // admin_comment
    b.str(job.comment.as_deref());
    b.opt_u32(nice);
    b.u32(0); // profile
    b.str(job.qos.as_deref());
    b.str(None); // mcs_label

    b.str(None); // origin_cluster
    b.u8(0); // open_mode
    b.u8(NO_VAL8); // overcommit
    b.str(None); // acctg_freq
    b.opt_u32(None); // num_tasks

    b.str(None); // req_context
    b.str(None); // req_nodes
    b.str(None); // exc_nodes
    b.str_array(&[]); // environment
    b.str_array(&[]); // spank_job_env
    b.str(None); // script
    b.str_array(&[]); // argv

    b.str(None); // std_err
    b.str(None); // std_in
    b.str(None); // std_out
    b.str(None); // submit_line
    b.str(None); // work_dir

    b.u16(0); // immediate
    b.opt_u16(None); // reboot
    b.opt_u16(None); // requeue
    b.opt_u16(None); // shared
    b.opt_u16(None); // cpus_per_task
    b.opt_u16(None); // ntasks_per_node
    b.u16(0); // ntasks_per_board
    b.opt_u16(None); // ntasks_per_socket
    b.opt_u16(None); // ntasks_per_core
    b.opt_u16(None); // ntasks_per_tres

    b.opt_u16(None); // plane_size
    b.opt_u16(None); // cpu_bind_type
    b.opt_u16(None); // mem_bind_type
    b.str(None); // cpu_bind
    b.str(None); // mem_bind

    b.limit_u32(time_limit);
    b.opt_u32(None); // time_min
    b.opt_u32(None); // min_cpus
    b.opt_u32(None); // max_cpus
    b.opt_u32(None); // min_nodes
    b.opt_u32(None); // max_nodes
    b.str(None); // job_size_str
    b.u16(0); // boards_per_node
    b.u16(0); // sockets_per_board
    b.opt_u16(None); // sockets_per_node
    b.opt_u16(None); // cores_per_socket
    b.opt_u16(None); // threads_per_core
    b.u32(NOBODY); // user_id
    b.u32(NOBODY); // group_id

    b.u16(0); // alloc_resp_port
    if v25_11 {
        b.str(None); // alloc_tls_cert
    }
    b.str(None); // resp_host
    b.u16(0); // other_port
    if v25_11 {
        b.u16(0); // resv_port_cnt
    }
    b.str(None); // network
    b.time(job.begin_time.map_or(0, seconds_since_epoch));
    b.time(0); // end_time
    b.time(0); // deadline

    b.str(None); // licenses
    b.opt_u16(None); // mail_type
    b.str(None); // mail_user
    b.str(None); // reservation
    b.u16(0); // restart_cnt
    b.u16(0); // warn_flags
    b.u16(0); // warn_signal
    b.u16(0); // warn_time
    b.str(None); // wckey
    b.opt_u32(None); // req_switch
    b.opt_u32(None); // wait4switch

    b.opt_u16(None); // wait_all_nodes
    b.u64(bitflags);
    b.opt_u32(None); // delay_boot
    b.str(None); // extra
    b.u16(0); // x11
    b.str(None); // x11_magic_cookie
    b.str(None); // x11_target
    b.u16(0); // x11_target_port

    b.str(None); // cpus_per_tres
    b.str(None); // mem_per_tres
    b.str(None); // tres_bind
    b.str(None); // tres_freq
    b.str(None); // tres_per_job
    b.str(None); // tres_per_node
    b.str(None); // tres_per_socket
    b.str(None); // tres_per_task
    b.u8(0); // crontab_entry
    if v25_11 {
        b.u16(0); // segment_size
    }
    b.into_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The request that scontrol sent on the private cluster of each anchor.
    macro_rules! sent {
        ($name:literal) => {
            [
                (
                    Protocol::V23_11,
                    &include_bytes!(concat!(
                        "../../tests/fixtures/23.11/requests/",
                        $name,
                        ".bin"
                    ))[..],
                ),
                (
                    Protocol::V25_11,
                    &include_bytes!(concat!(
                        "../../tests/fixtures/25.11/requests/",
                        $name,
                        ".bin"
                    ))[..],
                ),
            ]
        };
    }

    /// Where two byte strings first differ, for a failure that names the field to look at.
    fn first_difference(ours: &[u8], theirs: &[u8]) -> Option<usize> {
        ours.iter()
            .zip(theirs)
            .position(|(ours, theirs)| ours != theirs)
            .or((ours.len() != theirs.len()).then_some(ours.len().min(theirs.len())))
    }

    fn job_4() -> JobDescription {
        JobDescription {
            job_id_str: Some("4".into()),
            ..JobDescription::default()
        }
    }

    #[test]
    fn a_hold_and_a_release_match_scontrols_byte_for_byte() {
        let held = JobDescription {
            priority: Some(Limit::Finite(0)),
            alloc_sid: Some(0),
            ..job_4()
        };
        for (protocol, hold) in sent!("hold") {
            let ours = encode(&held, protocol);
            assert_eq!(first_difference(&ours, hold), None, "{protocol:?}");
        }
        let released = JobDescription {
            priority: Some(Limit::Unlimited),
            ..job_4()
        };
        for (protocol, release) in sent!("release") {
            let ours = encode(&released, protocol);
            assert_eq!(first_difference(&ours, release), None, "{protocol:?}");
        }
    }

    #[test]
    fn an_update_of_every_setting_matches_scontrols_byte_for_byte() {
        let new_year_2030 = SystemTime::UNIX_EPOCH + Duration::from_hours(525_960);
        let changed = JobDescription {
            name: Some("renamed".into()),
            partition: Some("long".into()),
            time_limit: Some(Limit::Finite(Duration::from_secs(600))),
            nice: Some(7),
            priority: Some(Limit::Finite(5000)),
            account: Some("lab".into()),
            qos: Some("normal".into()),
            comment: Some("moved".into()),
            begin_time: Some(new_year_2030),
            ..job_4()
        };
        for (protocol, update) in sent!("update") {
            let ours = encode(&changed, protocol);
            assert_eq!(first_difference(&ours, update), None, "{protocol:?}");
        }
    }
}
