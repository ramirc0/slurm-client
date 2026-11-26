//! `REQUEST_UPDATE_JOB` and `REQUEST_SUBMIT_BATCH_JOB`, whose body is a `job_desc_msg_t`, as
//! `_pack_job_desc_msg` writes it, with the reply to a submission.

use std::time::{Duration, SystemTime};

use super::jobs::NICE_OFFSET;
use crate::error::{DecodeError, Error};
use crate::job::JobId;
use crate::limit::Limit;
use crate::listing::seconds_since_epoch;
use crate::memory::Memory;
use crate::pack::{NO_VAL, NO_VAL16, Pack, Unpack};
use crate::protocol::Protocol;

/// Slurm's `SLURM_AUTH_NOBODY`, the user and group of a request that names neither.
const NOBODY: u32 = 99;
/// Slurm's `NO_VAL8`.
const NO_VAL8: u8 = 0xfe;

/// Slurm's `SLURM_DIST_UNKNOWN`, the task distribution of a job that asks for none.
const SLURM_DIST_UNKNOWN: u32 = 0x2000;

const JOB_NTASKS_SET: u64 = 1 << 14;
const JOB_CPUS_SET: u64 = 1 << 15;
const USE_DEFAULT_ACCT: u64 = 1 << 25;
const USE_DEFAULT_PART: u64 = 1 << 26;
const USE_DEFAULT_QOS: u64 = 1 << 27;
const USE_DEFAULT_WCKEY: u64 = 1 << 28;

/// The fields of a `job_desc_msg_t` that this crate sets, under their C names. A description with
/// a script submits a job, and one without changes a job. In a change, every other field goes out
/// as `slurm_init_job_desc_msg` leaves it, which tells the controller to keep what the job has. In
/// a submission, the others go out as sbatch sends them when given no option.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct JobDescription {
    /// The job the request is about, as scontrol names jobs.
    pub(crate) job_id_str: Option<String>,
    pub(crate) name: Option<String>,
    /// In a change, the kind of hold, as one of Slurm's `ALLOC_SID_*_HOLD` values. In a
    /// submission, the session of the command that submits.
    pub(crate) alloc_sid: Option<u32>,
    pub(crate) pn_min_memory: Option<Memory>,
    pub(crate) partition: Option<String>,
    /// Zero holds the job and unlimited releases it.
    pub(crate) priority: Option<Limit<u32>>,
    pub(crate) account: Option<String>,
    pub(crate) comment: Option<String>,
    pub(crate) nice: Option<i32>,
    pub(crate) qos: Option<String>,
    pub(crate) num_tasks: Option<u32>,
    /// One `NAME=value` string per variable.
    pub(crate) environment: Vec<String>,
    pub(crate) script: Option<String>,
    /// The script's arguments after a first entry, which the node replaces with the script's path.
    pub(crate) argv: Vec<String>,
    /// A path, which the encoder resolves against `work_dir` as sbatch does.
    pub(crate) std_err: Option<String>,
    /// A path, which the encoder resolves against `work_dir` as sbatch does.
    pub(crate) std_out: Option<String>,
    /// The command line that submits, which sbatch sends for the accounting record.
    pub(crate) submit_line: Option<String>,
    pub(crate) work_dir: Option<String>,
    pub(crate) cpus_per_task: Option<u16>,
    pub(crate) time_limit: Option<Limit<Duration>>,
    pub(crate) min_nodes: Option<u32>,
    pub(crate) max_nodes: Option<u32>,
    pub(crate) begin_time: Option<SystemTime>,
}

/// Refuses a setting whose value would reach the controller as another: one that Slurm reads as
/// unset or unlimited, or text it would cut at a NUL byte. Slurm's commands refuse the same values.
fn check(job: &JobDescription) -> Result<(), Error> {
    let reserved = "Slurm reads the value as unset or unlimited";
    let texts = [
        ("job", &job.job_id_str),
        ("name", &job.name),
        ("partition", &job.partition),
        ("account", &job.account),
        ("comment", &job.comment),
        ("qos", &job.qos),
        ("script", &job.script),
        ("error", &job.std_err),
        ("output", &job.std_out),
        ("submit line", &job.submit_line),
        ("work_dir", &job.work_dir),
    ];
    let lists = [("environment", &job.environment), ("arguments", &job.argv)];
    let texts = texts
        .iter()
        .flat_map(|(setting, text)| text.iter().map(move |text| (*setting, text)));
    let listed = lists
        .iter()
        .flat_map(|(setting, list)| list.iter().map(move |text| (*setting, text)));
    let megabytes = job.pn_min_memory.map_or(0, Memory::megabytes);
    let cpus = u64::from(job.num_tasks.unwrap_or(1)) * job.cpus_per_task.map_or(1, u64::from);
    let (setting, reason) = if let Some((setting, _)) =
        texts.chain(listed).find(|(_, text)| text.contains('\0'))
    {
        (setting, "the text holds a NUL byte")
    } else if job
        .nice
        .is_some_and(|nice| i64::from(nice).abs() > NICE_OFFSET - 3)
    {
        ("nice", "the value is beyond 2147483645 either way")
    } else if matches!(job.priority, Some(Limit::Finite(NO_VAL..))) {
        ("priority", reserved)
    } else if job.num_tasks.is_some_and(|tasks| tasks >= NO_VAL) {
        ("tasks", reserved)
    } else if job.cpus_per_task.is_some_and(|cpus| cpus >= NO_VAL16) {
        ("cpus", reserved)
    } else if job.script.is_some() && cpus >= u64::from(NO_VAL) {
        ("tasks", "the tasks need 4294967294 CPUs or more")
    } else if [job.min_nodes, job.max_nodes]
        .iter()
        .flatten()
        .any(|&nodes| nodes >= NO_VAL)
    {
        ("nodes", reserved)
    } else if megabytes >= (1 << 63) - 2 {
        ("memory", reserved)
    } else if matches!(job.time_limit, Some(Limit::Finite(limit)) if limit.as_secs() / 60 >= u64::from(NO_VAL))
    {
        ("time_limit", reserved)
    } else if job
        .begin_time
        .is_some_and(|time| time <= SystemTime::UNIX_EPOCH)
    {
        ("begin", "the time is not after 1970")
    } else {
        return Ok(());
    };
    Err(Error::Invalid { setting, reason })
}

/// Packs a job description.
///
/// # Errors
///
/// Fails with [`Error::Invalid`] for a setting that [`check`] refuses.
///
/// # Panics
///
/// Panics when a string is 4 GiB or longer.
pub(crate) fn encode(job: &JobDescription, protocol: Protocol) -> Result<Vec<u8>, Error> {
    check(job)?;
    let v25_11 = protocol >= Protocol::V25_11;
    // sbatch states the default of each option it knows, where scontrol leaves a setting out.
    let submits = job.script.is_some();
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
    if job.num_tasks.is_some() {
        bitflags |= JOB_NTASKS_SET;
    }
    if job.cpus_per_task.is_some() {
        bitflags |= JOB_CPUS_SET;
    }
    let min_cpus =
        submits.then(|| job.num_tasks.unwrap_or(1) * job.cpus_per_task.map_or(1, u32::from));
    let tres_per_task = job.cpus_per_task.map(|cpus| {
        let separator = if v25_11 { '=' } else { ':' };
        format!("cpu{separator}{cpus}")
    });
    let in_work_dir = |path: &Option<String>| match (path, &job.work_dir) {
        (Some(path), Some(work_dir)) if !path.starts_with('/') => {
            Some(format!("{work_dir}/{path}"))
        }
        _ => path.clone(),
    };
    let nice = job
        .nice
        .map(|nice| u32::try_from(NICE_OFFSET + i64::from(nice)).expect("an i32 past the offset"));
    let time_limit = job
        .time_limit
        .map(|limit| limit.map(|limit| u32::try_from(limit.as_secs() / 60).expect("checked")));

    let mut b = Pack::default();
    if v25_11 {
        super::step_id(&mut b, protocol, NO_VAL, NO_VAL, NO_VAL);
    }
    b.opt_u32(None); // site_factor
    b.str(None); // batch_features
    b.str(None); // cluster_features
    b.str(None); // clusters
    b.opt_u16(submits.then_some(0)); // contiguous
    b.str(None); // container
    b.str(None); // container_id
    b.opt_u16(None); // core_spec
    b.opt_u32(submits.then_some(SLURM_DIST_UNKNOWN)); // task_dist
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
    b.opt_u16(job.cpus_per_task); // pn_min_cpus
    b.opt_u64(job.pn_min_memory.map(Memory::to_wire));
    if v25_11 {
        b.opt_u16((!submits).then_some(0)); // oom_kill_step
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
    b.opt_u32(job.num_tasks);

    b.str(None); // req_context
    b.str(None); // req_nodes
    b.str(None); // exc_nodes
    b.str_array(&job.environment);
    b.str_array(&[]); // spank_job_env
    b.str(job.script.as_deref());
    b.str_array(&job.argv);

    b.str(in_work_dir(&job.std_err).as_deref());
    b.str(submits.then_some("/dev/null")); // std_in
    b.str(in_work_dir(&job.std_out).as_deref());
    b.str(job.submit_line.as_deref());
    b.str(job.work_dir.as_deref());

    b.u16(0); // immediate
    b.opt_u16(None); // reboot
    b.opt_u16(None); // requeue
    b.opt_u16(None); // shared
    b.opt_u16(job.cpus_per_task);
    b.opt_u16(None); // ntasks_per_node
    b.u16(0); // ntasks_per_board
    b.opt_u16(None); // ntasks_per_socket
    b.opt_u16(None); // ntasks_per_core
    b.opt_u16(None); // ntasks_per_tres

    b.opt_u16(None); // plane_size
    b.opt_u16(None); // cpu_bind_type
    b.opt_u16(submits.then_some(0)); // mem_bind_type
    b.str(None); // cpu_bind
    b.str(None); // mem_bind

    b.limit_u32(time_limit);
    b.opt_u32(None); // time_min
    b.opt_u32(min_cpus);
    b.opt_u32(None); // max_cpus
    b.opt_u32(job.min_nodes);
    b.opt_u32(job.max_nodes);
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
        b.opt_u16((!submits).then_some(0)); // resv_port_cnt
    }
    b.str(None); // network
    b.time(job.begin_time.map_or(0, seconds_since_epoch));
    b.time(0); // end_time
    b.time(0); // deadline

    b.str(None); // licenses
    b.opt_u16(submits.then_some(0)); // mail_type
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
    b.str(tres_per_task.as_deref());
    b.u8(0); // crontab_entry
    if v25_11 {
        b.u16(0); // segment_size
    }
    Ok(b.into_bytes())
}

/// Decodes a `RESPONSE_SUBMIT_BATCH_JOB` body into the new job's number and the words of the
/// site's submit plugin for the user.
pub(crate) fn submitted(
    body: &[u8],
    protocol: Protocol,
) -> Result<(JobId, Option<String>), DecodeError> {
    let u = &mut Unpack::new(body);
    if protocol >= Protocol::V25_11 {
        let _sluid = u.u64()?;
    }
    let job_id = u.u32()?;
    let _step_id = u.u32()?;
    if protocol >= Protocol::V25_11 {
        let _step_het_comp = u.u32()?;
    }
    let _error_code = u.u32()?;
    let job_submit_user_msg = u.str()?;
    u.finish()?;
    Ok((JobId(job_id), job_submit_user_msg))
}

#[cfg(test)]
pub(crate) mod tests {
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
    pub(crate) fn first_difference(ours: &[u8], theirs: &[u8]) -> Option<usize> {
        ours.iter()
            .zip(theirs)
            .position(|(ours, theirs)| ours != theirs)
            .or((ours.len() != theirs.len()).then_some(ours.len().min(theirs.len())))
    }

    const SESSION_23_11: u32 = 0x2a0;
    const SESSION_25_11: u32 = 0x288;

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
            let ours = encode(&held, protocol).unwrap();
            assert_eq!(first_difference(&ours, hold), None, "{protocol:?}");
        }
        let released = JobDescription {
            priority: Some(Limit::Unlimited),
            ..job_4()
        };
        for (protocol, release) in sent!("release") {
            let ours = encode(&released, protocol).unwrap();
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
            let ours = encode(&changed, protocol).unwrap();
            assert_eq!(first_difference(&ours, update), None, "{protocol:?}");
        }
    }

    #[test]
    fn a_submission_is_answered_with_the_jobs_number() {
        let replies = [
            (
                Protocol::V23_11,
                &include_bytes!("../../tests/fixtures/23.11/submitted.bin")[..],
            ),
            (
                Protocol::V25_11,
                &include_bytes!("../../tests/fixtures/25.11/submitted.bin")[..],
            ),
        ];
        for (protocol, reply) in replies {
            assert_eq!(submitted(reply, protocol), Ok((JobId(9), None)));
        }
    }

    #[test]
    fn a_submission_matches_sbatchs_byte_for_byte() {
        // The session of the sbatch that was recorded under each anchor.
        let sessions = [SESSION_23_11, SESSION_25_11];
        for ((protocol, submit), alloc_sid) in sent!("submit").into_iter().zip(sessions) {
            let v25_11 = protocol >= Protocol::V25_11;
            let tres_per_task = if v25_11 { "cpu=2" } else { "cpu:2" };
            // sbatch adds every variable after the first two to the environment it was run in.
            let mut environment = vec![
                "PATH=/usr/bin:/bin".to_owned(),
                "SLURM_CONF=/tmp/proxied.conf".to_owned(),
            ];
            if !v25_11 {
                environment.push("SLURM_JOB_NAME=align".to_owned());
            }
            environment.extend(
                [
                    "SLURM_PRIO_PROCESS=0",
                    "SLURM_SUBMIT_DIR=/tmp",
                    "SLURM_SUBMIT_HOST=cluster",
                    "SLURM_UMASK=0000",
                    &format!("SLURM_TRES_PER_TASK={tres_per_task}"),
                    "OMPI_MCA_plm_slurm_args=--external-launcher",
                    "PRTE_MCA_plm_slurm_args=--external-launcher",
                    "HYDRA_BOOTSTRAP=slurm",
                    "HYDRA_LAUNCHER_EXTRA_ARGS=--external-launcher",
                    "I_MPI_HYDRA_BOOTSTRAP=slurm",
                    "I_MPI_HYDRA_BOOTSTRAP_EXEC_EXTRA_ARGS=--external-launcher",
                    "SLURM_CPUS_PER_TASK=2",
                    "SLURM_NPROCS=2",
                    "SLURM_NTASKS=2",
                ]
                .map(str::to_owned),
            );
            let job = JobDescription {
                script: Some(include_str!("../../tests/fixtures/23.11/requests/submit.sh").into()),
                argv: ["fixtures/requests/submit.sh", "first", "second"]
                    .map(str::to_owned)
                    .to_vec(),
                environment,
                submit_line: Some(
                    "sbatch --propagate=NONE --hold --job-name=align --partition=long \
                     --account=lab --qos=normal --time=10 --ntasks=2 --cpus-per-task=2 --nodes=1 \
                     --mem=100 --chdir=/home/alice --output=align-%j.out --error=align-%j.err \
                     fixtures/requests/submit.sh first second"
                        .into(),
                ),
                alloc_sid: Some(alloc_sid),
                name: Some("align".into()),
                partition: Some("long".into()),
                account: Some("lab".into()),
                qos: Some("normal".into()),
                priority: Some(Limit::Finite(0)),
                time_limit: Some(Limit::Finite(Duration::from_secs(600))),
                num_tasks: Some(2),
                cpus_per_task: Some(2),
                min_nodes: Some(1),
                max_nodes: Some(1),
                pn_min_memory: Some(Memory::PerNode(100)),
                work_dir: Some("/home/alice".into()),
                std_out: Some("align-%j.out".into()),
                std_err: Some("align-%j.err".into()),
                ..JobDescription::default()
            };
            let ours = encode(&job, protocol).unwrap();
            assert_eq!(first_difference(&ours, submit), None, "{protocol:?}");
        }
    }

    /// The bytes of a description, or `None` for one that is refused.
    fn sent(job: &JobDescription, protocol: Protocol) -> Option<Vec<u8>> {
        encode(job, protocol).ok()
    }

    /// Each setting with a run of values that covers the ends of its range, where Slurm keeps
    /// `NO_VAL` and `INFINITE` for itself.
    fn settings_at_their_bounds() -> Vec<(&'static str, Vec<JobDescription>)> {
        fn each<T>(
            values: impl IntoIterator<Item = T>,
            set: impl Fn(T) -> JobDescription,
        ) -> Vec<JobDescription> {
            values.into_iter().map(set).collect()
        }
        let counts = [0, 1, 2, NO_VAL - 1, NO_VAL, u32::MAX];
        let amounts = [
            1,
            (1 << 63) - 3,
            (1 << 63) - 2,
            (1 << 63) - 1,
            1 << 63,
            u64::MAX,
        ];
        let default = JobDescription::default;
        let epoch = SystemTime::UNIX_EPOCH;
        vec![
            (
                "nice",
                each(
                    [
                        i32::MIN,
                        i32::MIN + 2,
                        i32::MIN + 3,
                        -1,
                        0,
                        1,
                        i32::MAX - 2,
                        i32::MAX - 1,
                        i32::MAX,
                    ],
                    |nice| JobDescription {
                        nice: Some(nice),
                        ..default()
                    },
                ),
            ),
            (
                "priority",
                each(counts, |priority| JobDescription {
                    priority: Some(Limit::Finite(priority)),
                    ..default()
                }),
            ),
            (
                "tasks",
                each(counts, |tasks| JobDescription {
                    num_tasks: Some(tasks),
                    ..default()
                }),
            ),
            (
                "nodes",
                each(counts, |nodes| JobDescription {
                    min_nodes: Some(nodes),
                    max_nodes: Some(nodes),
                    ..default()
                }),
            ),
            (
                "cpus",
                each([0, 1, 0xfffd, 0xfffe, 0xffff], |cpus| JobDescription {
                    cpus_per_task: Some(cpus),
                    ..default()
                }),
            ),
            (
                "time limit",
                each(counts, |minutes| JobDescription {
                    time_limit: Some(Limit::Finite(Duration::from_secs(u64::from(minutes) * 60))),
                    ..default()
                }),
            ),
            (
                "memory",
                each(
                    amounts
                        .map(Memory::PerNode)
                        .into_iter()
                        .chain(amounts.map(Memory::PerCpu)),
                    |memory| JobDescription {
                        pn_min_memory: Some(memory),
                        ..default()
                    },
                ),
            ),
            (
                "begin",
                each([0, 1, 2], |seconds| JobDescription {
                    begin_time: Some(epoch + Duration::from_secs(seconds)),
                    ..default()
                }),
            ),
        ]
    }

    #[test]
    fn a_set_value_is_sent_as_itself_or_refused() {
        for protocol in Protocol::NEWEST_FIRST {
            for script in [None, Some("#!/bin/sh\n".to_owned())] {
                let unset = JobDescription {
                    script: script.clone(),
                    ..JobDescription::default()
                };
                let unset = sent(&unset, protocol).unwrap();
                for (setting, values) in settings_at_their_bounds() {
                    let mut seen = vec![unset.clone()];
                    for job in values {
                        let job = JobDescription {
                            script: script.clone(),
                            ..job
                        };
                        if let Some(bytes) = sent(&job, protocol) {
                            assert!(!seen.contains(&bytes), "{setting} in {job:?}");
                            seen.push(bytes);
                        }
                    }
                    assert!(seen.len() > 2, "every {setting} is refused");
                }
            }
        }
    }

    #[test]
    fn text_with_a_nul_is_refused() {
        let cut = || Some("a\0b".to_owned());
        let default = JobDescription::default;
        let jobs = [
            JobDescription {
                name: cut(),
                ..default()
            },
            JobDescription {
                partition: cut(),
                ..default()
            },
            JobDescription {
                account: cut(),
                ..default()
            },
            JobDescription {
                comment: cut(),
                ..default()
            },
            JobDescription {
                qos: cut(),
                ..default()
            },
            JobDescription {
                script: cut(),
                ..default()
            },
            JobDescription {
                std_err: cut(),
                ..default()
            },
            JobDescription {
                std_out: cut(),
                ..default()
            },
            JobDescription {
                work_dir: cut(),
                ..default()
            },
            JobDescription {
                environment: cut().into_iter().collect(),
                ..default()
            },
            JobDescription {
                argv: cut().into_iter().collect(),
                ..default()
            },
        ];
        for job in jobs {
            assert_eq!(sent(&job, Protocol::V25_11), None, "{job:?}");
        }
    }
}
