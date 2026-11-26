//! Jobs and steps, as slurmdbd keeps them after they end.

use std::ops::RangeInclusive;
use std::time::{Duration, SystemTime};

use bitflags::bitflags;

use crate::hostlist::Hostlist;
use crate::job::{ExitCode, JobId, JobState, StateReason};
use crate::limit::Limit;
use crate::memory::Memory;
use crate::step::StepId;
use crate::tres::Tres;
use crate::user::{Gid, Uid};

/// Which jobs to read from slurmdbd, which filters them itself.
///
/// A query starts from a time or from job numbers, and each further call narrows it. Naming two
/// accounts, users or partitions matches a job in either.
///
/// # Examples
///
/// ```
/// use std::time::{Duration, SystemTime};
///
/// use slurm_client::{JobQuery, Uid};
///
/// let a_week_ago = SystemTime::now() - Duration::from_secs(7 * 24 * 3600);
/// let query = JobQuery::since(a_week_ago).account("zlab").user(Uid(1001));
/// assert_ne!(query, JobQuery::since(a_week_ago));
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JobQuery {
    pub(crate) since: Option<SystemTime>,
    pub(crate) until: Option<SystemTime>,
    pub(crate) jobs: Vec<JobId>,
    pub(crate) accounts: Vec<String>,
    pub(crate) users: Vec<Uid>,
    pub(crate) partitions: Vec<String>,
    pub(crate) without_steps: bool,
    pub(crate) every_attempt: bool,
}

impl JobQuery {
    fn new(since: Option<SystemTime>, jobs: Vec<JobId>) -> Self {
        Self {
            since,
            until: None,
            jobs,
            accounts: Vec::new(),
            users: Vec::new(),
            partitions: Vec::new(),
            without_steps: false,
            every_attempt: false,
        }
    }

    /// Jobs that were eligible to run at any moment from `start` until now, as
    /// `sacct --starttime` selects them.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
    /// use std::time::{Duration, SystemTime};
    ///
    /// use slurm_client::JobQuery;
    ///
    /// let an_hour_ago = SystemTime::now() - Duration::from_secs(3600);
    /// let recent = slurm.accounting().await?.jobs(&JobQuery::since(an_hour_ago)).await?;
    /// println!("{} jobs in the last hour", recent.len());
    /// # Ok(())
    /// # }
    /// ```
    pub fn since(start: SystemTime) -> Self {
        Self::new(Some(start), Vec::new())
    }

    /// The jobs with these numbers, whenever they ran, as `sacct --jobs` selects them. The number
    /// of an array selects every task of it.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
    /// use slurm_client::{JobId, JobQuery};
    ///
    /// let found = slurm.accounting().await?.jobs(&JobQuery::by_id([JobId(4242)])).await?;
    /// println!("job 4242 has {} records", found.len());
    /// # Ok(())
    /// # }
    /// ```
    pub fn by_id(jobs: impl IntoIterator<Item = JobId>) -> Self {
        Self::new(None, jobs.into_iter().collect())
    }

    /// Leaves out jobs that became eligible at `end` or later.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::{Duration, SystemTime};
    ///
    /// use slurm_client::JobQuery;
    ///
    /// let start = SystemTime::UNIX_EPOCH + Duration::from_secs(1_794_000_000);
    /// let one_day = JobQuery::since(start).until(start + Duration::from_secs(24 * 3600));
    /// assert_ne!(one_day, JobQuery::since(start));
    /// ```
    #[must_use]
    pub fn until(mut self, end: SystemTime) -> Self {
        self.until = Some(end);
        self
    }

    /// Keeps jobs charged to `account`.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::SystemTime;
    ///
    /// use slurm_client::JobQuery;
    ///
    /// let either = JobQuery::since(SystemTime::UNIX_EPOCH).account("zlab").account("core");
    /// assert_ne!(either, JobQuery::since(SystemTime::UNIX_EPOCH).account("zlab"));
    /// ```
    #[must_use]
    pub fn account(mut self, account: impl Into<String>) -> Self {
        self.accounts.push(account.into());
        self
    }

    /// Keeps jobs that `user` owns.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::{JobId, JobQuery, Uid};
    ///
    /// let mine = JobQuery::by_id([JobId(4242)]).user(Uid(1001));
    /// assert_ne!(mine, JobQuery::by_id([JobId(4242)]));
    /// ```
    #[must_use]
    pub fn user(mut self, user: Uid) -> Self {
        self.users.push(user);
        self
    }

    /// Keeps jobs submitted to `partition`.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::SystemTime;
    ///
    /// use slurm_client::JobQuery;
    ///
    /// let on_gpus = JobQuery::since(SystemTime::UNIX_EPOCH).partition("gpu");
    /// assert_ne!(on_gpus, JobQuery::since(SystemTime::UNIX_EPOCH));
    /// ```
    #[must_use]
    pub fn partition(mut self, partition: impl Into<String>) -> Self {
        self.partitions.push(partition.into());
        self
    }

    /// Leaves every job's `steps` empty, as `sacct --allocations` does. The reply is smaller and
    /// slurmdbd answers sooner.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::{JobId, JobQuery};
    ///
    /// let bare = JobQuery::by_id([JobId(4242)]).without_steps();
    /// assert_ne!(bare, JobQuery::by_id([JobId(4242)]));
    /// ```
    #[must_use]
    pub fn without_steps(mut self) -> Self {
        self.without_steps = true;
        self
    }

    /// Returns a record for each time a job was requeued or its number was reused, as
    /// `sacct --duplicates` does. Without this, each job has only its latest record.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::{JobId, JobQuery};
    ///
    /// let attempts = JobQuery::by_id([JobId(4242)]).every_attempt();
    /// assert_ne!(attempts, JobQuery::by_id([JobId(4242)]));
    /// ```
    #[must_use]
    pub fn every_attempt(mut self) -> Self {
        self.every_attempt = true;
        self
    }
}

/// One job as slurmdbd holds it, with every field of Slurm's `slurmdb_job_rec_t`.
///
/// Its TRES lists name resources by number, as in `1=8,2=16000,1001=2`.
/// [`Accounting::tres`](crate::Accounting::tres) lists what each number stands for.
///
/// # Examples
///
/// ```no_run
/// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
/// use slurm_client::{JobId, JobQuery};
///
/// let mut accounting = slurm.accounting().await?;
/// for job in accounting.jobs(&JobQuery::by_id([JobId(4242)])).await? {
///     println!("{} {:?} ran {:?} in {} steps", job.id, job.state.base, job.elapsed, job.steps.len());
/// }
/// # Ok(())
/// # }
/// ```
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq)]
pub struct JobRecord {
    /// The job's number.
    pub id: JobId,
    /// The record's key in slurmdbd's job table. A requeued job has one for each attempt. Since
    /// Slurm 25.11 it is the job's SLUID.
    pub db_index: u64,
    /// The cluster the job ran on.
    pub cluster: Option<String>,
    /// The job's name.
    pub name: Option<String>,
    /// The account the job is charged to.
    pub account: Option<String>,
    /// The job's association.
    pub association_id: u32,
    /// The account tree above the association, such as `/lab/0-alice/`.
    pub lineage: Option<String>,
    /// The job's owner.
    pub user_id: Uid,
    /// The owner's login, when slurmdbd knows the user.
    pub user_name: Option<String>,
    /// The owner's group.
    pub group_id: Gid,
    /// The array the job is a task of.
    pub array_job_id: Option<JobId>,
    /// The job's task number in its array.
    pub array_task_id: Option<u32>,
    /// The array tasks this record stands for while they wait, as ascending ranges.
    pub array_tasks: Vec<RangeInclusive<u32>>,
    /// The most tasks of the array that may run at once.
    pub array_max_tasks: Option<u32>,
    /// The heterogeneous job this one is a component of.
    pub het_job_id: Option<JobId>,
    /// The job's place among its heterogeneous job's components.
    pub het_job_offset: Option<u32>,
    /// The job's state.
    pub state: JobState,
    /// Why the job last waited.
    pub state_reason: StateReason,
    /// How the job was started, and what slurmdbd has heard of it.
    pub flags: JobRecordFlags,
    /// How the batch script ended.
    pub exit_code: ExitCode,
    /// The worst way any of the job's steps ended.
    pub derived_exit_code: ExitCode,
    /// The user who cancelled the job.
    pub cancelled_by: Option<Uid>,
    /// The node whose failure ended the job.
    pub failed_node: Option<String>,
    /// When the job was submitted.
    pub submit_time: Option<SystemTime>,
    /// When the job became eligible to run.
    pub eligible_time: Option<SystemTime>,
    /// When the job started. For a job cancelled while it waited, slurmdbd sends none or the time it was cancelled.
    pub start_time: Option<SystemTime>,
    /// When the job ended.
    pub end_time: Option<SystemTime>,
    /// How long the job ran, without the time it was suspended.
    pub elapsed: Duration,
    /// How long the job was suspended.
    pub suspended: Duration,
    /// The job's time limit.
    pub time_limit: Option<Limit<Duration>>,
    /// CPU time the job's processes spent in user code. Like the two fields below, it is the sum
    /// over the job's ended steps, as sacct computes it, so it is zero when the query left the
    /// steps out.
    pub user_cpu: Duration,
    /// CPU time the kernel spent on the job's processes.
    pub system_cpu: Duration,
    /// The sum of `user_cpu` and `system_cpu`.
    pub total_cpu: Duration,
    /// The partitions the job was submitted to, or the one it ran in.
    pub partition: Option<String>,
    /// The job's priority.
    pub priority: u32,
    /// The job's quality of service.
    pub qos_id: u32,
    /// The qualities of service the job asked for. Slurm 25.11 and later.
    pub qos_requested: Option<String>,
    /// How many times the job was restarted. Slurm 25.11 and later.
    pub restart_count: u16,
    /// The reservations the job asked for. Slurm 25.11 and later.
    pub reservation_requested: Option<String>,
    /// The size of the topology segments the job asked for. Slurm 25.11 and later.
    pub segment_size: Option<u16>,
    /// Where the job's standard error went. Slurm 25.11 and later.
    pub std_err: Option<String>,
    /// Where the job's standard input came from. Slurm 25.11 and later.
    pub std_in: Option<String>,
    /// Where the job's standard output went. Slurm 25.11 and later.
    pub std_out: Option<String>,
    /// The reservation the job ran in.
    pub reservation: Option<String>,
    /// That reservation's number.
    pub reservation_id: u32,
    /// The job's workload characterization key.
    pub wckey: Option<String>,
    /// That key's number.
    pub wckey_id: u32,
    /// The nodes the job ran on.
    pub nodes: Hostlist,
    /// How many nodes the job held.
    pub allocated_nodes: u32,
    /// How many CPUs the job asked for.
    pub required_cpus: u32,
    /// How much memory the job asked for.
    pub required_memory: Option<Memory>,
    /// The resources the job held, by resource number.
    pub tres_alloc: Option<Tres>,
    /// The resources the job asked for, by resource number.
    pub tres_req: Option<Tres>,
    /// The licenses the job asked for.
    pub licenses: Option<String>,
    /// The node features the job asked for.
    pub constraints: Option<String>,
    /// The OCI container bundle the job ran in.
    pub container: Option<String>,
    /// The job's MCS label.
    pub mcs_label: Option<String>,
    /// The job's block on a Blue Gene system.
    pub block_id: Option<String>,
    /// The job's working directory.
    pub work_dir: Option<String>,
    /// The command line that submitted the job.
    pub submit_line: Option<String>,
    /// The batch script, when slurmdbd stores scripts.
    pub script: Option<String>,
    /// The job's environment, when slurmdbd stores environments.
    pub environment: Option<String>,
    /// The job's comment.
    pub comment: Option<String>,
    /// An administrator's comment.
    pub admin_comment: Option<String>,
    /// The comment Slurm itself left.
    pub system_comment: Option<String>,
    /// The job's `--extra` text.
    pub extra: Option<String>,
    /// Slurm's `show_full`, which sacct sets on its own copy of a record.
    pub show_full: bool,
    /// The job's steps, unless the query left them out.
    pub steps: Vec<StepRecord>,
}

bitflags! {
    /// How a job was started and what slurmdbd has heard of it, as Slurm's `SLURMDB_JOB_FLAG_*`
    /// bits.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::JobRecordFlags;
    ///
    /// let flags = JobRecordFlags::STARTED_BY_BACKFILL | JobRecordFlags::START_RECEIVED;
    /// assert!(!flags.contains(JobRecordFlags::STARTED_ON_SUBMIT));
    /// ```
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
    pub struct JobRecordFlags: u32 {
        /// No scheduler has started the job yet.
        const NOT_SET = 1;
        /// The job started as it was submitted.
        const STARTED_ON_SUBMIT = 1 << 1;
        /// The main scheduler started the job.
        const STARTED_BY_MAIN_SCHEDULER = 1 << 2;
        /// The backfill scheduler started the job.
        const STARTED_BY_BACKFILL = 1 << 3;
        /// slurmdbd received the job's start.
        const START_RECEIVED = 1 << 4;
    }
}

/// One step of a job as slurmdbd holds it, with every field of Slurm's `slurmdb_step_rec_t`.
///
/// # Examples
///
/// ```no_run
/// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
/// use slurm_client::{JobId, JobQuery};
///
/// let mut accounting = slurm.accounting().await?;
/// for job in accounting.jobs(&JobQuery::by_id([JobId(4242)])).await? {
///     for step in &job.steps {
///         println!("{}.{} {:?} {:?}", step.job_id, step.id, step.exit_code, step.total_cpu);
///     }
/// }
/// # Ok(())
/// # }
/// ```
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq)]
pub struct StepRecord {
    /// The job the step belongs to.
    pub job_id: JobId,
    /// The job's SLUID, the identifier Slurm gives each job across clusters. Slurm 25.11 and
    /// later.
    pub sluid: Option<u64>,
    /// Which of the job's steps this is.
    pub id: StepId,
    /// The component of a heterogeneous step.
    pub het_component: Option<u32>,
    /// The step's working directory. Slurm 25.11 and later.
    pub work_dir: Option<String>,
    /// Where the step's standard error went. Slurm 25.11 and later.
    pub std_err: Option<String>,
    /// Where the step's standard input came from. Slurm 25.11 and later.
    pub std_in: Option<String>,
    /// Where the step's standard output went. Slurm 25.11 and later.
    pub std_out: Option<String>,
    /// The step's time limit. Slurm 25.11 and later.
    pub time_limit: Option<Limit<Duration>>,
    /// The step's name.
    pub name: Option<String>,
    /// The step's state.
    pub state: JobState,
    /// How the step ended.
    pub exit_code: ExitCode,
    /// The user who cancelled the step.
    pub cancelled_by: Option<Uid>,
    /// When the step started.
    pub start_time: Option<SystemTime>,
    /// When the step ended.
    pub end_time: Option<SystemTime>,
    /// How long the step ran, without the time it was suspended.
    pub elapsed: Duration,
    /// How long the step was suspended.
    pub suspended: Duration,
    /// CPU time the step's processes spent in user code.
    pub user_cpu: Duration,
    /// CPU time the kernel spent on the step's processes.
    pub system_cpu: Duration,
    /// The sum of `user_cpu` and `system_cpu`.
    pub total_cpu: Duration,
    /// The nodes the step ran on.
    pub nodes: Hostlist,
    /// How many nodes the step ran on.
    pub node_count: u32,
    /// How many tasks the step ran.
    pub tasks: u32,
    /// How tasks were spread over nodes, as Slurm's `SLURM_DIST_*` value.
    pub task_distribution: u32,
    /// The lowest CPU frequency asked for, in kilohertz or as Slurm's `CPU_FREQ_*` bits.
    pub cpu_frequency_min: Option<u32>,
    /// The highest CPU frequency asked for.
    pub cpu_frequency_max: Option<u32>,
    /// The CPU frequency governor asked for, as Slurm's `CPU_FREQ_*` bits.
    pub cpu_frequency_governor: Option<u32>,
    /// The resources the step held, by resource number.
    pub tres_alloc: Option<Tres>,
    /// What the step's tasks used, as the job accounting plugin measured it.
    pub usage: StepUsage,
    /// The OCI container bundle the step ran in.
    pub container: Option<String>,
    /// The command line that started the step.
    pub submit_line: Option<String>,
}

/// What a step's tasks used, with every field of Slurm's `slurmdb_stats_t`. A cluster that gathers
/// no job accounting leaves the lists unset.
///
/// # Examples
///
/// ```no_run
/// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
/// use slurm_client::{JobId, JobQuery};
///
/// let mut accounting = slurm.accounting().await?;
/// for job in accounting.jobs(&JobQuery::by_id([JobId(4242)])).await? {
///     for step in &job.steps {
///         // Resource 2 is memory, which Slurm reports here in bytes.
///         println!("{} peaked at {:?}", step.id, step.usage.tres_in.max);
///     }
/// }
/// # Ok(())
/// # }
/// ```
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq)]
pub struct StepUsage {
    /// The average CPU frequency, in kilohertz.
    pub cpu_frequency: f64,
    /// The energy the step consumed, in joules.
    pub consumed_energy: Option<u64>,
    /// What tasks used and read: CPU time, memory, virtual memory, pages, and bytes read from
    /// disk.
    pub tres_in: TresUsage,
    /// What tasks wrote, such as bytes written to disk.
    pub tres_out: TresUsage,
}

/// How much of each resource a step's tasks used, by resource number. Each list gives one figure
/// per resource. The node and task lists name where the extreme was seen.
///
/// # Examples
///
/// ```no_run
/// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
/// use slurm_client::{JobId, JobQuery};
///
/// let mut accounting = slurm.accounting().await?;
/// for job in accounting.jobs(&JobQuery::by_id([JobId(4242)])).await? {
///     for step in &job.steps {
///         let read = &step.usage.tres_in;
///         println!("{}: total {:?}, most on node {:?}", step.id, read.total, read.max_node);
///     }
/// }
/// # Ok(())
/// # }
/// ```
#[non_exhaustive]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TresUsage {
    /// The average over the step's tasks.
    pub average: Option<Tres>,
    /// The most any one task used.
    pub max: Option<Tres>,
    /// The index, among the step's nodes, of the node where that task ran.
    pub max_node: Option<Tres>,
    /// The number of that task.
    pub max_task: Option<Tres>,
    /// The least any one task used.
    pub min: Option<Tres>,
    /// The index of the node where that task ran.
    pub min_node: Option<Tres>,
    /// The number of that task.
    pub min_task: Option<Tres>,
    /// The sum over the step's tasks.
    pub total: Option<Tres>,
}
