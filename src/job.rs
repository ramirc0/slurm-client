//! Jobs, as slurmctld reports them.

mod batch;
mod reasons;
mod update;

pub use batch::BatchJob;
pub use update::JobUpdate;

use std::fmt;
use std::ops::RangeInclusive;
use std::time::{Duration, SystemTime};

use bitflags::bitflags;

use crate::gres::Gres;
use crate::hostlist::Hostlist;
use crate::limit::Limit;
use crate::memory::Memory;
use crate::tres::Tres;
use crate::user::{Gid, Uid};

/// A job's number.
///
/// # Examples
///
/// ```
/// use slurm_client::JobId;
///
/// assert_eq!(JobId(4242).to_string(), "4242");
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct JobId(pub u32);

impl fmt::Display for JobId {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// One job record, with every field of Slurm's `job_info_t`.
///
/// A job array's pending tasks share one record, whose `array_tasks` lists them. Each task that
/// has started has a record of its own.
///
/// # Examples
///
/// ```no_run
/// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
/// use slurm_client::JobBaseState;
///
/// for job in slurm.jobs().await?.records {
///     if job.state.base == JobBaseState::Pending {
///         println!("{} waits: {}", job.id, job.state_reason);
///     }
/// }
/// # Ok(())
/// # }
/// ```
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq)]
#[allow(
    clippy::struct_excessive_bools,
    reason = "the fields mirror Slurm's job_info_t"
)]
pub struct Job {
    /// The job's number.
    pub id: JobId,
    /// The job's SLUID, the identifier Slurm gives each job across clusters. Slurm 25.11 and
    /// later.
    pub sluid: Option<u64>,
    /// The array the job is a task of.
    pub array_job_id: Option<JobId>,
    /// The job's task number in its array.
    pub array_task_id: Option<u32>,
    /// The array tasks this record stands for, as ascending ranges of task numbers.
    pub array_tasks: Vec<RangeInclusive<u32>>,
    /// The most tasks of the array that may run at once.
    pub array_max_tasks: Option<u32>,
    /// The job's association in the accounting database.
    pub association_id: u32,
    /// The OCI container bundle the job runs in.
    pub container: Option<String>,
    /// The OCI container's ID.
    pub container_id: Option<String>,
    /// How long the job waits before nodes are rebooted to give it its features.
    pub delay_boot: Duration,
    /// The node whose failure ended the job.
    pub failed_node: Option<String>,
    /// The job's owner.
    pub user_id: Uid,
    /// The owner's group.
    pub group_id: Gid,
    /// The heterogeneous job this one is a component of.
    pub het_job_id: Option<JobId>,
    /// The numbers of every component of the heterogeneous job.
    pub het_job_id_set: Option<String>,
    /// The job's place among its heterogeneous job's components.
    pub het_job_offset: u32,
    /// The profiling the job asked for, as Slurm's `ACCT_GATHER_PROFILE_*` bits.
    pub profile: u32,
    /// The job's state.
    pub state: JobState,
    /// Whether the job runs a batch script.
    pub batch: bool,
    /// Why the job waits or why it ended.
    pub state_reason: StateReason,
    /// Slurm's `power_flags` for the job. Slurm 25.11 sends none.
    pub power_flags: u8,
    /// Whether the job's nodes reboot before it starts.
    pub reboot: bool,
    /// How many times the job was restarted.
    pub restart_count: u16,
    /// The `SHOW_*` flags the controller answered with. Slurm 25.11 sends none.
    pub show_flags: u16,
    /// When the job must have ended.
    pub deadline: Option<SystemTime>,
    /// The session the job was submitted from.
    pub alloc_sid: u32,
    /// The job's time limit.
    pub time_limit: Option<Limit<Duration>>,
    /// The shortest time limit the job accepts.
    pub time_min: Option<Duration>,
    /// The job's nice value. Positive lowers its priority.
    pub nice: i64,
    /// When the job was submitted.
    pub submit_time: Option<SystemTime>,
    /// When the job became eligible to run.
    pub eligible_time: Option<SystemTime>,
    /// When the job began to accrue age priority.
    pub accrue_time: Option<SystemTime>,
    /// When the job started, or when the scheduler expects it to.
    pub start_time: Option<SystemTime>,
    /// When the job ended, or when its time limit ends it.
    pub end_time: Option<SystemTime>,
    /// When the job was last suspended or resumed.
    pub suspend_time: Option<SystemTime>,
    /// How long the job ran before it was last suspended.
    pub pre_suspend_time: Duration,
    /// When the job's allocation last changed size.
    pub resize_time: Option<SystemTime>,
    /// When the scheduler last considered the job.
    pub last_sched_eval: Option<SystemTime>,
    /// When the job was told it is being preempted.
    pub preempt_time: Option<SystemTime>,
    /// The job's priority. Zero is held.
    pub priority: u32,
    /// The job's priority in each partition it may run in, for a job submitted to several. Slurm
    /// 25.11 and later.
    pub partition_priorities: Vec<(String, u32)>,
    /// What the job is billed for, by the partition's billing weights.
    pub billable_tres: Option<f64>,
    /// The cluster the job runs on.
    pub cluster: Option<String>,
    /// The nodes allocated to the job.
    pub nodes: Hostlist,
    /// The nodes the scheduler plans to start the job on.
    pub scheduled_nodes: Hostlist,
    /// The job's partition, or the partitions it may run in.
    pub partition: Option<String>,
    /// The account the job is charged to.
    pub account: Option<String>,
    /// The administrator's comment.
    pub admin_comment: Option<String>,
    /// The site's factor in the job's priority.
    pub site_factor: i64,
    /// The job's network specification.
    pub network: Option<String>,
    /// The user's comment.
    pub comment: Option<String>,
    /// The job's `Extra` text.
    pub extra: Option<String>,
    /// The features the batch host must have.
    pub batch_features: Option<String>,
    /// The node the batch script runs on.
    pub batch_host: Option<String>,
    /// The job's burst buffer specification.
    pub burst_buffer: Option<String>,
    /// The state of the job's burst buffer.
    pub burst_buffer_state: Option<String>,
    /// The system's comment.
    pub system_comment: Option<String>,
    /// The job's quality of service.
    pub qos: Option<String>,
    /// When the job becomes preemptable.
    pub preemptable_time: Option<SystemTime>,
    /// The licenses the job holds or asks for.
    pub licenses: Option<String>,
    /// The licenses the job holds. Slurm 25.11 and later.
    pub licenses_allocated: Option<String>,
    /// A fuller account of `state_reason`.
    pub state_description: Option<String>,
    /// The reservation the job runs in.
    pub reservation: Option<String>,
    /// The ports held for the job. Slurm 25.11 and later.
    pub reserved_ports: Option<String>,
    /// The job's multi-category security label.
    pub mcs_label: Option<String>,
    /// How the job's script ended.
    pub exit_code: ExitCode,
    /// The worst exit code among the job's steps.
    pub derived_exit_code: ExitCode,
    /// The generic resources allocated to the job.
    pub gres_total: Option<Gres>,
    /// The CPUs, memory and cores the job holds on each node.
    pub resources: Option<JobResources>,
    /// The generic resources the job holds on each node, with their indices.
    pub gres_detail: Vec<Gres>,
    /// The job's name.
    pub name: Option<String>,
    /// The owner's login name, when the controller sends one. It is the name the controller's
    /// host gives the user ID, and another host may know the user under another name.
    pub user_name: Option<String>,
    /// The job's workload characterization key.
    pub wckey: Option<String>,
    /// The most network switches the job wants to span.
    pub required_switches: u32,
    /// How long the job waits for that many switches.
    pub wait_for_switches: Duration,
    /// The node the job was submitted from.
    pub alloc_node: Option<String>,
    /// The index of each allocated node in the controller's node table, ascending.
    pub node_indices: Vec<u32>,
    /// The features the job's nodes must have.
    pub features: Option<String>,
    /// The features the job prefers.
    pub prefer: Option<String>,
    /// The features the job's cluster must have.
    pub cluster_features: Option<String>,
    /// The job's working directory.
    pub work_dir: Option<String>,
    /// The jobs this one waits for.
    pub dependency: Option<String>,
    /// The command the job runs.
    pub command: Option<String>,
    /// The command line that submitted the job. Slurm 25.11 and later.
    pub submit_line: Option<String>,
    /// The size of the topology segments the job asks for. Slurm 25.11 and later.
    pub segment_size: Option<u16>,
    /// The CPUs the job holds, or the fewest it asks for.
    pub cpus: u32,
    /// The most CPUs the job asks for.
    pub max_cpus: Option<u32>,
    /// The nodes the job holds, or the fewest it asks for.
    pub node_count: u32,
    /// The most nodes the job asks for.
    pub max_nodes: Option<u32>,
    /// The node counts the job accepts, when it lists them.
    pub job_sizes: Vec<u32>,
    /// Whether the job is requeued after a node failure or preemption.
    pub requeue: bool,
    /// How many tasks the job runs on each node.
    pub tasks_per_node: Option<u16>,
    /// How many tasks the job runs per generic resource.
    pub tasks_per_tres: Option<u16>,
    /// How many tasks the job runs.
    pub tasks: Option<u32>,
    /// Whether the job shares its nodes.
    pub shared: Option<JobShared>,
    /// The lowest CPU frequency the job asks for, in kilohertz or as a `CPU_FREQ_*` value.
    pub cpu_frequency_min: Option<u32>,
    /// The highest CPU frequency the job asks for.
    pub cpu_frequency_max: Option<u32>,
    /// The CPU frequency governor the job asks for, as `CPU_FREQ_*` bits.
    pub cpu_frequency_governor: Option<u32>,
    /// The schedule of a job that scrontab submits.
    pub cron: Option<String>,
    /// Whether the job needs contiguous nodes.
    pub contiguous: bool,
    /// The specialized cores or threads the job asks for, as Slurm's `core_spec` value.
    pub core_spec: Option<u16>,
    /// How many CPUs each task gets.
    pub cpus_per_task: Option<u16>,
    /// The fewest CPUs the job needs on each node.
    pub min_cpus_per_node: u16,
    /// The memory the job asks for.
    pub min_memory: Option<Memory>,
    /// The temporary disk space in mebibytes the job needs on each node.
    pub min_tmp_disk_per_node: u32,
    /// Whether a step that runs out of memory is killed, as Slurm's `oom_kill_step`. Slurm 25.11
    /// and later.
    pub oom_kill_step: Option<u16>,
    /// The nodes the job asks for.
    pub required_nodes: Option<String>,
    /// The indices of the required nodes in the controller's node table.
    pub required_node_indices: Vec<u32>,
    /// The nodes the job refuses.
    pub excluded_nodes: Option<String>,
    /// The indices of the excluded nodes in the controller's node table.
    pub excluded_node_indices: Vec<u32>,
    /// Where the job's standard error goes.
    pub std_err: Option<String>,
    /// Where the job's standard input comes from.
    pub std_in: Option<String>,
    /// Where the job's standard output goes.
    pub std_out: Option<String>,
    /// The sockets, cores and threads the job asks for.
    pub multi_core: Option<MultiCore>,
    /// The job's switches.
    pub flags: JobFlags,
    /// The trackable resources allocated to the job, such as `cpu=4,mem=16G,node=1`.
    pub tres_alloc: Option<Tres>,
    /// The trackable resources the job asks for.
    pub tres_req: Option<Tres>,
    /// The protocol version of the slurmd that started the job.
    pub start_protocol_version: u16,
    /// The federation cluster the job was submitted to.
    pub fed_origin: Option<String>,
    /// The federation clusters where the job is active, as a bit per cluster.
    pub fed_siblings_active: u64,
    /// The names of those clusters.
    pub fed_siblings_active_names: Option<String>,
    /// The federation clusters where the job may run, as a bit per cluster.
    pub fed_siblings_viable: u64,
    /// The names of those clusters.
    pub fed_siblings_viable_names: Option<String>,
    /// CPUs for each unit of a resource, such as `gres/gpu:8`.
    pub cpus_per_tres: Option<Tres>,
    /// Mebibytes of memory for each unit of a resource, such as `gres/gpu:1024`.
    pub mem_per_tres: Option<Tres>,
    /// How tasks are bound to generic resources.
    pub tres_bind: Option<String>,
    /// The frequency of generic resources.
    pub tres_freq: Option<String>,
    /// Resources for the whole job, such as `gres/gpu:a100:2`.
    pub tres_per_job: Option<Tres>,
    /// Resources for each node.
    pub tres_per_node: Option<Tres>,
    /// Resources for each socket.
    pub tres_per_socket: Option<Tres>,
    /// Resources for each task.
    pub tres_per_task: Option<Tres>,
    /// The events the owner is mailed about.
    pub mail_type: MailFlags,
    /// Who is mailed.
    pub mail_user: Option<String>,
    /// The job's `SELinux` context.
    pub selinux_context: Option<String>,
}

/// A job's state: one base state and any number of flags.
///
/// # Examples
///
/// ```
/// use slurm_client::{JobBaseState, JobState, JobStateFlags};
///
/// let state = JobState { base: JobBaseState::Running, flags: JobStateFlags::COMPLETING };
/// assert!(state.flags.contains(JobStateFlags::COMPLETING));
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct JobState {
    /// Where the job is in its life.
    pub base: JobBaseState,
    /// What else is true of it.
    pub flags: JobStateFlags,
}

/// Where a job is in its life.
///
/// # Examples
///
/// ```
/// use slurm_client::JobBaseState;
///
/// assert_ne!(JobBaseState::Pending, JobBaseState::Running);
/// ```
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum JobBaseState {
    /// Queued.
    Pending,
    /// Running.
    Running,
    /// Holds its resources but does not run.
    Suspended,
    /// Ended with success.
    Completed,
    /// Cancelled.
    Cancelled,
    /// Ended with failure.
    Failed,
    /// Ended by its time limit.
    Timeout,
    /// Ended by a node failure.
    NodeFail,
    /// Ended by preemption.
    Preempted,
    /// Ended because a node failed to boot.
    BootFail,
    /// Ended by its deadline.
    Deadline,
    /// Ran out of memory.
    OutOfMemory,
    /// A state this crate does not know, as Slurm numbers it.
    Other(u32),
}

bitflags! {
    /// What else is true of a job, as Slurm's `JOB_*` state flags.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::JobStateFlags;
    ///
    /// assert!(JobStateFlags::CONFIGURING.intersects(JobStateFlags::all()));
    /// ```
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
    pub struct JobStateFlags: u32 {
        /// The job failed to launch.
        const LAUNCH_FAILED = 1 << 8;
        /// The job's start is being sent to the database again.
        const UPDATE_DB = 1 << 9;
        /// The job is being requeued.
        const REQUEUE = 1 << 10;
        /// The job is being requeued and held.
        const REQUEUE_HOLD = 1 << 11;
        /// The job is being requeued in the special exit state.
        const SPECIAL_EXIT = 1 << 12;
        /// The job's allocation is changing size.
        const RESIZING = 1 << 13;
        /// The job's nodes are booting.
        const CONFIGURING = 1 << 14;
        /// The job's epilog is running.
        const COMPLETING = 1 << 15;
        /// The job was stopped with a signal and keeps its CPUs.
        const STOPPED = 1 << 16;
        /// The job's nodes could not be configured.
        const RECONFIG_FAIL = 1 << 17;
        /// The job's nodes are powering up.
        const POWER_UP_NODE = 1 << 18;
        /// The job's sibling in a federation started it.
        const REVOKED = 1 << 19;
        /// The federation is requeueing the job.
        const REQUEUE_FED = 1 << 20;
        /// The job is held because its reservation was deleted.
        const RESV_DEL_HOLD = 1 << 21;
        /// A signal is on its way to the job.
        const SIGNALING = 1 << 22;
        /// The job's burst buffer is staging out.
        const STAGE_OUT = 1 << 23;
    }
}

/// Why a job waits or why it ended, as Slurm's `enum job_state_reason` numbers it. Every reason of
/// Slurm 25.11 is an associated constant under its C name. Three numbers meant something else in
/// 23.11: 17 was a down front end, and 76 and 77 were power limits.
///
/// # Examples
///
/// ```
/// use slurm_client::StateReason;
///
/// assert_eq!(StateReason::WAIT_PRIORITY.to_string(), "Priority");
/// assert_eq!(StateReason(9999).to_string(), "reason 9999");
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct StateReason(pub u32);

impl StateReason {
    /// The text squeue prints for the reason, when this crate knows it.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::StateReason;
    ///
    /// assert_eq!(StateReason::WAIT_RESOURCES.text(), Some("Resources"));
    /// ```
    pub fn text(self) -> Option<&'static str> {
        let index = reasons::TABLE
            .binary_search_by_key(&self.0, |&(reason, _)| reason)
            .ok()?;
        Some(reasons::TABLE[index].1)
    }
}

impl fmt::Display for StateReason {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self.text() {
            Some(text) => f.write_str(text),
            None => write!(f, "reason {}", self.0),
        }
    }
}

/// How a process ended, as its wait status reads.
///
/// # Examples
///
/// ```
/// use slurm_client::ExitCode;
///
/// assert!(ExitCode::Exited(0).success());
/// assert!(!ExitCode::Signaled(9).success());
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ExitCode {
    /// The process exited with this status.
    Exited(u8),
    /// This signal ended the process.
    Signaled(u8),
}

impl ExitCode {
    /// Whether the process exited with status zero.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::ExitCode;
    ///
    /// assert!(!ExitCode::Exited(1).success());
    /// ```
    pub fn success(self) -> bool {
        self == Self::Exited(0)
    }
}

/// Whether a job shares its nodes with others.
///
/// # Examples
///
/// ```
/// use slurm_client::JobShared;
///
/// assert_ne!(JobShared::No, JobShared::User);
/// ```
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum JobShared {
    /// The job has its nodes to itself.
    No,
    /// The job shares its nodes.
    Yes,
    /// The job shares its nodes with its owner's other jobs.
    User,
    /// The job shares its nodes with jobs of its security label.
    Mcs,
    /// A value this crate does not know.
    Other(u16),
}

/// The sockets, cores and threads a job asks for. `None` leaves the choice to Slurm.
///
/// # Examples
///
/// ```
/// use slurm_client::MultiCore;
///
/// assert_eq!(MultiCore::default().threads_per_core, None);
/// ```
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct MultiCore {
    /// Boards on each node.
    pub boards_per_node: Option<u16>,
    /// Sockets on each board.
    pub sockets_per_board: Option<u16>,
    /// Sockets on each node.
    pub sockets_per_node: Option<u16>,
    /// Cores on each socket.
    pub cores_per_socket: Option<u16>,
    /// Threads on each core.
    pub threads_per_core: Option<u16>,
    /// Tasks on each board.
    pub tasks_per_board: Option<u16>,
    /// Tasks on each socket.
    pub tasks_per_socket: Option<u16>,
    /// Tasks on each core.
    pub tasks_per_core: Option<u16>,
    /// The plane size of the `plane` task distribution.
    pub plane_size: Option<u16>,
}

/// What a job holds on each of its nodes, as Slurm's `job_resources_t`.
///
/// Per-node vectors run in the order of `nodes`. The run-length vectors pair up:
/// `cpu_array_value[i]` CPUs on each of `cpu_array_reps[i]` nodes, and `sockets_per_node[i]`
/// sockets of `cores_per_socket[i]` cores on each of `socket_core_reps[i]` nodes.
///
/// # Examples
///
/// ```no_run
/// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
/// for job in slurm.jobs().await?.records {
///     if let Some(resources) = job.resources {
///         println!("{} holds {} CPUs on {}", job.id, resources.cpu_count, resources.nodes);
///     }
/// }
/// # Ok(())
/// # }
/// ```
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JobResources {
    /// How many nodes the job holds.
    pub node_count: u32,
    /// How many CPUs the job holds.
    pub cpu_count: u32,
    /// How the job shares its nodes, as Slurm's `NODE_CR_*` value.
    pub node_req: u32,
    /// The nodes.
    pub nodes: Hostlist,
    /// Whether the job holds whole nodes, as Slurm's `WHOLE_NODE_*` bits.
    pub whole_node: u8,
    /// The threads per core the job uses, when it restricts them.
    pub threads_per_core: Option<u16>,
    /// The `SelectTypeParameters` in force, as Slurm's `CR_*` bits.
    pub select_type: u16,
    /// How many nodes in a row hold the matching `cpu_array_value`.
    pub cpu_array_reps: Vec<u32>,
    /// CPUs held on each node of a run.
    pub cpu_array_value: Vec<u16>,
    /// CPUs held on each node.
    pub cpus: Vec<u16>,
    /// CPUs the job's steps use on each node.
    pub cpus_used: Vec<u16>,
    /// Mebibytes of memory held on each node.
    pub memory_allocated: Vec<u64>,
    /// Mebibytes of memory the job's steps use on each node.
    pub memory_used: Vec<u64>,
    /// Sockets on each node of a run.
    pub sockets_per_node: Vec<u16>,
    /// Cores on each socket of a run.
    pub cores_per_socket: Vec<u16>,
    /// How many nodes in a row have that many sockets and cores.
    pub socket_core_reps: Vec<u32>,
    /// The cores the job holds, numbered across its nodes in order.
    pub cores: Vec<u32>,
    /// The cores the job's steps use.
    pub cores_used: Vec<u32>,
    /// The index, among the job's nodes, of the node its next step starts on. Slurm 25.11 and
    /// later.
    pub next_step_node_index: Option<u32>,
    /// The index of each of the job's nodes in the controller's node table, ascending. Slurm
    /// 25.11 and later.
    pub node_indices: Vec<u32>,
}

bitflags! {
    /// A job's switches, as the bits of Slurm's `job_info_t.bitflags`.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::JobFlags;
    ///
    /// assert!(JobFlags::CRON_JOB.bits() == 1 << 22);
    /// ```
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
    pub struct JobFlags: u64 {
        /// The job is killed when a dependency can never be met.
        const KILL_INVALID_DEPENDENCY = 1;
        /// The job stays queued when a dependency can never be met.
        const NO_KILL_INVALID_DEPENDENCY = 1 << 1;
        /// The job has a state directory.
        const HAS_STATE_DIR = 1 << 2;
        /// The backfill scheduler is testing the job.
        const BACKFILL_TEST = 1 << 3;
        /// The job's tasks use only the generic resources bound to their sockets.
        const GRES_ENFORCE_BIND = 1 << 4;
        /// The job is tested for an immediate start only.
        const TEST_NOW_ONLY = 1 << 5;
        /// The job's environment goes to the prolog.
        const SEND_ENV = 1 << 6;
        /// The job spreads over as many nodes as it can.
        const SPREAD_JOB = 1 << 8;
        /// The job takes as few nodes as it can.
        const USE_MIN_NODES = 1 << 9;
        /// The job is killed without waiting for its burst buffer.
        const KILL_HURRY = 1 << 10;
        /// The job's TRES strings were computed by the controller.
        const TRES_STR_CALC = 1 << 11;
        /// The job's federation siblings are being flushed.
        const SIB_JOB_FLUSH = 1 << 12;
        /// The job is a component of a heterogeneous job.
        const HET_JOB = 1 << 13;
        /// The user set the task count.
        const NTASKS_SET = 1 << 14;
        /// The user set the CPU count.
        const CPUS_SET = 1 << 15;
        /// The backfill scheduler tests the job against whole nodes.
        const BACKFILL_WHOLE_NODE_TEST = 1 << 16;
        /// The job has top priority for now.
        const TOP_PRIORITY_TMP = 1 << 17;
        /// The job no longer accrues age priority.
        const ACCRUE_OVER = 1 << 18;
        /// The job's tasks may use generic resources of any socket.
        const GRES_DISABLE_BIND = 1 << 19;
        /// The job has run before.
        const WAS_RUNNING = 1 << 20;
        /// The job's accrue time is to be reset.
        const RESET_ACCRUE_TIME = 1 << 21;
        /// scrontab submitted the job.
        const CRON_JOB = 1 << 22;
        /// The user set the memory.
        const MEM_SET = 1 << 23;
        /// The job runs under its user's default account.
        const USE_DEFAULT_ACCOUNT = 1 << 25;
        /// The job runs in the default partition.
        const USE_DEFAULT_PARTITION = 1 << 26;
        /// The job runs under the default QOS.
        const USE_DEFAULT_QOS = 1 << 27;
        /// The job runs under the default wckey.
        const USE_DEFAULT_WCKEY = 1 << 28;
        /// The job waits for another job.
        const DEPENDENT = 1 << 29;
        /// The job is drawn to reservations it may use.
        const MAGNETIC = 1 << 30;
        /// The controller chose the job's partition.
        const PARTITION_ASSIGNED = 1 << 31;
        /// The backfill scheduler has considered the job.
        const BACKFILL_SCHED = 1 << 32;
        /// The backfill scheduler considered the job in its last cycle.
        const BACKFILL_LAST = 1 << 33;
        /// The job's task count changed.
        const TASKS_CHANGED = 1 << 34;
        /// The job's script goes to the database.
        const SEND_SCRIPT = 1 << 35;
        /// The job's per-task licenses are to be reset.
        const RESET_LICENSES_TASK = 1 << 36;
        /// The job's licenses are to be reset.
        const RESET_LICENSES_JOB = 1 << 37;
        /// Each shared generic resource serves one task.
        const GRES_ONE_TASK_PER_SHARING = 1 << 38;
        /// Each shared generic resource may serve several tasks.
        const GRES_MULTIPLE_TASKS_PER_SHARING = 1 << 39;
        /// Tasks may share generic resources.
        const GRES_ALLOW_TASK_SHARING = 1 << 40;
    }
}

bitflags! {
    /// The events a job's owner is mailed about, as Slurm's `MAIL_*` bits.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::MailFlags;
    ///
    /// let on = MailFlags::END | MailFlags::FAIL;
    /// assert!(!on.contains(MailFlags::BEGIN));
    /// ```
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
    pub struct MailFlags: u16 {
        /// The job begins.
        const BEGIN = 1;
        /// The job ends.
        const END = 1 << 1;
        /// The job fails.
        const FAIL = 1 << 2;
        /// The job is requeued.
        const REQUEUE = 1 << 3;
        /// The job reaches its time limit.
        const TIME_100 = 1 << 4;
        /// The job reaches 90% of its time limit.
        const TIME_90 = 1 << 5;
        /// The job reaches 80% of its time limit.
        const TIME_80 = 1 << 6;
        /// The job reaches half its time limit.
        const TIME_50 = 1 << 7;
        /// The job's burst buffer finishes staging out.
        const STAGE_OUT = 1 << 8;
        /// Each array task mails on its own.
        const ARRAY_TASKS = 1 << 9;
        /// A dependency of the job can never be met.
        const INVALID_DEPENDENCY = 1 << 10;
    }
}
