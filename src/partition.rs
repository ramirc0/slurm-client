//! Partitions, as slurmctld reports them.

use std::time::Duration;

use bitflags::bitflags;

use crate::hostlist::Hostlist;
use crate::limit::Limit;
use crate::memory::Memory;
use crate::tres::Tres;

/// One partition, with every field of Slurm's `partition_info_t`.
///
/// A field is `None` where the partition leaves the value unset, which often means it inherits the
/// cluster-wide setting.
///
/// # Examples
///
/// ```no_run
/// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
/// use slurm_client::PartitionState;
///
/// for partition in slurm.partitions().await?.records {
///     if partition.state == PartitionState::Up {
///         println!("{} runs jobs on {}", partition.name, partition.nodes);
///     }
/// }
/// # Ok(())
/// # }
/// ```
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Partition {
    /// The partition's name.
    pub name: String,
    /// Default task binding, as Slurm's `CPU_BIND_*` bits. Zero is unset.
    pub cpu_bind: u32,
    /// How long a preempted job gets to end.
    pub grace_time: Duration,
    /// The longest time limit a job may ask for.
    pub max_time: Option<Limit<Duration>>,
    /// The time limit of a job that asks for none. `None` means `max_time`.
    pub default_time: Option<Limit<Duration>>,
    /// The most nodes one job may hold.
    pub max_nodes: Option<Limit<u32>>,
    /// The fewest nodes one job may hold.
    pub min_nodes: u32,
    /// How many nodes the partition has.
    pub total_nodes: u32,
    /// How many CPUs the partition has.
    pub total_cpus: u32,
    /// The memory of a job that asks for none.
    pub default_memory: Option<Memory>,
    /// The most CPUs a job may hold on one node.
    pub max_cpus_per_node: Option<Limit<u32>>,
    /// The most CPUs a job may hold on one socket.
    pub max_cpus_per_socket: Option<Limit<u32>>,
    /// The most memory a job may ask for.
    pub max_memory: Option<Memory>,
    /// The partition's switches.
    pub flags: PartitionFlags,
    /// Whether jobs share resources.
    pub oversubscribe: Oversubscribe,
    /// How far a job may run past its time limit before it is killed.
    pub over_time_limit: Option<Limit<Duration>>,
    /// How jobs here are preempted.
    pub preempt_mode: Option<PreemptMode>,
    /// The partition's factor in the multifactor priority.
    pub priority_job_factor: u16,
    /// The scheduling tier. Jobs in a higher tier are considered first.
    pub priority_tier: u16,
    /// Whether the partition takes and runs jobs.
    pub state: PartitionState,
    /// The partition's `SelectTypeParameters`, as Slurm's `CR_*` bits.
    pub select_type: u16,
    /// How long a node may take to resume from power saving.
    pub resume_timeout: Option<Limit<Duration>>,
    /// How long a node may take to suspend.
    pub suspend_timeout: Option<Limit<Duration>>,
    /// How long a node idles before it is suspended.
    pub suspend_time: Option<Limit<Duration>>,
    /// The accounts that may use the partition. Empty means all.
    pub allow_accounts: Vec<String>,
    /// The groups that may use the partition. Empty means all.
    pub allow_groups: Vec<String>,
    /// The nodes jobs may be submitted from. Empty means all.
    pub allow_alloc_nodes: Vec<String>,
    /// The QOSes that may use the partition. Empty means all.
    pub allow_qos: Vec<String>,
    /// The partition's own QOS.
    pub qos: Option<String>,
    /// The partition that takes jobs when this one is down.
    pub alternate: Option<String>,
    /// The accounts that may not use the partition.
    pub deny_accounts: Vec<String>,
    /// The QOSes that may not use the partition.
    pub deny_qos: Vec<String>,
    /// The partition's nodes.
    pub nodes: Hostlist,
    /// The nodesets named in the partition's `Nodes`.
    pub nodesets: Vec<String>,
    /// The index of each of the partition's nodes in the controller's node table, ascending.
    pub node_indices: Vec<u32>,
    /// The `TRESBillingWeights` setting.
    pub billing_weights: Option<String>,
    /// The topology the partition schedules by. Slurm 25.11 and later.
    pub topology: Option<String>,
    /// The partition's trackable resources, such as `cpu=64,mem=512G,node=2`.
    pub tres: Option<Tres>,
    /// Per-GPU defaults for jobs that ask for none.
    pub job_defaults: Vec<JobDefault>,
}

bitflags! {
    /// A partition's switches, as Slurm's `PART_FLAG_*`.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::PartitionFlags;
    ///
    /// let flags = PartitionFlags::DEFAULT | PartitionFlags::HIDDEN;
    /// assert!(flags.contains(PartitionFlags::DEFAULT));
    /// ```
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
    pub struct PartitionFlags: u32 {
        /// Jobs that name no partition go here.
        const DEFAULT = 1;
        /// Hidden from users outside its groups.
        const HIDDEN = 1 << 1;
        /// Root may not submit.
        const NO_ROOT = 1 << 2;
        /// Only root may submit.
        const ROOT_ONLY = 1 << 3;
        /// Jobs need a reservation.
        const REQUIRE_RESERVATION = 1 << 4;
        /// Jobs go to the least loaded nodes.
        const LEAST_LOADED_NODES = 1 << 5;
        /// A node runs one user's jobs at a time.
        const EXCLUSIVE_USER = 1 << 6;
        /// Nodes power down as soon as they idle.
        const POWER_DOWN_ON_IDLE = 1 << 7;
        /// A job gets a whole topology unit to itself. Slurm 25.11 and later.
        const EXCLUSIVE_TOPOLOGY = 1 << 16;
        /// The scheduler last failed to place a job here. Slurm 25.11 and later.
        const SCHEDULE_FAILED = 1 << 18;
        /// The partition's nodes were cleared for the scheduler. Slurm 25.11 and later.
        const SCHEDULE_CLEARED = 1 << 19;
    }
}

bitflags! {
    /// How jobs are preempted, as Slurm's `PREEMPT_MODE_*`. No bits set is `OFF`.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::PreemptMode;
    ///
    /// let mode = PreemptMode::SUSPEND | PreemptMode::GANG;
    /// assert!(mode.contains(PreemptMode::GANG));
    /// assert!(PreemptMode::empty().is_empty(), "preemption is off");
    /// ```
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
    pub struct PreemptMode: u16 {
        /// Preempted jobs are suspended.
        const SUSPEND = 1;
        /// Preempted jobs are requeued.
        const REQUEUE = 1 << 1;
        /// Preempted jobs are cancelled.
        const CANCEL = 1 << 3;
        /// Jobs within one QOS may preempt each other.
        const WITHIN = 1 << 14;
        /// Jobs take turns by time slice.
        const GANG = 1 << 15;
    }
}

/// Whether a partition takes and runs jobs.
///
/// # Examples
///
/// ```
/// use slurm_client::PartitionState;
///
/// assert_ne!(PartitionState::Up, PartitionState::Drain);
/// ```
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PartitionState {
    /// Takes jobs and runs them.
    Up,
    /// Takes jobs but runs none.
    Down,
    /// Runs its queued jobs but takes no more.
    Drain,
    /// Neither takes nor runs jobs.
    Inactive,
    /// A state this crate does not know, as Slurm numbers it.
    Unknown(u16),
}

/// Whether the jobs of a partition share resources, as its `OverSubscribe` setting.
///
/// # Examples
///
/// ```
/// use slurm_client::Oversubscribe;
///
/// assert_ne!(Oversubscribe::No, Oversubscribe::Force(4));
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Oversubscribe {
    /// Each job gets whole nodes.
    Exclusive,
    /// Each job gets its own resources.
    No,
    /// Up to this many jobs share a resource when they ask to.
    Yes(u16),
    /// Up to this many jobs share a resource, asked or not.
    Force(u16),
}

/// A default that a partition gives jobs per GPU.
///
/// # Examples
///
/// ```
/// use slurm_client::JobDefault;
///
/// assert_ne!(JobDefault::CpusPerGpu(8), JobDefault::MemoryPerGpu(8));
/// ```
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum JobDefault {
    /// CPUs for each GPU.
    CpusPerGpu(u64),
    /// Mebibytes of memory for each GPU.
    MemoryPerGpu(u64),
    /// A default this crate does not know.
    Unknown {
        /// Slurm's `JOB_DEF_*` number.
        kind: u16,
        /// Its value.
        value: u64,
    },
}
