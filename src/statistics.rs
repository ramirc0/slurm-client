//! The controller's own counters, as `sdiag` shows them.

use std::time::{Duration, SystemTime};

use crate::hostlist::Hostlist;
use crate::message::MessageType;
use crate::user::Uid;

/// What slurmctld counts about itself: its threads, its jobs, its two schedulers and the calls it
/// has served. It holds every field of Slurm's `stats_info_response_msg_t`.
///
/// # Examples
///
/// ```no_run
/// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
/// let statistics = slurm.statistics().await?;
/// println!("{} jobs pending", statistics.jobs_pending);
/// println!("last backfill cycle took {:?}", statistics.backfill.cycle_last);
/// # Ok(())
/// # }
/// ```
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Statistics {
    /// When the controller took these numbers.
    pub taken: Option<SystemTime>,
    /// When the counters last started from zero.
    pub since: Option<SystemTime>,
    /// How many threads serve calls.
    pub server_threads: u32,
    /// How many messages wait to go out to nodes.
    pub agent_queue_size: u32,
    /// How many agents send those messages.
    pub agents: u32,
    /// How many threads the agents run.
    pub agent_threads: u32,
    /// How many records wait to go to slurmdbd.
    pub dbd_agent_queue_size: u32,
    /// How long 1000 calls to `gettimeofday` took when the controller started.
    pub gettimeofday_latency: Duration,
    /// Jobs submitted since the counters started.
    pub jobs_submitted: u32,
    /// Jobs started since then.
    pub jobs_started: u32,
    /// Jobs completed since then.
    pub jobs_completed: u32,
    /// Jobs cancelled since then.
    pub jobs_canceled: u32,
    /// Jobs failed since then.
    pub jobs_failed: u32,
    /// Jobs pending at `job_states_time`.
    pub jobs_pending: u32,
    /// Jobs running at `job_states_time`.
    pub jobs_running: u32,
    /// When the pending and running jobs were counted.
    pub job_states_time: Option<SystemTime>,
    /// The main scheduler.
    pub scheduler: SchedulerStatistics,
    /// The backfill scheduler.
    pub backfill: BackfillStatistics,
    /// The calls served, by message type.
    pub rpcs_by_type: Vec<MessageStatistics>,
    /// The calls served, by caller.
    pub rpcs_by_user: Vec<UserStatistics>,
    /// How many messages of each type wait to go out.
    pub pending_rpcs: Vec<PendingRpcs>,
    /// The messages that wait to go out, with their destinations.
    pub queued_rpcs: Vec<QueuedRpc>,
}

/// The main scheduler's counters. The sums divide by `cycles` to give means.
///
/// # Examples
///
/// ```no_run
/// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
/// let scheduler = slurm.statistics().await?.scheduler;
/// if let Some(mean) = scheduler.cycle_sum.checked_div(scheduler.cycles) {
///     println!("a cycle takes {mean:?} on average");
/// }
/// # Ok(())
/// # }
/// ```
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchedulerStatistics {
    /// The longest cycle.
    pub cycle_max: Duration,
    /// The last cycle.
    pub cycle_last: Duration,
    /// All cycles together.
    pub cycle_sum: Duration,
    /// How many cycles ran.
    pub cycles: u32,
    /// How many jobs all cycles looked at.
    pub depth_sum: u32,
    /// How many jobs waited at the last cycle.
    pub queue_length: u32,
    /// Why cycles ended.
    pub exits: SchedulerExits,
}

/// How many main scheduler cycles ended for each reason.
///
/// # Examples
///
/// ```no_run
/// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
/// let exits = slurm.statistics().await?.scheduler.exits;
/// println!("{} cycles reached the end of the queue", exits.end_of_queue);
/// # Ok(())
/// # }
/// ```
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SchedulerExits {
    /// It reached the end of the queue.
    pub end_of_queue: u32,
    /// It hit `default_queue_depth`.
    pub default_queue_depth: u32,
    /// It hit `sched_max_job_start`.
    pub max_job_start: u32,
    /// Jobs were blocked on licenses.
    pub licenses: u32,
    /// It hit `max_rpc_cnt`.
    pub max_rpc_count: u32,
    /// It ran for `max_sched_time`.
    pub max_sched_time: u32,
}

/// The backfill scheduler's counters. The sums divide by `cycles` to give means.
///
/// # Examples
///
/// ```no_run
/// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
/// let backfill = slurm.statistics().await?.backfill;
/// println!("{} jobs backfilled, last cycle at {:?}", backfill.backfilled_jobs, backfill.last_cycle);
/// # Ok(())
/// # }
/// ```
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BackfillStatistics {
    /// Whether a cycle was running when the numbers were taken.
    pub active: bool,
    /// Jobs it started since the controller started.
    pub backfilled_jobs: u32,
    /// Jobs it started since the counters started.
    pub last_backfilled_jobs: u32,
    /// Heterogeneous job components it started.
    pub backfilled_het_jobs: u32,
    /// How many cycles ran.
    pub cycles: u32,
    /// All cycles together.
    pub cycle_sum: Duration,
    /// The last cycle.
    pub cycle_last: Duration,
    /// The longest cycle.
    pub cycle_max: Duration,
    /// When the last cycle started.
    pub last_cycle: Option<SystemTime>,
    /// How many jobs the last cycle looked at.
    pub last_depth: u32,
    /// How many of those it tried to schedule.
    pub last_depth_try: u32,
    /// How many jobs all cycles looked at.
    pub depth_sum: u32,
    /// How many of those they tried to schedule.
    pub depth_try_sum: u32,
    /// How many jobs waited at the last cycle.
    pub queue_length: u32,
    /// The queue lengths of all cycles together.
    pub queue_length_sum: u32,
    /// How many time slots the last cycle tracked.
    pub table_size: u32,
    /// The table sizes of all cycles together.
    pub table_size_sum: u32,
    /// Why cycles ended.
    pub exits: BackfillExits,
}

/// How many backfill cycles ended for each reason.
///
/// # Examples
///
/// ```no_run
/// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
/// let exits = slurm.statistics().await?.backfill.exits;
/// println!("{} cycles ran out of time", exits.max_time);
/// # Ok(())
/// # }
/// ```
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BackfillExits {
    /// It reached the end of the queue.
    pub end_of_queue: u32,
    /// It hit `bf_max_job_start`.
    pub max_job_start: u32,
    /// It hit `bf_max_job_test`.
    pub max_job_test: u32,
    /// The system's state changed under it.
    pub state_changed: u32,
    /// It hit `bf_node_space_size`.
    pub node_space_size: u32,
    /// It ran for `bf_max_time`.
    pub max_time: u32,
}

/// The calls of one message type that the controller has served.
///
/// # Examples
///
/// ```no_run
/// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
/// for rpc in slurm.statistics().await?.rpcs_by_type {
///     println!("{}: {} calls in {:?}", rpc.message, rpc.count, rpc.time);
/// }
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct MessageStatistics {
    /// The message type.
    pub message: MessageType,
    /// How many calls.
    pub count: u32,
    /// How long they took together.
    pub time: Duration,
    /// How the controller queues calls of this type. Slurm 25.11 and later, when the controller
    /// queues calls.
    pub queue: Option<RpcQueueStatistics>,
}

/// How the controller queues the calls of one message type, with what Slurm's `sdiag` shows of
/// its RPC queue.
///
/// # Examples
///
/// ```no_run
/// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
/// for rpc in slurm.statistics().await?.rpcs_by_type {
///     if let Some(queue) = rpc.queue {
///         println!("{}: {} waiting, {} dropped", rpc.message, queue.queued, queue.dropped);
///     }
/// }
/// # Ok(())
/// # }
/// ```
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct RpcQueueStatistics {
    /// How many calls wait in the queue.
    pub queued: u16,
    /// How many calls the controller dropped because the queue was full.
    pub dropped: u64,
    /// How many calls the last cycle served.
    pub cycle_last: u16,
    /// The most calls one cycle served.
    pub cycle_max: u16,
}

/// The calls of one user that the controller has served.
///
/// # Examples
///
/// ```no_run
/// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
/// for caller in slurm.statistics().await?.rpcs_by_user {
///     println!("{}: {} calls in {:?}", caller.user, caller.count, caller.time);
/// }
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct UserStatistics {
    /// The caller.
    pub user: Uid,
    /// How many calls.
    pub count: u32,
    /// How long they took together.
    pub time: Duration,
}

/// How many messages of one type wait to go out to nodes.
///
/// # Examples
///
/// ```no_run
/// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
/// for pending in slurm.statistics().await?.pending_rpcs {
///     println!("{} {} wait", pending.count, pending.message);
/// }
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PendingRpcs {
    /// The message type.
    pub message: MessageType,
    /// How many wait.
    pub count: u32,
}

/// One message that waits to go out to nodes.
///
/// # Examples
///
/// ```no_run
/// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
/// for queued in slurm.statistics().await?.queued_rpcs {
///     println!("{} waits for {}", queued.message, queued.nodes);
/// }
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct QueuedRpc {
    /// The message type.
    pub message: MessageType,
    /// The nodes it goes to.
    pub nodes: Hostlist,
}
