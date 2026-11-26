//! The priority of pending jobs, as slurmctld's priority plugin reports it.

use crate::job::JobId;
use crate::user::Uid;

/// How one pending job got its priority in one partition, as `sprio` shows it. A job that waits
/// in several partitions has a record for each.
///
/// # Examples
///
/// ```no_run
/// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
/// use slurm_client::Priority;
///
/// for job in slurm.priorities().await? {
///     match job.priority {
///         Priority::Fixed(priority) => println!("{} is pinned at {priority}", job.job_id),
///         Priority::Weighed(factors) => println!("{} has aged {}", job.job_id, factors.age),
///     }
/// }
/// # Ok(())
/// # }
/// ```
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq)]
pub struct JobPriority {
    /// The job.
    pub job_id: JobId,
    /// The job's owner.
    pub user_id: Uid,
    /// The job's account.
    pub account: Option<String>,
    /// The partition the priority holds in.
    pub partition: Option<String>,
    /// The job's QOS.
    pub qos: Option<String>,
    /// Where the priority comes from.
    pub priority: Priority,
}

/// Where a job's priority comes from.
///
/// # Examples
///
/// ```
/// use slurm_client::Priority;
///
/// let pinned = Priority::Fixed(77.0);
/// assert!(matches!(pinned, Priority::Fixed(priority) if priority > 0.0));
/// ```
#[derive(Clone, Debug, PartialEq)]
pub enum Priority {
    /// An administrator set it, so no factor applies.
    Fixed(f64),
    /// The priority plugin weighed the job's factors.
    Weighed(PriorityFactors),
}

/// The parts of a job's priority, each with its `PriorityWeight*` setting applied.
///
/// # Examples
///
/// ```no_run
/// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
/// use slurm_client::Priority;
///
/// for job in slurm.priorities().await? {
///     if let Priority::Weighed(factors) = job.priority {
///         println!("{} fair share {}", job.job_id, factors.fair_share);
///     }
/// }
/// # Ok(())
/// # }
/// ```
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq)]
pub struct PriorityFactors {
    /// From how long the job has waited.
    pub age: f64,
    /// From the association's priority.
    pub association: f64,
    /// From the association's fair share.
    pub fair_share: f64,
    /// From the job's size.
    pub job_size: f64,
    /// From the partition.
    pub partition: f64,
    /// From the QOS.
    pub qos: f64,
    /// From the site factor plugin or an administrator.
    pub site: i64,
    /// The job's nice value, which is subtracted.
    pub nice: i64,
    /// From each trackable resource the job asks for.
    pub tres: Vec<TresPriority>,
}

/// The part of a job's priority that comes from one trackable resource.
///
/// # Examples
///
/// ```
/// use slurm_client::TresPriority;
///
/// let cpu = TresPriority { name: "cpu".to_owned(), priority: 25.0, weight: 50.0 };
/// assert!(cpu.priority <= cpu.weight);
/// ```
#[derive(Clone, Debug, PartialEq)]
pub struct TresPriority {
    /// The resource, such as `cpu` or `gres/gpu`.
    pub name: String,
    /// The priority it adds, with the weight applied.
    pub priority: f64,
    /// Its weight in `PriorityWeightTRES`.
    pub weight: f64,
}
