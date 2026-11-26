//! The changes a caller asks for in a job the controller holds.

use std::time::{Duration, SystemTime};

use crate::limit::Limit;
use crate::rpc::job_description::JobDescription;

/// Changes to a job, for [`Client::update`](crate::Client::update). A setting left out keeps the
/// value the job has. The controller decides who may change what: an owner may lower a job's
/// time limit, and only an operator may raise it.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
///
/// use slurm_client::{JobUpdate, Limit};
///
/// let changes = JobUpdate::default()
///     .name("align-2")
///     .time_limit(Limit::Finite(Duration::from_secs(3600)));
/// assert_ne!(changes, JobUpdate::default());
/// ```
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct JobUpdate(pub(crate) JobDescription);

impl JobUpdate {
    /// Renames the job.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::JobUpdate;
    ///
    /// let changes = JobUpdate::default().name("align-2");
    /// ```
    #[must_use]
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.0.name = Some(name.into());
        self
    }

    /// Moves the job to a partition, or to the first that can run it of several separated by
    /// commas.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::JobUpdate;
    ///
    /// let changes = JobUpdate::default().partition("12hours,5days");
    /// ```
    #[must_use]
    pub fn partition(mut self, partition: impl Into<String>) -> Self {
        self.0.partition = Some(partition.into());
        self
    }

    /// Sets the job's time limit. Slurm counts it in whole minutes, so seconds beyond a minute
    /// are dropped.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::Duration;
    ///
    /// use slurm_client::{JobUpdate, Limit};
    ///
    /// let changes = JobUpdate::default().time_limit(Limit::Finite(Duration::from_secs(1800)));
    /// let unlimited = JobUpdate::default().time_limit(Limit::Unlimited);
    /// ```
    #[must_use]
    pub fn time_limit(mut self, limit: Limit<Duration>) -> Self {
        self.0.time_limit = Some(limit);
        self
    }

    /// Sets the job's nice value. Positive lowers its priority, and only an operator may set a
    /// negative one.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::JobUpdate;
    ///
    /// let changes = JobUpdate::default().nice(100);
    /// ```
    #[must_use]
    pub fn nice(mut self, nice: i32) -> Self {
        self.0.nice = Some(nice);
        self
    }

    /// Sets the job's priority, which only an operator may raise. Zero holds the job.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::JobUpdate;
    ///
    /// let changes = JobUpdate::default().priority(5000);
    /// ```
    #[must_use]
    pub fn priority(mut self, priority: u32) -> Self {
        self.0.priority = Some(Limit::Finite(priority));
        self
    }

    /// Charges the job to another account.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::JobUpdate;
    ///
    /// let changes = JobUpdate::default().account("zlab");
    /// ```
    #[must_use]
    pub fn account(mut self, account: impl Into<String>) -> Self {
        self.0.account = Some(account.into());
        self
    }

    /// Gives the job another quality of service.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::JobUpdate;
    ///
    /// let changes = JobUpdate::default().qos("long");
    /// ```
    #[must_use]
    pub fn qos(mut self, qos: impl Into<String>) -> Self {
        self.0.qos = Some(qos.into());
        self
    }

    /// Sets the job's comment.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::JobUpdate;
    ///
    /// let changes = JobUpdate::default().comment("rerun of 4242");
    /// ```
    #[must_use]
    pub fn comment(mut self, comment: impl Into<String>) -> Self {
        self.0.comment = Some(comment.into());
        self
    }

    /// Keeps the job from starting before `time`.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::{Duration, SystemTime};
    ///
    /// use slurm_client::JobUpdate;
    ///
    /// let tonight = SystemTime::now() + Duration::from_secs(8 * 3600);
    /// let changes = JobUpdate::default().begin(tonight);
    /// ```
    #[must_use]
    pub fn begin(mut self, time: SystemTime) -> Self {
        self.0.begin_time = Some(time);
        self
    }
}
