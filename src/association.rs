//! Associations: the accounts, and the users in them, that slurmdbd charges jobs to.

use std::time::Duration;

use bitflags::bitflags;

use crate::limit::Limit;
use crate::share::RawShares;
use crate::tres::Tres;
use crate::user::Uid;

/// One account on a cluster, or one user in an account, with every field of Slurm's
/// `slurmdb_assoc_rec_t`.
///
/// A count or time limit that nobody set is [`Limit::Unlimited`]. An account's `max_*` limits
/// also hold for the users in it, so slurmdbd fills them in on each user. TRES lists name resources by number, as in
/// `1=8,2=16000`. [`Accounting::tres`](crate::Accounting::tres) lists what each number stands
/// for.
///
/// # Examples
///
/// ```no_run
/// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
/// let mut accounting = slurm.accounting().await?;
/// for association in accounting.associations().await? {
///     if let Some(user) = &association.user {
///         println!("{user} runs in {:?}, at most {:?} jobs", association.account, association.max_jobs);
///     }
/// }
/// # Ok(())
/// # }
/// ```
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Association {
    /// The association's number.
    pub id: u32,
    /// The cluster it holds on.
    pub cluster: Option<String>,
    /// The account.
    pub account: Option<String>,
    /// The user, when this is a user in the account and not the account itself.
    pub user: Option<String>,
    /// That user's numeric ID. slurmdbd knows users by name and sends none.
    pub user_id: Option<Uid>,
    /// The partition, for an association that holds in one partition only.
    pub partition: Option<String>,
    /// The account above an account. A user's association has none, because its `account` is
    /// the one above.
    pub parent_account: Option<String>,
    /// The number of the association above.
    pub parent_id: Option<u32>,
    /// The account tree down to this association, such as `/lab/0-alice/`.
    pub lineage: Option<String>,
    /// A comment on the association.
    pub comment: Option<String>,
    /// Whether this is the user's default account.
    pub is_default: bool,
    /// What else is true of the association.
    pub flags: AssociationFlags,
    /// The fair-share shares it was given.
    pub raw_shares: Option<RawShares>,
    /// A priority added to each of its jobs.
    pub priority: Option<u32>,
    /// The number of the quality of service its jobs get unless they ask for one.
    pub default_qos_id: Option<u32>,
    /// The numbers of the qualities of service its jobs may ask for.
    pub qos_ids: Vec<u32>,
    /// `GrpTRES`: the resources its running jobs may hold together.
    pub group_tres: Option<Tres>,
    /// `GrpTRESMins`: the resource minutes its jobs may use in all.
    pub group_tres_minutes: Option<Tres>,
    /// `GrpTRESRunMins`: the resource minutes its running jobs may still have ahead of them.
    pub group_tres_running_minutes: Option<Tres>,
    /// `GrpJobs`: how many of its jobs may run at once.
    pub group_jobs: Option<Limit<u32>>,
    /// `GrpJobsAccrue`: how many of its pending jobs may gain age priority at once.
    pub group_jobs_accruing: Option<Limit<u32>>,
    /// `GrpSubmitJobs`: how many of its jobs may run or wait at once.
    pub group_submitted_jobs: Option<Limit<u32>>,
    /// `GrpWall`: the wall time its jobs may use in all.
    pub group_wall: Option<Limit<Duration>>,
    /// `MaxTRESPerJob`: the resources one job may hold.
    pub max_tres_per_job: Option<Tres>,
    /// `MaxTRESPerNode`: the resources one job may hold on each node.
    pub max_tres_per_node: Option<Tres>,
    /// `MaxTRESMinsPerJob`: the resource minutes one job may use.
    pub max_tres_minutes_per_job: Option<Tres>,
    /// `MaxTRESRunMins`: the resource minutes each user's running jobs may still have ahead of
    /// them.
    pub max_tres_running_minutes: Option<Tres>,
    /// `MaxJobs`: how many jobs each user may run at once.
    pub max_jobs: Option<Limit<u32>>,
    /// `MaxJobsAccrue`: how many pending jobs of each user may gain age priority at once.
    pub max_jobs_accruing: Option<Limit<u32>>,
    /// `MaxSubmitJobs`: how many jobs each user may have running or waiting at once.
    pub max_submitted_jobs: Option<Limit<u32>>,
    /// `MaxWallDurationPerJob`: the longest time limit a job may ask for.
    pub max_wall_per_job: Option<Limit<Duration>>,
    /// `MinPrioThreshold`: the priority a job needs before it may hold resources for a later
    /// start.
    pub min_priority_threshold: Option<Limit<u32>>,
}

bitflags! {
    /// What else is true of an association, as Slurm's `ASSOC_FLAG_*` bits.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::AssociationFlags;
    ///
    /// assert!(!AssociationFlags::empty().contains(AssociationFlags::DELETED));
    /// ```
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
    pub struct AssociationFlags: u32 {
        /// The association was deleted.
        const DELETED = 1;
        /// Slurm's `ASSOC_FLAG_NO_UPDATE`.
        const NO_UPDATE = 1 << 1;
        /// Slurm's `ASSOC_FLAG_EXACT`, which a lookup sets to match the partition exactly.
        const EXACT = 1 << 2;
        /// The user is no coordinator of the account. Slurm 25.11 and later.
        const NOT_COORDINATOR = 1 << 3;
        /// The user is a coordinator of the account. Slurm 25.11 and later.
        const COORDINATOR = 1 << 16;
        /// slurmdbd created the association with the cluster, as it does for the root user. Slurm
        /// 25.11 and later.
        const BLOCK_ADD = 1 << 17;
    }
}
