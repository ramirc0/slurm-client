//! Fair-share data, as slurmctld's association manager reports it.

use crate::limit::Limit;

/// The fair-share standing of every association the caller may see, as `sshare` shows it.
///
/// # Examples
///
/// ```no_run
/// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
/// let shares = slurm.shares().await?;
/// for association in shares.associations.iter().filter(|association| association.is_user) {
///     println!("{}: {:?}", association.name, association.fair_share);
/// }
/// # Ok(())
/// # }
/// ```
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq)]
pub struct Shares {
    /// The sum of the raw shares of all associations.
    pub total_shares: u64,
    /// The associations, each account before its children.
    pub associations: Vec<AssociationShares>,
}

/// The fair-share standing of one account, or of one user in an account, with every field of
/// Slurm's `assoc_shares_object_t`. A fraction is `None` where Slurm computes none, as for the
/// root account.
///
/// # Examples
///
/// ```no_run
/// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
/// use slurm_client::RawShares;
///
/// for association in slurm.shares().await?.associations {
///     if association.raw_shares == Some(RawShares::Parent) {
///         println!("{} shares with its account", association.name);
///     }
/// }
/// # Ok(())
/// # }
/// ```
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq)]
pub struct AssociationShares {
    /// The association's ID in the accounting database.
    pub id: u32,
    /// The cluster.
    pub cluster: Option<String>,
    /// The user's name, or the account's.
    pub name: String,
    /// The account above. For a user it is the user's account.
    pub parent: Option<String>,
    /// The partition, for an association that holds in one partition only.
    pub partition: Option<String>,
    /// Whether this is a user in an account and not an account.
    pub is_user: bool,
    /// The shares it was given.
    pub raw_shares: Option<RawShares>,
    /// Its shares as a fraction of its siblings' shares.
    pub normalized_shares: Option<f64>,
    /// Its usage, decayed over time.
    pub raw_usage: u64,
    /// Its usage as a fraction of all usage.
    pub normalized_usage: Option<f64>,
    /// Its usage as the fair-share algorithm counts it.
    pub effective_usage: Option<f64>,
    /// Its fair-share factor, from zero to one.
    pub fair_share: Option<f64>,
    /// Its fair-share standing among its siblings, under the Fair Tree algorithm.
    pub level_fair_share: Option<f64>,
    /// Its limit and usage of each trackable resource.
    pub tres: Vec<TresShares>,
}

/// The shares given to an association.
///
/// # Examples
///
/// ```
/// use slurm_client::RawShares;
///
/// assert_ne!(RawShares::Count(1), RawShares::Parent);
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum RawShares {
    /// A number of shares.
    Count(u32),
    /// It shares its parent account's standing.
    Parent,
}

/// One association's limit and usage of one trackable resource.
///
/// # Examples
///
/// ```no_run
/// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
/// for association in slurm.shares().await?.associations {
///     for tres in association.tres.iter().filter(|tres| tres.name == "cpu") {
///         println!("{} used {} CPU seconds", association.name, tres.raw_usage);
///     }
/// }
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug, PartialEq)]
pub struct TresShares {
    /// The resource, such as `cpu` or `gres/gpu`.
    pub name: String,
    /// What its running jobs may still use, in units of the resource times seconds.
    pub running_seconds: u64,
    /// The `GrpTRESMins` limit.
    pub group_minutes: Option<Limit<u64>>,
    /// Its usage in units of the resource times seconds, decayed over time.
    pub raw_usage: f64,
}
