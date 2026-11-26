//! The records a controller returns for one kind of thing.

use std::time::SystemTime;

/// Every record of one kind, with the time the controller last changed any of them.
///
/// # Examples
///
/// ```no_run
/// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
/// let partitions = slurm.partitions().await?;
/// println!("{} partitions as of {:?}", partitions.records.len(), partitions.updated);
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Listing<T> {
    /// When the controller last changed a record of this kind.
    pub updated: SystemTime,
    /// The records.
    pub records: Vec<T>,
}

/// A `time_t` as an instant. Times before 1970 read as 1970.
pub(crate) fn instant(seconds: i64) -> SystemTime {
    SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(u64::try_from(seconds).unwrap_or(0))
}

/// An instant as a `time_t`. Instants before 1970 pack as 1970.
pub(crate) fn seconds_since_epoch(time: SystemTime) -> i64 {
    time.duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |since| {
            i64::try_from(since.as_secs()).unwrap_or(i64::MAX)
        })
}
