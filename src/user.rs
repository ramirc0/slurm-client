//! Who owns what, as the numbers the cluster knows users by.

use std::fmt;

/// A user's numeric ID on the cluster.
///
/// # Examples
///
/// ```
/// use slurm_client::Uid;
///
/// assert_eq!(Uid(1000).to_string(), "1000");
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Uid(pub u32);

impl fmt::Display for Uid {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        self.0.fmt(f)
    }
}
