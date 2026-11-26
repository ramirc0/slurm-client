//! The versions of Slurm's protocol this crate speaks.

/// A version of Slurm's protocol. A server answers in the client's version and accepts clients up to
/// three releases older than itself, so each version here serves four server releases.
///
/// # Examples
///
/// ```
/// use slurm_client::Protocol;
///
/// assert_eq!(Protocol::V23_11.number(), 0x2800);
/// assert!(Protocol::V25_11 > Protocol::V23_11);
/// ```
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Protocol {
    /// Slurm 23.11's, which servers from 23.11 through 25.05 accept.
    V23_11,
    /// Slurm 25.11's, which servers from 25.11 through 27.05 accept.
    V25_11,
}

impl Protocol {
    /// Every version, newest first, in the order a client tries them.
    pub const NEWEST_FIRST: [Self; 2] = [Self::V25_11, Self::V23_11];

    /// The version as Slurm numbers it on the wire.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::Protocol;
    ///
    /// assert_eq!(Protocol::V23_11.number(), 40 << 8);
    /// ```
    pub fn number(self) -> u16 {
        match self {
            Self::V23_11 => 40 << 8,
            Self::V25_11 => 44 << 8,
        }
    }
}
