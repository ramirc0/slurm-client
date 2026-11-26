//! A bound that Slurm may leave open.

/// A limit that is either a value or Slurm's `INFINITE`.
///
/// # Examples
///
/// ```
/// use slurm_client::Limit;
///
/// let max_nodes = Limit::Finite(4);
/// assert_eq!(max_nodes.finite(), Some(4));
/// assert_eq!(Limit::<u32>::Unlimited.finite(), None);
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Limit<T> {
    /// No bound.
    Unlimited,
    /// A bound.
    Finite(T),
}

impl<T> Limit<T> {
    /// The bound, or `None` when there is none.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::Limit;
    ///
    /// assert_eq!(Limit::Finite(30).finite(), Some(30));
    /// ```
    pub fn finite(self) -> Option<T> {
        match self {
            Self::Unlimited => None,
            Self::Finite(value) => Some(value),
        }
    }

    /// The same limit with its bound converted.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::Limit;
    ///
    /// assert_eq!(Limit::Finite(2).map(|minutes| minutes * 60), Limit::Finite(120));
    /// ```
    pub fn map<U>(self, convert: impl FnOnce(T) -> U) -> Limit<U> {
        match self {
            Self::Unlimited => Limit::Unlimited,
            Self::Finite(value) => Limit::Finite(convert(value)),
        }
    }
}
