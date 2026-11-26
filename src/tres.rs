//! Slurm's lists of trackable resources.

use std::fmt;

use crate::pack::NO_VAL64;

/// A list of trackable resources (TRES) with a count each.
///
/// Slurm writes totals as `cpu=4,mem=16G,gres/gpu:a100=2`. It writes a job's requests as
/// `cpu:4,gres/gpu:a100:2` in 23.11 and as `cpu=4,gres/gpu:a100=2` in later releases.
/// [`Tres::counts`] reads all of these forms.
///
/// # Examples
///
/// ```
/// use slurm_client::Tres;
///
/// let allocated = Tres::from("cpu=4,mem=16G,node=1,gres/gpu:a100=2");
/// assert_eq!(allocated.count_of("cpu")?, Some(4));
/// assert_eq!(allocated.count_of("mem")?, Some(16_384));
/// assert_eq!(allocated.count_of("gres/gpu:a100")?, Some(2));
/// assert_eq!(allocated.to_string(), "cpu=4,mem=16G,node=1,gres/gpu:a100=2");
/// # Ok::<(), slurm_client::TresError>(())
/// ```
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Tres(String);

/// One resource of a [`Tres`] list and its count.
///
/// # Examples
///
/// ```
/// use slurm_client::{Tres, TresCount};
///
/// let per_node = Tres::from("gres/gpu:a100:2");
/// assert_eq!(per_node.counts()?, [TresCount { resource: "gres/gpu:a100", count: 2 }]);
/// # Ok::<(), slurm_client::TresError>(())
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct TresCount<'a> {
    /// The resource as Slurm names it, such as `cpu`, `mem`, `gres/gpu` or `gres/gpu:a100`.
    pub resource: &'a str,
    /// How much of it. `mem` and burst buffers (`bb/...`) count mebibytes.
    pub count: u64,
}

/// One kind of trackable resource, as slurmdbd defines it. Accounting records name resources by
/// `id`, as in `1=8,2=16000,1001=2`. It prints as the resource's full name, such as `cpu` or
/// `gres/gpu`.
///
/// # Examples
///
/// ```no_run
/// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
/// let mut accounting = slurm.accounting().await?;
/// for resource in accounting.tres().await? {
///     println!("{} is {}/{:?}", resource.id, resource.kind, resource.name);
/// }
/// # Ok(())
/// # }
/// ```
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct TresKind {
    /// The number that accounting records use for the resource.
    pub id: u32,
    /// The resource's type, such as `cpu`, `mem` or `gres`.
    pub kind: String,
    /// The resource's name within its type, such as `gpu` for `gres/gpu`.
    pub name: Option<String>,
    /// How much of it the cluster has, when slurmdbd reports that.
    pub count: Option<u64>,
    /// How many seconds of it were allocated, in a usage report.
    pub allocated_seconds: u64,
}

/// A TRES list with a count that does not parse.
///
/// # Examples
///
/// ```
/// use slurm_client::Tres;
///
/// let error = Tres::from("cpu=4,mem=lots").counts().unwrap_err();
/// assert_eq!(error.to_string(), "bad TRES list \"cpu=4,mem=lots\": no count in \"mem=lots\"");
/// ```
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("bad TRES list {list:?}: no count in {entry:?}")]
pub struct TresError {
    list: String,
    entry: String,
}

impl Tres {
    /// The list as Slurm wrote it.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::Tres;
    ///
    /// assert_eq!(Tres::from("cpu=2").as_str(), "cpu=2");
    /// ```
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Whether the list names no resource.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::Tres;
    ///
    /// assert!(Tres::default().is_empty());
    /// assert!(!Tres::from("cpu=2").is_empty());
    /// ```
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Every resource with its count, in order. A request that names no count asks for one. A
    /// resource that slurmdbd lists as not measured, such as the energy of a job on a cluster
    /// without energy accounting, is left out.
    ///
    /// # Errors
    ///
    /// Fails on a count that is not a number with an optional `K`, `M`, `G`, `T` or `P` suffix.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::{Tres, TresCount};
    ///
    /// assert_eq!(
    ///     Tres::from("cpu=2,mem=2.50G").counts()?,
    ///     [
    ///         TresCount { resource: "cpu", count: 2 },
    ///         TresCount { resource: "mem", count: 2560 },
    ///     ]
    /// );
    /// assert_eq!(
    ///     Tres::from("gres/gpu:a100").counts()?,
    ///     [TresCount { resource: "gres/gpu:a100", count: 1 }]
    /// );
    /// # Ok::<(), slurm_client::TresError>(())
    /// ```
    pub fn counts(&self) -> Result<Vec<TresCount<'_>>, TresError> {
        if self.0.is_empty() {
            return Ok(Vec::new());
        }
        self.0
            .split(',')
            .filter_map(|entry| {
                let (resource, count) = match entry.rsplit_once('=') {
                    Some(split) => split,
                    None => match entry.rsplit_once(':') {
                        Some((resource, count))
                            if count.starts_with(|c: char| c.is_ascii_digit()) =>
                        {
                            (resource, count)
                        }
                        _ => (entry, "1"),
                    },
                };
                let megabytes = resource == "mem" || resource.starts_with("bb/");
                match scaled(count, megabytes) {
                    Some(NO_VAL64) => None,
                    Some(count) => Some(Ok(TresCount { resource, count })),
                    None => Some(Err(TresError {
                        list: self.0.clone(),
                        entry: entry.to_owned(),
                    })),
                }
            })
            .collect()
    }

    /// The list with each resource number replaced by its name, as in `cpu=8,mem=16000,gres/gpu=2`
    /// for `1=8,2=16000,1001=2`. slurmdbd's records name resources by number, and `kinds` is what
    /// [`Accounting::tres`](crate::Accounting::tres) returns. A number that `kinds` lacks stays
    /// as it is.
    ///
    /// Counts stay as slurmdbd wrote them. In a job's or step's allocated and requested lists,
    /// `mem` counts mebibytes, as [`Tres::counts`] reads it. In a step's usage lists it counts
    /// bytes.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
    /// use slurm_client::{JobId, JobQuery};
    ///
    /// let mut accounting = slurm.accounting().await?;
    /// let kinds = accounting.tres().await?;
    /// for job in accounting.jobs(&JobQuery::by_id([JobId(4242)])).await? {
    ///     if let Some(held) = &job.tres_alloc {
    ///         println!("{} held {}", job.id, held.named(&kinds));
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    #[must_use]
    pub fn named(&self, kinds: &[TresKind]) -> Self {
        let entries: Vec<String> = self
            .0
            .split(',')
            .map(|entry| {
                let named = entry.split_once('=').and_then(|(id, count)| {
                    let id: u32 = id.parse().ok()?;
                    let kind = kinds.iter().find(|kind| kind.id == id)?;
                    Some(format!("{kind}={count}"))
                });
                named.unwrap_or_else(|| entry.to_owned())
            })
            .collect();
        Self(entries.join(","))
    }

    /// The count of one resource, named in full. `gres/gpu` does not match `gres/gpu:a100`,
    /// because Slurm lists a typed resource beside its untyped total.
    ///
    /// # Errors
    ///
    /// Fails as [`Tres::counts`] does.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::Tres;
    ///
    /// let node = Tres::from("cpu=32,mem=350000M,gres/gpu=4,gres/gpu:a100=4");
    /// assert_eq!(node.count_of("gres/gpu")?, Some(4));
    /// assert_eq!(node.count_of("license/matlab")?, None);
    /// # Ok::<(), slurm_client::TresError>(())
    /// ```
    pub fn count_of(&self, resource: &str) -> Result<Option<u64>, TresError> {
        Ok(self
            .counts()?
            .into_iter()
            .find(|entry| entry.resource == resource)
            .map(|entry| entry.count))
    }
}

/// Reads a count such as `8`, `100M` or `2.50G`, where a suffix multiplies by a power of 1024.
/// With `megabytes`, the result counts mebibytes, so `M` multiplies by one.
pub(crate) fn scaled(count: &str, megabytes: bool) -> Option<u64> {
    let number = count.trim_end_matches(['K', 'M', 'G', 'T', 'P']);
    let power = match &count[number.len()..] {
        "" => 0,
        "K" => 1,
        "M" => 2,
        "G" => 3,
        "T" => 4,
        "P" => 5,
        _ => return None,
    };
    let power = if megabytes && power > 0 {
        power - 2
    } else {
        power
    };
    if !number
        .bytes()
        .all(|byte| byte.is_ascii_digit() || byte == b'.')
    {
        return None;
    }
    // A whole number stays exact. A float holds only 53 bits of it.
    if let (Ok(whole), Ok(power)) = (number.parse::<u64>(), u32::try_from(power)) {
        return whole.checked_mul(1024_u64.checked_pow(power)?);
    }
    let scaled = (number.parse::<f64>().ok()? * 1024_f64.powi(power)).round();
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        clippy::cast_precision_loss,
        reason = "the range check keeps the cast exact enough, and the digits carry no sign"
    )]
    (scaled < u64::MAX as f64).then_some(scaled as u64)
}

impl fmt::Display for TresKind {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match &self.name {
            Some(name) => write!(f, "{}/{name}", self.kind),
            None => f.write_str(&self.kind),
        }
    }
}

impl From<&str> for Tres {
    fn from(tres: &str) -> Self {
        Self(tres.to_owned())
    }
}

impl From<String> for Tres {
    fn from(tres: String) -> Self {
        Self(tres)
    }
}

impl fmt::Display for Tres {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn counts(tres: &str) -> Vec<(String, u64)> {
        Tres::from(tres)
            .counts()
            .unwrap()
            .into_iter()
            .map(|entry| (entry.resource.to_owned(), entry.count))
            .collect()
    }

    fn pairs(expected: &[(&str, u64)]) -> Vec<(String, u64)> {
        expected
            .iter()
            .map(|&(resource, count)| (resource.to_owned(), count))
            .collect()
    }

    #[test]
    fn totals_count_memory_in_mebibytes() {
        assert_eq!(
            counts("cpu=2,mem=100M,node=1,billing=2"),
            pairs(&[("cpu", 2), ("mem", 100), ("node", 1), ("billing", 2)])
        );
        assert_eq!(counts("mem=1.50T"), pairs(&[("mem", 1_572_864)]));
        assert_eq!(counts("bb/datawarp=2G"), pairs(&[("bb/datawarp", 2048)]));
        assert_eq!(counts("fs/disk=2G"), pairs(&[("fs/disk", 2 << 30)]));
        assert_eq!(counts(""), pairs(&[]));
    }

    #[test]
    fn requests_parse_in_the_form_of_either_release() {
        let expected = pairs(&[("cpu", 4), ("gres/gpu:a100", 2), ("license/iop1", 1)]);
        assert_eq!(counts("cpu:4,gres/gpu:a100:2,license/iop1:1"), expected);
        assert_eq!(counts("cpu=4,gres/gpu:a100=2,license/iop1=1"), expected);
        assert_eq!(counts("gres/gpu:2080"), pairs(&[("gres/gpu", 2080)]));
        assert_eq!(counts("gres/gpu"), pairs(&[("gres/gpu", 1)]));
    }

    #[test]
    fn whole_counts_are_exact_and_an_unmeasured_one_is_left_out() {
        assert_eq!(
            counts("fs/disk=9007199254740993"),
            pairs(&[("fs/disk", 9_007_199_254_740_993)])
        );
        assert_eq!(
            counts("1=4,3=18446744073709551614,4=1"),
            pairs(&[("1", 4), ("4", 1)])
        );
        assert!(Tres::from("fs/disk=18014398509481984K").counts().is_err());
    }

    #[test]
    fn numbers_become_names_and_unknown_ones_stay() {
        let kind = |id, kind: &str, name: Option<&str>| TresKind {
            id,
            kind: kind.to_owned(),
            name: name.map(str::to_owned),
            count: None,
            allocated_seconds: 0,
        };
        let kinds = [
            kind(1, "cpu", None),
            kind(2, "mem", None),
            kind(1001, "gres", Some("gpu")),
        ];
        let held = Tres::from("1=8,2=16000,3=18446744073709551614,1001=2").named(&kinds);
        assert_eq!(
            held.as_str(),
            "cpu=8,mem=16000,3=18446744073709551614,gres/gpu=2"
        );
        assert_eq!(
            counts(held.as_str()),
            pairs(&[("cpu", 8), ("mem", 16_000), ("gres/gpu", 2)])
        );
        let already = Tres::from("cpu=2,mem=100M");
        assert_eq!(already.named(&kinds), already);
        assert_eq!(Tres::default().named(&kinds), Tres::default());
    }

    #[test]
    fn bad_counts_fail() {
        for bad in [
            "cpu=",
            "cpu=two",
            "cpu=-1",
            "cpu=2X",
            "mem=1e400G",
            "cpu=1,,mem=1M=",
        ] {
            assert!(Tres::from(bad).counts().is_err(), "{bad}");
        }
    }

    proptest::proptest! {
        #[test]
        fn a_rendered_list_reads_back_in_both_formats(
            entries in proptest::collection::vec(("[a-z]{1,5}(/[a-z]{1,4})?", 0..NO_VAL64), 0..6),
            separator in "[=:]",
        ) {
            let megabytes = |name: &str| name == "mem" || name.starts_with("bb/");
            proptest::prop_assume!(entries.iter().all(|(name, _)| !megabytes(name)));
            let list: Vec<String> = entries
                .iter()
                .map(|(name, count)| format!("{name}{separator}{count}"))
                .collect();
            proptest::prop_assert_eq!(counts(&list.join(",")), entries);
        }

        #[test]
        fn any_list_is_read_or_refused(list in ".*") {
            let _ = Tres::from(list).counts();
        }
    }
}
