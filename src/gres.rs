//! Slurm's lists of generic resources.

use std::fmt;

use crate::tres::scaled;

/// A list of generic resources (GRES), such as `gpu:a100:2(IDX:0,2),shard:8`.
///
/// # Examples
///
/// ```
/// use slurm_client::Gres;
///
/// let used = Gres::from("gpu:a100:2(IDX:0,2),shard:8");
/// let entries = used.entries()?;
/// assert_eq!(entries[0].name, "gpu");
/// assert_eq!(entries[0].kind, Some("a100"));
/// assert_eq!(entries[0].count, 2);
/// assert_eq!(entries[0].detail, Some("IDX:0,2"));
/// assert_eq!(entries[1].count, 8);
/// assert_eq!(used.to_string(), "gpu:a100:2(IDX:0,2),shard:8");
/// # Ok::<(), slurm_client::GresError>(())
/// ```
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Gres(String);

/// One resource of a [`Gres`] list.
///
/// # Examples
///
/// ```
/// use slurm_client::{Gres, GresEntry};
///
/// assert_eq!(
///     Gres::from("gpu:4").entries()?,
///     [GresEntry { name: "gpu", kind: None, count: 4, detail: None }]
/// );
/// # Ok::<(), slurm_client::GresError>(())
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct GresEntry<'a> {
    /// The resource, such as `gpu` or `shard`.
    pub name: &'a str,
    /// The type, such as `a100` or a MIG profile, when the site sets one.
    pub kind: Option<&'a str>,
    /// How many.
    pub count: u64,
    /// The text in parentheses, such as `IDX:0,2` or `S:0-1`.
    pub detail: Option<&'a str>,
}

/// A GRES list that does not parse.
///
/// # Examples
///
/// ```
/// use slurm_client::Gres;
///
/// let error = Gres::from("gpu:2(IDX:0").entries().unwrap_err();
/// assert_eq!(error.to_string(), "bad GRES list \"gpu:2(IDX:0\": unclosed parenthesis");
/// ```
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("bad GRES list {list:?}: {reason}")]
pub struct GresError {
    list: String,
    reason: &'static str,
}

impl Gres {
    /// The list as Slurm wrote it.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::Gres;
    ///
    /// assert_eq!(Gres::from("gpu:4").as_str(), "gpu:4");
    /// ```
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Whether the list names no resource. Slurm writes `N/A` for a node that drains none.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::Gres;
    ///
    /// assert!(Gres::from("N/A").is_empty());
    /// assert!(!Gres::from("gpu:4").is_empty());
    /// ```
    pub fn is_empty(&self) -> bool {
        matches!(self.0.as_str(), "" | "N/A" | "(null)")
    }

    /// Every resource, in order. The grammar is `name[:type][:no_consume][:count][(detail)]`,
    /// and an entry without a count holds one.
    ///
    /// # Errors
    ///
    /// Fails on unbalanced parentheses, or a count that is not an integer with an optional `K`,
    /// `M`, `G`, `T` or `P` suffix.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::Gres;
    ///
    /// let held = Gres::from("gpu:a100(CNT:2),shard:1K");
    /// let entries = held.entries()?;
    /// assert_eq!(entries[0].count, 2);
    /// assert_eq!(entries[1].count, 1024);
    /// # Ok::<(), slurm_client::GresError>(())
    /// ```
    pub fn entries(&self) -> Result<Vec<GresEntry<'_>>, GresError> {
        let fail = |reason| GresError {
            list: self.0.clone(),
            reason,
        };
        if self.is_empty() {
            return Ok(Vec::new());
        }
        let mut entries = Vec::new();
        let mut depth = 0_u32;
        let mut start = 0;
        for (i, c) in self.0.char_indices() {
            match c {
                '(' => depth += 1,
                ')' => {
                    depth = depth
                        .checked_sub(1)
                        .ok_or_else(|| fail("unopened parenthesis"))?;
                }
                // A detail such as `IDX:0,2` holds commas of its own.
                ',' if depth == 0 => {
                    entries.push(&self.0[start..i]);
                    start = i + 1;
                }
                _ => {}
            }
        }
        if depth > 0 {
            return Err(fail("unclosed parenthesis"));
        }
        entries.push(&self.0[start..]);
        entries
            .into_iter()
            .map(|entry| entry_of(entry).ok_or_else(|| fail("a count is not an integer")))
            .collect()
    }
}

fn entry_of(entry: &str) -> Option<GresEntry<'_>> {
    let (spec, detail) = match entry.strip_suffix(')') {
        Some(head) => {
            let (spec, detail) = head.rsplit_once('(')?;
            (spec, Some(detail))
        }
        None => (entry, None),
    };
    let mut parts = spec.split(':');
    let name = parts.next()?;
    let mut parts: Vec<&str> = parts.collect();
    let count = match detail.and_then(|detail| detail.strip_prefix("CNT:")) {
        // A GRES held without a device bitmap prints as `name:type(CNT:n)`, with no count
        // before it, so a type such as `2080` is no count there.
        Some(count) => count.parse().ok()?,
        None => match parts.pop_if(|last| last.starts_with(|c: char| c.is_ascii_digit())) {
            Some(count) if count.contains('.') => return None,
            Some(count) => scaled(count, false)?,
            None => 1,
        },
    };
    let kind = parts
        .into_iter()
        .find(|part| !matches!(*part, "no_consume" | "(null)"));
    Some(GresEntry {
        name,
        kind,
        count,
        detail,
    })
}

impl From<&str> for Gres {
    fn from(gres: &str) -> Self {
        Self(gres.to_owned())
    }
}

impl From<String> for Gres {
    fn from(gres: String) -> Self {
        Self(gres)
    }
}

impl fmt::Display for Gres {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry<'a>(
        name: &'a str,
        kind: Option<&'a str>,
        count: u64,
        detail: Option<&'a str>,
    ) -> GresEntry<'a> {
        GresEntry {
            name,
            kind,
            count,
            detail,
        }
    }

    #[test]
    fn entries_split_outside_parentheses() {
        assert_eq!(
            Gres::from("gpu:a100:2(IDX:0,2),shard:8(S:0-1),tmp:no_consume:100G")
                .entries()
                .unwrap(),
            [
                entry("gpu", Some("a100"), 2, Some("IDX:0,2")),
                entry("shard", None, 8, Some("S:0-1")),
                entry("tmp", None, 100 << 30, None),
            ]
        );
    }

    #[test]
    fn a_count_may_be_absent_or_sit_in_the_detail() {
        for (gres, expected) in [
            ("gpu", entry("gpu", None, 1, None)),
            ("gpu:a100", entry("gpu", Some("a100"), 1, None)),
            (
                "gpu:2080(CNT:3)",
                entry("gpu", Some("2080"), 3, Some("CNT:3")),
            ),
            (
                "gpu:(null):2(IDX:0-1)",
                entry("gpu", None, 2, Some("IDX:0-1")),
            ),
        ] {
            assert_eq!(Gres::from(gres).entries().unwrap(), [expected], "{gres}");
        }
    }

    #[test]
    fn placeholders_hold_no_entries() {
        for empty in ["", "N/A", "(null)"] {
            assert_eq!(Gres::from(empty).entries().unwrap(), [], "{empty}");
        }
    }

    #[test]
    fn malformed_lists_fail() {
        for bad in [
            "gpu:2(IDX:0",
            "gpu:2)",
            "gpu:2X",
            "gpu:1.5",
            "gpu:a100(CNT:x)",
        ] {
            assert!(Gres::from(bad).entries().is_err(), "{bad}");
        }
    }

    proptest::proptest! {
        #[test]
        fn a_rendered_list_reads_back(
            entries in proptest::collection::vec(
                (
                    "[a-z]{1,5}",
                    proptest::option::of("[a-z][a-z0-9]{0,4}"),
                    0..u64::MAX,
                    proptest::option::of("(IDX|S):[0-9](,[0-9]|-[0-9])?"),
                ),
                1..5,
            ),
        ) {
            let consumed = |kind: &Option<String>| kind.as_deref() != Some("no_consume");
            proptest::prop_assume!(entries.iter().all(|(_, kind, ..)| consumed(kind)));
            let list: Vec<String> = entries
                .iter()
                .map(|(name, kind, count, detail)| {
                    let kind = kind.as_ref().map_or_default(|kind| format!(":{kind}"));
                    let detail = detail.as_ref().map(|detail| format!("({detail})"));
                    format!("{name}{kind}:{count}{}", detail.unwrap_or_default())
                })
                .collect();
            let list = Gres::from(list.join(","));
            let expected: Vec<GresEntry> = entries
                .iter()
                .map(|(name, kind, count, detail)| {
                    entry(name, kind.as_deref(), *count, detail.as_deref())
                })
                .collect();
            proptest::prop_assert_eq!(list.entries().unwrap(), expected);
        }

        #[test]
        fn any_list_is_read_or_refused(list in ".*") {
            let _ = Gres::from(list).entries();
        }
    }
}
