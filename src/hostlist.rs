//! Slurm's compressed lists of host names.

use std::fmt;

/// The most hosts one bracketed range may expand to. Slurm's own hostlist code stops at the same size.
const MAX_RANGE: u32 = 65_536;

/// A list of host names in Slurm's compressed form, such as `z[018-020,1060],js029`.
///
/// # Examples
///
/// ```
/// use slurm_client::Hostlist;
///
/// let nodes = Hostlist::from("z[018-020],js029");
/// assert_eq!(nodes.expand()?, ["z018", "z019", "z020", "js029"]);
/// assert_eq!(nodes.to_string(), "z[018-020],js029");
/// # Ok::<(), slurm_client::HostlistError>(())
/// ```
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Hostlist(String);

/// A hostlist that does not expand.
///
/// # Examples
///
/// ```
/// use slurm_client::Hostlist;
///
/// let error = Hostlist::from("z[1-2").expand().unwrap_err();
/// assert_eq!(error.to_string(), "bad hostlist \"z[1-2\": unclosed bracket");
/// ```
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("bad hostlist {hostlist:?}: {reason}")]
pub struct HostlistError {
    hostlist: String,
    reason: &'static str,
}

impl Hostlist {
    /// The list in compressed form.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::Hostlist;
    ///
    /// assert_eq!(Hostlist::from("a[1-2]").as_str(), "a[1-2]");
    /// ```
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Whether the list names no host.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::Hostlist;
    ///
    /// assert!(Hostlist::default().is_empty());
    /// assert!(!Hostlist::from("z1054").is_empty());
    /// ```
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Every host name, in order. Zero padding is kept.
    ///
    /// # Errors
    ///
    /// Fails on an unclosed bracket, text after a bracket, a range that is not two ascending
    /// integers, or a range over 65,536 hosts.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::Hostlist;
    ///
    /// assert_eq!(Hostlist::from("a[1-2],b[09-10]").expand()?, ["a1", "a2", "b09", "b10"]);
    /// # Ok::<(), slurm_client::HostlistError>(())
    /// ```
    pub fn expand(&self) -> Result<Vec<String>, HostlistError> {
        let fail = |reason| HostlistError {
            hostlist: self.0.clone(),
            reason,
        };
        let mut hosts = Vec::new();
        let mut rest = self.0.as_str();
        while !rest.is_empty() {
            let end = rest.find([',', '[']).unwrap_or(rest.len());
            let prefix = &rest[..end];
            rest = &rest[end..];
            if let Some(after) = rest.strip_prefix('[') {
                let (ranges, after) = after
                    .split_once(']')
                    .ok_or_else(|| fail("unclosed bracket"))?;
                for item in ranges.split(',') {
                    let (low, high) = item.split_once('-').unwrap_or((item, item));
                    let width = low.len();
                    let (Ok(low), Ok(high)) = (low.parse::<u32>(), high.parse::<u32>()) else {
                        return Err(fail("a range is not integers"));
                    };
                    if high < low {
                        return Err(fail("a range runs backward"));
                    }
                    if high - low >= MAX_RANGE {
                        return Err(fail("a range covers more than 65,536 hosts"));
                    }
                    hosts.extend((low..=high).map(|number| format!("{prefix}{number:0width$}")));
                }
                rest = after;
            } else {
                hosts.push(prefix.to_owned());
            }
            rest = match rest.strip_prefix(',') {
                Some(after) => after,
                None if rest.is_empty() => rest,
                None => return Err(fail("text after a bracket")),
            };
        }
        Ok(hosts)
    }
}

impl From<&str> for Hostlist {
    fn from(hostlist: &str) -> Self {
        Self(hostlist.to_owned())
    }
}

impl From<String> for Hostlist {
    fn from(hostlist: String) -> Self {
        Self(hostlist)
    }
}

impl fmt::Display for Hostlist {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(hostlist: &str) -> Vec<String> {
        Hostlist::from(hostlist).expand().unwrap()
    }

    #[test]
    fn hosts_keep_zero_padding_and_order() {
        assert_eq!(
            names("z[018-020,1060],js029"),
            ["z018", "z019", "z020", "z1060", "js029"]
        );
        assert_eq!(names("z1054"), ["z1054"]);
        assert_eq!(names(""), Vec::<String>::new());
    }

    #[test]
    fn huge_and_malformed_hostlists_fail() {
        let bad = [
            "z[0-70000]",
            "z[1-2",
            "z[a-b]",
            "z[9-1]",
            "z[1x]",
            "z[1-3a]",
            "a[1,,2]",
            "a[1--2]",
            "a[1][",
            "a[1-2]b[x]c[3]",
        ];
        for bad in bad {
            assert!(Hostlist::from(bad).expand().is_err(), "{bad}");
        }
        assert_eq!(names("z[0-65535]").len(), 65_536);
    }

    /// Each answer is what `scontrol show hostnames` prints.
    #[test]
    fn hosts_expand_as_scontrol_expands_them() {
        let shown = [
            ("a[1]b", "a1b"),
            ("a[1-2,5]x,c", "a1x a2x a5x c"),
            ("a[1-2]b[3-4]", "a1b3 a1b4 a2b3 a2b4"),
            (
                "a[1-2]b[3-4]c[5-6]",
                "a1b3c5 a1b3c6 a2b3c5 a2b3c6 a1b4c5 a1b4c6 a2b4c5 a2b4c6",
            ),
            ("x[1-2][3-4]", "x13 x14 x23 x24"),
            ("a,,b", "a b"),
            (",a,", "a"),
            ("a b\tc\nd", "a b c d"),
            ("z[+1-3]", "z01 z02 z03"),
            ("z[01-3]", "z01 z02 z03"),
            ("z[1-010]", "z1 z2 z3 z4 z5 z6 z7 z8 z9 z10"),
            ("z[ 1-2]", "z01 z02"),
            ("z[1a-3]", "z01 z02 z03"),
            ("z[1-]", "z1"),
            ("a[1, 2]", "a1 a02"),
            ("a[1],[2]", "a1 2"),
            ("a[1,1]", "a1 a1"),
            ("[1-2]", "1 2"),
            ("a[[1-2]]", "a[1] a[2]"),
            ("a[1]]", "a1]"),
            ("]a[1]", "]a1"),
            ("a1-3", "a1-3"),
        ];
        for (hostlist, hosts) in shown {
            let hosts: Vec<&str> = hosts.split(' ').collect();
            assert_eq!(names(hostlist), hosts, "{hostlist}");
        }
    }

    #[test]
    fn a_list_of_too_many_or_too_long_names_fails() {
        let ranges = vec!["0-65535"; 17].join(",");
        assert!(Hostlist::from(format!("a[{ranges}]")).expand().is_err());
        assert!(Hostlist::from("a[0-999][0-999][0-9]").expand().is_err());
        let padded = format!("a[{}1-2]", "0".repeat(300));
        assert!(Hostlist::from(padded).expand().is_err());
    }
}
