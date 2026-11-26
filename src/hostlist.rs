//! Slurm's compressed lists of host names.

use std::fmt;

/// The most hosts one bracketed range may expand to. Slurm's own hostlist code stops at the same size.
const MAX_RANGE: u64 = 65_536;

/// The most hosts a list may expand to. Slurm sets no such limit.
const MAX_HOSTS: usize = 1 << 20;

/// The longest host name a list may expand to, which is the longest name DNS allows.
const MAX_NAME_LEN: usize = 255;

/// The characters Slurm reads as separators between the entries of a list.
const SEPARATORS: &[u8] = b"\t, \n";

const BAD_RANGE: &str = "a range is not ascending integers, or covers more than 65,536 hosts";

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

    /// Every host name, in order, as Slurm's own hostlist code expands the list. Zero padding is
    /// kept. Text may follow a bracket, and a name may hold several brackets.
    ///
    /// # Errors
    ///
    /// Fails on an unclosed bracket, a range that is not two ascending integers, a range over
    /// 65,536 hosts, a list of over 1,048,576 hosts, or a host name over 255 bytes.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::Hostlist;
    ///
    /// assert_eq!(Hostlist::from("a[1-2],b[09-10]").expand()?, ["a1", "a2", "b09", "b10"]);
    /// assert_eq!(Hostlist::from("rack[1-2]-node[1-2]").expand()?.len(), 4);
    /// # Ok::<(), slurm_client::HostlistError>(())
    /// ```
    pub fn expand(&self) -> Result<Vec<String>, HostlistError> {
        let fail = |reason| HostlistError {
            hostlist: self.0.clone(),
            reason,
        };
        let mut hosts = Vec::new();
        for entry in entries(&self.0) {
            let Some(open) = entry.rfind('[') else {
                hosts.push(entry.to_owned());
                continue;
            };
            let (prefix, bracketed) = (&entry[..open], &entry[open + 1..]);
            let (list, suffix) = bracketed
                .split_once(']')
                .ok_or_else(|| fail("unclosed bracket"))?;
            let ranges = ranges(list).ok_or_else(|| fail(BAD_RANGE))?;
            // Slurm drops what follows `],` inside an entry.
            let suffix = if suffix.starts_with(',') { "" } else { suffix };
            push(&mut hosts, prefix, suffix, &ranges).map_err(fail)?;
        }
        Ok(hosts)
    }
}

/// The entries of a list, as Slurm's `_next_tok` cuts them: at separators outside a pair of
/// brackets.
fn entries(list: &str) -> Vec<&str> {
    let bytes = list.as_bytes();
    let separates = |at: usize| SEPARATORS.contains(&bytes[at]);
    let find = |byte: u8, from: usize| {
        let found = bytes[from..].iter().position(|&other| other == byte)?;
        Some(from + found)
    };
    let mut entries = Vec::new();
    let mut at = 0;
    loop {
        while at < bytes.len() && separates(at) {
            at += 1;
        }
        if at == bytes.len() {
            return entries;
        }
        let start = at;
        let mut unpaired = start;
        loop {
            while at < bytes.len() && !separates(at) {
                at += 1;
            }
            match (find(b'[', unpaired), find(b']', unpaired)) {
                (Some(open), Some(close)) if open < at && open < close => {
                    if close < at {
                        unpaired = close + 1;
                    } else {
                        at = close;
                    }
                }
                _ => break,
            }
        }
        entries.push(&list[start..at]);
    }
}

/// The numbers one item of a bracket covers, and the width they are padded to.
struct Range {
    low: u64,
    high: u64,
    width: usize,
}

/// The ranges inside a bracket, or `None` when one is malformed.
fn ranges(list: &str) -> Option<Vec<Range>> {
    list.split(',').map(range).collect()
}

/// One item of a bracket, as Slurm's `_parse_single_range` reads it. The width is the length of
/// everything before the dash, and text may trail the first number of a pair.
fn range(item: &str) -> Option<Range> {
    if item.contains('x') {
        return None;
    }
    let (first, last) = match item.split_once('-') {
        Some((first, last)) => (first, Some(last)),
        None => (item, None),
    };
    let (low, after_low) = leading_number(first)?;
    let high = match last {
        Some(last) if last.starts_with('-') => return None,
        Some(last) if !last.is_empty() => match leading_number(last)? {
            (high, "") => high,
            _ => return None,
        },
        _ if after_low.is_empty() => low,
        _ => return None,
    };
    if high < low || high - low >= MAX_RANGE {
        return None;
    }
    Some(Range {
        low,
        high,
        width: first.len(),
    })
}

/// The number that opens `text` and what follows it, as C's `strtoul` reads them in base 10: after
/// any white space and one sign. `None` without a digit.
fn leading_number(text: &str) -> Option<(u64, &str)> {
    let unsigned = text.trim_start_matches([' ', '\t', '\n', '\x0b', '\x0c', '\r']);
    let negative = unsigned.starts_with('-');
    let digits = unsigned.strip_prefix(['+', '-']).unwrap_or(unsigned);
    let rest = digits.trim_start_matches(|digit: char| digit.is_ascii_digit());
    let digits = &digits[..digits.len() - rest.len()];
    if digits.is_empty() {
        return None;
    }
    let number = digits.parse().unwrap_or(u64::MAX);
    Some((
        if negative {
            number.wrapping_neg()
        } else {
            number
        },
        rest,
    ))
}

/// Appends the hosts of one entry, as Slurm's `_push_range_list` orders them. `ranges` is the
/// entry's last bracket. A bracket left in `prefix` is expanded first, and the one before it inside
/// that.
fn push(
    hosts: &mut Vec<String>,
    prefix: &str,
    suffix: &str,
    ranges: &[Range],
) -> Result<(), &'static str> {
    let bracket = prefix.rfind('[').and_then(|open| {
        let close = open + prefix[open..].rfind(']')?;
        Some((
            &prefix[..open],
            &prefix[open + 1..close],
            &prefix[close + 1..],
        ))
    });
    let Some((head, list, tail)) = bracket else {
        for range in ranges {
            for number in range.low..=range.high {
                let host = format!("{prefix}{number:0width$}{suffix}", width = range.width);
                if host.len() > MAX_NAME_LEN {
                    return Err("a host name is over 255 bytes");
                }
                if hosts.len() == MAX_HOSTS {
                    return Err("the list covers more than 1,048,576 hosts");
                }
                hosts.push(host);
            }
        }
        return Ok(());
    };
    for range in self::ranges(list).ok_or(BAD_RANGE)? {
        for number in range.low..=range.high {
            let prefix = format!("{head}{number:0width$}{tail}", width = range.width);
            push(hosts, &prefix, suffix, ranges)?;
        }
    }
    Ok(())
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

    proptest::proptest! {
        #[test]
        fn any_list_expands_within_the_caps_or_fails(
            list in proptest::prop_oneof![".*", "[ab0-9,\\[\\]-]{0,24}"],
        ) {
            if let Ok(hosts) = Hostlist::from(list).expand() {
                proptest::prop_assert!(hosts.len() <= MAX_HOSTS);
                proptest::prop_assert!(hosts.iter().all(|host| host.len() <= MAX_NAME_LEN));
            }
        }
    }
}
