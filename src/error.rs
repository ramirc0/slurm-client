//! What can go wrong between a call and its answer.

mod codes;

use std::fmt;
use std::path::PathBuf;

use crate::message::MessageType;

/// A failed call.
///
/// # Examples
///
/// ```
/// use slurm_client::{Error, ReturnCode};
///
/// let refused = Error::Slurm(ReturnCode::ESLURM_INVALID_JOB_ID);
/// assert_eq!(
///     refused.to_string(),
///     "ESLURM_INVALID_JOB_ID (2017): Invalid job id specified"
/// );
/// ```
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// No slurm.conf was found.
    #[error("no slurm.conf: set SLURM_CONF or name the controllers")]
    NoConf,
    /// slurm.conf could not be read.
    #[error("cannot read {}", path.display())]
    ConfUnreadable {
        /// The file.
        path: PathBuf,
        /// Why reading failed.
        source: std::io::Error,
    },
    /// slurm.conf names no controller.
    #[error("{} names no SlurmctldHost", .0.display())]
    NoController(PathBuf),
    /// The local credential daemon gave no credential.
    #[error("no credential from {}: {reason}", socket.display())]
    Credential {
        /// The daemon's socket.
        socket: PathBuf,
        /// What happened.
        reason: String,
    },
    /// No server answered. Each entry names an address and why it failed. A server closes the
    /// connection without a word when it rejects the protocol version, the credential or the hash.
    #[error("no answer: {}", .0.join("; "))]
    Unreachable(Vec<String>),
    /// The server answered with an error code.
    #[error("{0}")]
    Slurm(ReturnCode),
    /// The controller refused the request for some of the jobs it names, such as tasks of a job
    /// array. Each entry names jobs and why.
    #[error("{}", .0.iter().map(ToString::to_string).collect::<Vec<_>>().join("; "))]
    Refused(Vec<JobRefusal>),
    /// The configuration names no slurmdbd.
    #[error("the configuration names no slurmdbd")]
    NoAccounting,
    /// slurmdbd refused, with its own words for why.
    #[error("slurmdbd: {code}: {comment}")]
    Slurmdbd {
        /// The error code.
        code: ReturnCode,
        /// slurmdbd's comment.
        comment: String,
    },
    /// The server answered with another message than the call expects.
    #[error("expected {expected}, got {got}")]
    Unexpected {
        /// The type the call expects.
        expected: MessageType,
        /// The type that came.
        got: MessageType,
    },
    /// A job setting holds a value that Slurm would read as another, so nothing was sent. Slurm
    /// keeps the top two values of a number to mean unset and unlimited, and cuts text at a NUL
    /// byte.
    #[error("cannot send {setting}: {reason}")]
    Invalid {
        /// The setting, named as its setter.
        setting: &'static str,
        /// What is wrong with the value.
        reason: &'static str,
    },
    /// The answer does not follow the layout of its message type.
    #[error("cannot decode {message}")]
    Decode {
        /// The type of the answer.
        message: MessageType,
        /// Where and why decoding stopped.
        source: DecodeError,
    },
}

/// Why the controller refused a request for some jobs.
///
/// # Examples
///
/// ```
/// use slurm_client::{JobRefusal, ReturnCode};
///
/// let refusal = JobRefusal {
///     job: "7_[0-3]".into(),
///     code: ReturnCode::ESLURM_ACCESS_DENIED,
///     message: None,
/// };
/// assert_eq!(
///     refusal.to_string(),
///     "job 7_[0-3]: ESLURM_ACCESS_DENIED (2002): Access/permission denied"
/// );
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JobRefusal {
    /// The jobs, as Slurm prints them, such as `7_[0-3]` for tasks of array 7.
    pub job: String,
    /// The error code.
    pub code: ReturnCode,
    /// The controller's words for the refusal, when it sends any.
    pub message: Option<String>,
}

impl fmt::Display for JobRefusal {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "job {}: {}", self.job, self.code)?;
        match &self.message {
            Some(message) => write!(f, " ({message})"),
            None => Ok(()),
        }
    }
}

/// Why a run of bytes does not decode.
///
/// # Examples
///
/// ```
/// use slurm_client::DecodeError;
///
/// let error = DecodeError::Trailing { offset: 12, remaining: 4 };
/// assert_eq!(error.to_string(), "4 bytes left over after offset 12");
/// ```
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DecodeError {
    /// The bytes end before the value does.
    #[error("{wanted} bytes wanted at offset {offset}, {remaining} remain")]
    Truncated {
        /// Where the value starts.
        offset: usize,
        /// How many bytes it needs.
        wanted: usize,
        /// How many are left.
        remaining: usize,
    },
    /// Bytes remain after the last field.
    #[error("{remaining} bytes left over after offset {offset}")]
    Trailing {
        /// Where the last field ends.
        offset: usize,
        /// How many bytes follow it.
        remaining: usize,
    },
    /// A string lacks its terminating NUL.
    #[error("string at offset {offset} lacks its NUL")]
    MissingNul {
        /// Where the string starts.
        offset: usize,
    },
    /// A bitmap's mask is not hexadecimal.
    #[error("bitmap at offset {offset} is not a hex mask")]
    BadBitmap {
        /// Where the mask starts.
        offset: usize,
    },
    /// The bytes use a layout this crate does not decode, such as another select plugin's.
    #[error("unsupported {what} at offset {offset}")]
    Unsupported {
        /// Where the layout starts.
        offset: usize,
        /// What is laid out there.
        what: &'static str,
    },
    /// The frame is in another protocol version than the request.
    #[error("reply in protocol {got:#x}, not {expected:#x}")]
    Version {
        /// The version of the reply.
        got: u16,
        /// The version of the request.
        expected: u16,
    },
    /// The frame carries forwarded replies, which a client never asks for.
    #[error("forwarded reply")]
    Forwarded,
}

/// A code a Slurm daemon answers with, as `slurm_errno.h` numbers them. Zero is success.
///
/// Every code of Slurm 25.11 is an associated constant under its C name. Older releases use the same numbers.
///
/// # Examples
///
/// ```
/// use slurm_client::ReturnCode;
///
/// let code = ReturnCode(2017);
/// assert_eq!(code, ReturnCode::ESLURM_INVALID_JOB_ID);
/// assert_eq!(code.name(), Some("ESLURM_INVALID_JOB_ID"));
/// assert_eq!(ReturnCode(7).to_string(), "Slurm error 7");
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ReturnCode(pub u32);

impl ReturnCode {
    fn entry(self) -> Option<&'static (u32, &'static str, &'static str)> {
        let index = codes::TABLE
            .binary_search_by_key(&self.0, |&(code, _, _)| code)
            .ok()?;
        Some(&codes::TABLE[index])
    }

    /// Slurm's name for the code, when this crate knows it.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::ReturnCode;
    ///
    /// assert_eq!(ReturnCode(2027).name(), Some("ESLURM_IN_STANDBY_MODE"));
    /// ```
    pub fn name(self) -> Option<&'static str> {
        self.entry().map(|&(_, name, _)| name)
    }

    /// Slurm's sentence for the code, as `slurm_strerror` gives it.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::ReturnCode;
    ///
    /// assert_eq!(
    ///     ReturnCode::ESLURM_ACCESS_DENIED.description(),
    ///     Some("Access/permission denied")
    /// );
    /// ```
    pub fn description(self) -> Option<&'static str> {
        self.entry().map(|&(_, _, description)| description)
    }
}

impl fmt::Display for ReturnCode {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self.entry() {
            Some((code, name, description)) => write!(f, "{name} ({code}): {description}"),
            None => write!(f, "Slurm error {}", self.0),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_table_is_sorted_so_lookups_find_every_code() {
        assert!(codes::TABLE.windows(2).all(|pair| pair[0].0 < pair[1].0));
        for &(code, name, _) in codes::TABLE {
            assert_eq!(ReturnCode(code).name(), Some(name));
        }
    }
}
