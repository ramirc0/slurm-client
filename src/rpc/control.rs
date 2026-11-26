//! The requests that act on a job without describing it: `REQUEST_KILL_JOB`, `REQUEST_SUSPEND` and
//! `REQUEST_JOB_REQUEUE`, with the replies that every job-control request shares.

use crate::error::{DecodeError, JobRefusal, ReturnCode};
use crate::pack::{NO_VAL, Pack, Unpack};
use crate::protocol::Protocol;

/// Slurm's `KILL_NO_CRON`, which 23.11's scancel sets unless asked for `--cron`. Later releases
/// dropped the bit and protect scrontab jobs by default.
const KILL_NO_CRON: u16 = 1 << 9;

/// Slurm's `SUSPEND_JOB`.
pub(crate) const SUSPEND: u16 = 0;
/// Slurm's `RESUME_JOB`.
pub(crate) const RESUME: u16 = 1;

/// A request to send `signal` to the job that `job` names, as scancel names jobs.
pub(crate) fn kill_request(job: &str, signal: u16, protocol: Protocol) -> Vec<u8> {
    let flags = if protocol >= Protocol::V25_11 {
        0
    } else {
        KILL_NO_CRON
    };
    let mut body = Pack::default();
    super::step_id(&mut body, protocol, NO_VAL, NO_VAL, NO_VAL);
    body.str(Some(job)); // sjob_id
    body.str(None); // sibling
    body.u16(signal);
    body.u16(flags);
    body.into_bytes()
}

/// Appends the step ID of a request that names its job by string. libslurm zeroes the request
/// and sets only the job ID, to none.
fn no_step_id(body: &mut Pack, protocol: Protocol) {
    super::step_id(body, protocol, NO_VAL, 0, 0);
}

/// A request to suspend or resume the job that `job` names. `op` is [`SUSPEND`] or [`RESUME`].
pub(crate) fn suspend_request(job: &str, op: u16, protocol: Protocol) -> Vec<u8> {
    let mut body = Pack::default();
    if protocol >= Protocol::V25_11 {
        no_step_id(&mut body, protocol);
        body.u16(op);
    } else {
        body.u16(op);
        body.u32(NO_VAL); // job_id
    }
    body.str(Some(job)); // job_id_str
    body.into_bytes()
}

/// A request to put the job that `job` names back in the queue.
pub(crate) fn requeue_request(job: &str, protocol: Protocol) -> Vec<u8> {
    let mut body = Pack::default();
    if protocol >= Protocol::V25_11 {
        no_step_id(&mut body, protocol);
    } else {
        body.u32(NO_VAL); // job_id
    }
    body.str(Some(job)); // job_id_str
    body.u32(0); // flags
    body.into_bytes()
}

/// Decodes a `RESPONSE_SLURM_RC_MSG` body: a return code and the controller's words for it.
pub(crate) fn return_code_message(
    body: &[u8],
) -> Result<(ReturnCode, Option<String>), DecodeError> {
    let u = &mut Unpack::new(body);
    let return_code = u.u32()?;
    let err_msg = u.str()?;
    u.finish()?;
    Ok((ReturnCode(return_code), err_msg))
}

/// Decodes a `RESPONSE_JOB_ARRAY_ERRORS` body into the entries that carry an error.
pub(crate) fn array_errors(
    body: &[u8],
    _protocol: Protocol,
) -> Result<Vec<JobRefusal>, DecodeError> {
    let u = &mut Unpack::new(body);
    let job_array_count = u.u32()?;
    let entries = u.records(job_array_count, |u| {
        let error_code = u.u32()?;
        let job_array_id = u.str()?;
        let err_msg = u.str()?;
        Ok(JobRefusal {
            job: job_array_id.unwrap_or_default(),
            code: ReturnCode(error_code),
            message: err_msg,
        })
    })?;
    u.finish()?;
    Ok(entries
        .into_iter()
        .filter(|entry| entry.code != ReturnCode(0))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The request that one of Slurm's commands sent on the private cluster of each anchor.
    macro_rules! sent {
        ($name:literal) => {
            [
                (
                    Protocol::V23_11,
                    &include_bytes!(concat!(
                        "../../tests/fixtures/23.11/requests/",
                        $name,
                        ".bin"
                    ))[..],
                ),
                (
                    Protocol::V25_11,
                    &include_bytes!(concat!(
                        "../../tests/fixtures/25.11/requests/",
                        $name,
                        ".bin"
                    ))[..],
                ),
            ]
        };
    }

    #[test]
    fn requests_match_scancels_and_scontrols_byte_for_byte() {
        const SIGKILL: u16 = 9;
        const SIGCONT: u16 = 18;
        for (protocol, cancel) in sent!("cancel") {
            assert_eq!(kill_request("5", SIGKILL, protocol), cancel, "{protocol:?}");
        }
        for (protocol, signal) in sent!("signal") {
            assert_eq!(kill_request("1", SIGCONT, protocol), signal, "{protocol:?}");
        }
        for (protocol, suspend) in sent!("suspend") {
            assert_eq!(
                suspend_request("1", SUSPEND, protocol),
                suspend,
                "{protocol:?}"
            );
        }
        for (protocol, resume) in sent!("resume") {
            assert_eq!(
                suspend_request("1", RESUME, protocol),
                resume,
                "{protocol:?}"
            );
        }
        for (protocol, requeue) in sent!("requeue") {
            assert_eq!(requeue_request("1", protocol), requeue, "{protocol:?}");
        }
    }

    #[test]
    fn array_errors_keep_only_the_entries_that_failed() {
        let mut body = Pack::default();
        body.u32(2);
        body.u32(0).str(Some("7_[0-3]")).str(None);
        body.u32(2021).str(Some("7_4")).str(Some("too late"));
        let refusals = array_errors(&body.into_bytes(), Protocol::V23_11).unwrap();
        assert_eq!(
            refusals,
            [JobRefusal {
                job: "7_4".into(),
                code: ReturnCode(2021),
                message: Some("too late".into()),
            }]
        );
    }

    #[test]
    fn a_return_code_may_come_with_words() {
        let mut body = Pack::default();
        body.u32(2017).str(Some("no such job"));
        let (code, message) = return_code_message(&body.into_bytes()).unwrap();
        assert_eq!(code, ReturnCode::ESLURM_INVALID_JOB_ID);
        assert_eq!(message.as_deref(), Some("no such job"));
    }
}
