//! The messages of slurmdbd's persistent connection.

use crate::error::{DecodeError, ReturnCode};
use crate::pack::{NO_VAL, Pack, Unpack};
use crate::protocol::Protocol;
use crate::tres::TresKind;

/// Slurm's `PERSIST_TYPE_DBD`.
const PERSIST_TYPE_DBD: u16 = 1;

/// The body of `SLURM_PERSIST_INIT`, as `slurm_persist_pack_init_req_msg` writes it. A client
/// listens on no port.
pub(crate) fn init(cluster: Option<&str>, protocol: Protocol) -> Vec<u8> {
    let mut body = Pack::default();
    body.u16(protocol.number())
        .str(cluster)
        .u16(PERSIST_TYPE_DBD)
        .u16(0);
    body.into_bytes()
}

/// slurmdbd's verdict on a request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Verdict {
    pub(crate) code: ReturnCode,
    pub(crate) comment: Option<String>,
}

/// Decodes a `PERSIST_RC` body, as `slurm_persist_unpack_rc_msg` does.
pub(crate) fn verdict(body: &[u8]) -> Result<Verdict, DecodeError> {
    let u = &mut Unpack::new(body);
    let comment = u.str()?;
    let _flags = u.u16()?;
    let rc = u.u32()?;
    let _ret_info = u.u16()?;
    u.finish()?;
    Ok(Verdict {
        code: ReturnCode(rc),
        comment,
    })
}

/// A `slurmdb_tres_cond_t` that matches every resource, deleted ones included. Old jobs can hold a
/// resource that was deleted since.
pub(crate) fn tres_request(_protocol: Protocol) -> Vec<u8> {
    let mut body = Pack::default();
    body.u64(0)
        .u32(NO_VAL)
        .u32(NO_VAL)
        .u32(NO_VAL)
        .u32(NO_VAL)
        .u16(1);
    body.into_bytes()
}

/// Decodes a `DBD_GOT_TRES` body: a list of `slurmdb_tres_rec_t` and a return code.
pub(crate) fn tres(
    body: &[u8],
    _protocol: Protocol,
) -> Result<(Vec<TresKind>, ReturnCode), DecodeError> {
    let u = &mut Unpack::new(body);
    let my_list = u.list(|u| {
        let alloc_secs = u.u64()?;
        let count = u.opt_u64()?;
        let id = u.u32()?;
        let name = u.str()?;
        let kind = u.str()?.unwrap_or_default();
        Ok(TresKind {
            id,
            kind,
            name,
            count,
            allocated_seconds: alloc_secs,
        })
    })?;
    let return_code = u.u32()?;
    u.finish()?;
    Ok((my_list, ReturnCode(return_code)))
}

#[cfg(test)]
mod tests {
    use super::*;

    const FIXTURE: &[u8] = include_bytes!("../../tests/fixtures/23.11/accounting-tres.bin");

    #[test]
    fn decodes_the_private_clusters_tres() {
        insta::assert_debug_snapshot!(tres(FIXTURE, Protocol::V23_11).unwrap());
    }

    #[test]
    fn a_cut_reply_fails_without_panicking() {
        for len in 0..FIXTURE.len() {
            assert!(tres(&FIXTURE[..len], Protocol::V23_11).is_err(), "{len}");
        }
    }

    #[test]
    fn a_verdict_carries_slurmdbds_comment() {
        let mut body = Pack::default();
        body.str(Some("no such cluster")).u16(0).u32(1).u16(0);
        let verdict = verdict(&body.into_bytes()).unwrap();
        assert_eq!(verdict.code, ReturnCode(1));
        assert_eq!(verdict.comment.as_deref(), Some("no such cluster"));
    }
}
