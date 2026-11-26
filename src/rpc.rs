//! The body of each message: how a request is packed and how a reply is unpacked. Nothing here does
//! I/O. Every function takes the protocol version, and each walk reads one field per line, in wire
//! order and under its C name, so it can be checked against Slurm's `slurm_protocol_pack.c`.

pub(crate) mod accounting;
pub(crate) mod configuration;
pub(crate) mod jobs;
pub(crate) mod licenses;
pub(crate) mod nodes;
pub(crate) mod partitions;
pub(crate) mod priorities;
pub(crate) mod reservations;
pub(crate) mod shares;
pub(crate) mod statistics;
pub(crate) mod steps;

use crate::error::{DecodeError, ReturnCode};
use crate::pack::Unpack;

/// Slurm's `SHOW_ALL`, which includes hidden partitions and their nodes and jobs.
const SHOW_ALL: u16 = 1;

/// Slurm's `SHOW_DETAIL`, which adds the resources in use.
const SHOW_DETAIL: u16 = 1 << 1;

/// Decodes a `RESPONSE_SLURM_RC` body.
pub(crate) fn return_code(body: &[u8]) -> Result<ReturnCode, DecodeError> {
    let mut unpack = Unpack::new(body);
    let code = unpack.u32()?;
    unpack.finish()?;
    Ok(ReturnCode(code))
}
