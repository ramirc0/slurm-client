//! `REQUEST_SHARE_INFO` and its reply.

use crate::error::DecodeError;
use crate::limit::Limit;
use crate::pack::{INFINITE, INFINITE64, NO_VAL, NO_VAL64, Pack, Unpack};
use crate::protocol::Protocol;
use crate::share::{AssociationShares, RawShares, Shares, TresShares};

/// Slurm's `SLURMDB_FS_USE_PARENT`.
const USE_PARENT: u32 = 0x7fff_ffff;

pub(super) fn raw_shares(shares_raw: u32) -> Option<RawShares> {
    match shares_raw {
        NO_VAL => None,
        USE_PARENT => Some(RawShares::Parent),
        count => Some(RawShares::Count(count)),
    }
}

/// A request for every account and every user. A null list matches all.
pub(crate) fn request(_protocol: Protocol) -> Vec<u8> {
    let mut body = Pack::default();
    body.u32(NO_VAL).u32(NO_VAL);
    body.into_bytes()
}

/// Decodes a `RESPONSE_SHARE_INFO` body, as `_unpack_shares_response_msg` does.
pub(crate) fn decode(body: &[u8], protocol: Protocol) -> Result<Shares, DecodeError> {
    let u = &mut Unpack::new(body);
    let tres_names = u.str_array()?;
    let assoc_shares_list = u.list(|u| association(u, &tres_names, protocol))?;
    let tot_shares = u.u64()?;
    u.finish()?;
    Ok(Shares {
        total_shares: tot_shares,
        associations: assoc_shares_list,
    })
}

/// A double, unless it holds one of the sentinels that Slurm's commands print as blank.
#[expect(
    clippy::cast_precision_loss,
    reason = "Slurm compares with the same casts"
)]
fn set(value: f64) -> Option<f64> {
    let sentinels = [
        f64::from(NO_VAL),
        f64::from(INFINITE),
        NO_VAL64 as f64,
        INFINITE64 as f64,
    ];
    (!sentinels.contains(&value)).then_some(value)
}

/// `_unpack_assoc_shares_object`.
fn association(
    u: &mut Unpack,
    tres_names: &[String],
    _protocol: Protocol,
) -> Result<AssociationShares, DecodeError> {
    let assoc_id = u.u32()?;
    let cluster = u.str()?;
    let name = u.str()?.unwrap_or_default();
    let parent = u.str()?;
    let partition = u.str()?;
    let shares_norm = u.double()?;
    let shares_raw = u.u32()?;
    let offset = u.offset();
    let tres_run_secs = u.u64_array()?;
    let tres_grp_mins = u.u64_array()?;
    let usage_efctv = u.double()?;
    let usage_norm = u.double()?;
    let usage_raw = u.u64()?;
    let usage_tres_raw = u.long_double_array()?;
    let fs_factor = u.double()?;
    let level_fs = u.double()?;
    let user = u.u16()?;

    let per_tres = [
        tres_run_secs.len(),
        tres_grp_mins.len(),
        usage_tres_raw.len(),
    ];
    if per_tres != [tres_names.len(); 3] {
        return Err(DecodeError::Unsupported {
            offset,
            what: "count of per-TRES values",
        });
    }
    Ok(AssociationShares {
        id: assoc_id,
        cluster,
        name,
        parent,
        partition,
        is_user: user != 0,
        raw_shares: raw_shares(shares_raw),
        normalized_shares: set(shares_norm),
        raw_usage: usage_raw,
        normalized_usage: set(usage_norm),
        effective_usage: set(usage_efctv),
        fair_share: set(fs_factor),
        level_fair_share: set(level_fs),
        tres: tres_names
            .iter()
            .zip(tres_run_secs)
            .zip(tres_grp_mins)
            .zip(usage_tres_raw)
            .map(
                |(((name, running_seconds), group_minutes), raw_usage)| TresShares {
                    name: name.clone(),
                    running_seconds,
                    group_minutes: match group_minutes {
                        NO_VAL64 => None,
                        INFINITE64 => Some(Limit::Unlimited),
                        minutes => Some(Limit::Finite(minutes)),
                    },
                    raw_usage,
                },
            )
            .collect(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const FIXTURE: &[u8] = include_bytes!("../../tests/fixtures/23.11/shares.bin");
    const FIXTURE_25_11: &[u8] = include_bytes!("../../tests/fixtures/25.11/shares.bin");

    #[test]
    fn decodes_the_private_clusters_shares() {
        insta::assert_debug_snapshot!(decode(FIXTURE, Protocol::V23_11).unwrap());
        insta::assert_debug_snapshot!(
            "shares_25_11",
            decode(FIXTURE_25_11, Protocol::V25_11).unwrap()
        );
    }

    #[test]
    fn a_cut_reply_fails_without_panicking() {
        for (fixture, protocol) in [
            (FIXTURE, Protocol::V23_11),
            (FIXTURE_25_11, Protocol::V25_11),
        ] {
            for len in 0..fixture.len() {
                assert!(decode(&fixture[..len], protocol).is_err(), "{len}");
            }
        }
    }
}
