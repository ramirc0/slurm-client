//! Licenses, as slurmctld reports them.

use std::time::SystemTime;

use crate::hostlist::Hostlist;

/// One license, with every field of Slurm's `slurm_license_info_t`.
///
/// # Examples
///
/// ```no_run
/// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
/// for license in slurm.licenses().await?.records {
///     println!("{}: {} of {} free", license.name, license.available, license.total);
/// }
/// # Ok(())
/// # }
/// ```
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct License {
    /// The license's name.
    pub name: String,
    /// How many the cluster has.
    pub total: u32,
    /// How many jobs hold.
    pub in_use: u32,
    /// How many reservations hold.
    pub reserved: u32,
    /// How many a new job could take.
    pub available: u32,
    /// Whether the license server is outside Slurm, so slurm.conf does not define the license.
    pub remote: bool,
    /// How many the license server last reported as consumed, for a remote license.
    pub last_consumed: u32,
    /// How many of those were consumed outside this cluster.
    pub last_deficit: u32,
    /// When the license server last reported, for a remote license.
    pub last_update: Option<SystemTime>,
    /// The license's mode as a hierarchical resource, as Slurm's `HRES_MODE_*` value. Zero is
    /// off. Slurm 25.11 and later.
    pub hierarchy_mode: u8,
    /// The nodes a hierarchical resource belongs to. Slurm 25.11 and later.
    pub nodes: Option<Hostlist>,
}
