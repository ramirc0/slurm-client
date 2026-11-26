//! Reservations, as slurmctld reports them.

use std::time::{Duration, SystemTime};

use bitflags::bitflags;

use crate::hostlist::Hostlist;
use crate::limit::Limit;
use crate::tres::Tres;

/// One reservation, with every field of Slurm's `reserve_info_t`.
///
/// # Examples
///
/// ```no_run
/// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
/// use slurm_client::ReservationFlags;
///
/// for reservation in slurm.reservations().await?.records {
///     if reservation.flags.contains(ReservationFlags::MAINT) {
///         println!("{} takes {} down", reservation.name, reservation.nodes);
///     }
/// }
/// # Ok(())
/// # }
/// ```
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reservation {
    /// The reservation's name.
    pub name: String,
    /// The accounts that may use it. A name that starts with `-` is denied.
    pub accounts: Vec<String>,
    /// The users that may use it. A name that starts with `-` is denied.
    pub users: Vec<String>,
    /// The Unix groups that may use it.
    pub groups: Vec<String>,
    /// The qualities of service that may use it. Slurm 25.11 and later.
    pub qos: Vec<String>,
    /// The partitions whose jobs may use it. Slurm 25.11 and later.
    pub allowed_partitions: Vec<String>,
    /// The burst buffer resources it holds.
    pub burst_buffer: Option<String>,
    /// The administrator's comment.
    pub comment: Option<String>,
    /// How many cores it holds.
    pub core_count: u32,
    /// The cores it holds on each node, when it holds part of a node.
    pub cores: Vec<ReservedCores>,
    /// When it starts. A reservation with [`ReservationFlags::TIME_FLOAT`] starts this far from
    /// the time of the call.
    pub start_time: Option<SystemTime>,
    /// When it ends.
    pub end_time: Option<SystemTime>,
    /// The features its nodes must have.
    pub features: Option<String>,
    /// The reservation's switches.
    pub flags: ReservationFlags,
    /// The licenses it holds, such as `matlab:2`.
    pub licenses: Option<String>,
    /// How long a job outside the reservation may delay a job inside it.
    pub max_start_delay: Option<Duration>,
    /// How many nodes it holds.
    pub node_count: u32,
    /// The nodes it holds.
    pub nodes: Hostlist,
    /// The index of each of those nodes in the controller's node table, ascending.
    pub node_indices: Vec<u32>,
    /// The partition its nodes come from.
    pub partition: Option<String>,
    /// How long it may sit idle before the controller removes it, under
    /// [`ReservationFlags::PURGE_COMP`].
    pub purge_after: Option<Duration>,
    /// The power it holds, in watts. Slurm 25.11 sends none.
    pub watts: Option<Limit<u32>>,
    /// The trackable resources it holds, such as `cpu=4`.
    pub tres: Option<Tres>,
}

/// The cores a reservation holds on one node.
///
/// # Examples
///
/// ```no_run
/// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
/// for reservation in slurm.reservations().await?.records {
///     for held in reservation.cores {
///         println!("{} cores {}", held.node, held.cores);
///     }
/// }
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ReservedCores {
    /// The node's name.
    pub node: String,
    /// The core numbers as ranges, such as `0-3,8`.
    pub cores: String,
}

bitflags! {
    /// A reservation's switches, as Slurm's `RESERVE_FLAG_*`. The `NO_*` bits clear a switch in an
    /// update, and a controller does not report them.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::ReservationFlags;
    ///
    /// let flags = ReservationFlags::from_bits_retain(0b100_0001);
    /// assert_eq!(flags, ReservationFlags::MAINT | ReservationFlags::IGNORE_JOBS);
    /// ```
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
    pub struct ReservationFlags: u64 {
        /// For maintenance. Its time is not billed.
        const MAINT = 1;
        /// Clears `MAINT`.
        const NO_MAINT = 1 << 1;
        /// Repeats every day.
        const DAILY = 1 << 2;
        /// Clears `DAILY`.
        const NO_DAILY = 1 << 3;
        /// Repeats every week.
        const WEEKLY = 1 << 4;
        /// Clears `WEEKLY`.
        const NO_WEEKLY = 1 << 5;
        /// Was created over running jobs.
        const IGNORE_JOBS = 1 << 6;
        /// Clears `IGNORE_JOBS`.
        const NO_IGNORE_JOBS = 1 << 7;
        /// Holds no nodes, only licenses or burst buffers.
        const ANY_NODES = 1 << 8;
        /// Clears `ANY_NODES`.
        const NO_ANY_NODES = 1 << 9;
        /// Keeps its nodes when one goes down.
        const STATIC = 1 << 10;
        /// Clears `STATIC`.
        const NO_STATIC = 1 << 11;
        /// Holds every node of its partition.
        const PART_NODES = 1 << 12;
        /// Clears `PART_NODES`.
        const NO_PART_NODES = 1 << 13;
        /// May overlap other reservations.
        const OVERLAP = 1 << 14;
        /// Its nodes were named when it was made.
        const SPEC_NODES = 1 << 15;
        /// Its start is relative to the present.
        const TIME_FLOAT = 1 << 17;
        /// Replaces nodes that jobs take with idle ones.
        const REPLACE = 1 << 18;
        /// Holds every node.
        const ALL_NODES = 1 << 19;
        /// Is removed after sitting idle.
        const PURGE_COMP = 1 << 20;
        /// Repeats on weekdays.
        const WEEKDAY = 1 << 21;
        /// Clears `WEEKDAY`.
        const NO_WEEKDAY = 1 << 22;
        /// Repeats on weekend days.
        const WEEKEND = 1 << 23;
        /// Clears `WEEKEND`.
        const NO_WEEKEND = 1 << 24;
        /// Jobs may start before it and end after it, and use nodes outside it.
        const FLEX = 1 << 25;
        /// Clears `FLEX`.
        const NO_FLEX = 1 << 26;
        /// An update adds to the duration.
        const DURATION_PLUS = 1 << 27;
        /// An update takes from the duration.
        const DURATION_MINUS = 1 << 28;
        /// Its jobs are not held after it ends.
        const NO_HOLD_JOBS_AFTER = 1 << 29;
        /// Replaces only nodes that are down or drained.
        const REPLACE_DOWN = 1 << 30;
        /// Clears `PURGE_COMP`.
        const NO_PURGE_COMP = 1 << 31;
        /// Jobs that may use it run in it without asking.
        const MAGNETIC = 1 << 32;
        /// Clears `MAGNETIC`.
        const NO_MAGNETIC = 1 << 33;
        /// An update skips the next occurrence.
        const SKIP = 1 << 34;
        /// Repeats every hour.
        const HOURLY = 1 << 35;
        /// Clears `HOURLY`.
        const NO_HOURLY = 1 << 36;
        /// It was asked for by generic resources.
        const GRES_REQUESTED = 1 << 37;
    }
}
