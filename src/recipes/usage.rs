//! Sum core-hours and GPU-hours by user.
//!
//! # Task
//!
//! A lab wants to know who used the cluster last week, in core-hours and GPU-hours. `sreport`
//! prints such a table from slurmdbd's hourly rollups. This program builds it from the job
//! records, which also works for a window that the rollups have not reached.
//!
//! # Program
//!
//! `examples/usage.rs`:
//!
#![doc = "```no_run"]
#![doc = include_str!("../../examples/usage.rs")]
#![doc = "```"]
//!
//! # Walkthrough
//!
//! ## The query
//!
//! slurmdbd filters the jobs itself, so the [`JobQuery`](crate::JobQuery) carries the whole
//! selection. [`since`](crate::JobQuery::since) and [`until`](crate::JobQuery::until) bound the
//! window, and [`account`](crate::JobQuery::account) narrows it to one account when the caller
//! names one.
//!
//! Two more settings matter for a report:
//!
//! - [`every_attempt`](crate::JobQuery::every_attempt) returns a record for each run of a
//!   requeued job. Without it, only the last run counts, and the time of the earlier ones is
//!   lost.
//! - [`without_steps`](crate::JobQuery::without_steps) leaves out the step records. The report
//!   reads none, and they are most of the reply.
//!
//! ## The timeout
//!
//! [`Config::timeout`](crate::Config::timeout) is ten seconds by default, which suits the
//! controller. A day of jobs on a busy cluster can take slurmdbd longer, so `main` raises it to
//! five minutes before it connects.
//!
//! ## `time_inside`
//!
//! The query returns every job that overlaps the window, with its full start and end. A job
//! that started before the window or still runs must count only for its time inside.
//! `time_inside` clips the job's start to the window's start and its end to the window's end.
//! A running job has no end, so the window's end stands in. A job that never started has no
//! time.
//!
//! This is what `sacct --truncate` does. Without it, a week's report charges a job of thirty
//! days in full.
//!
//! ## `count` and the sums
//!
//! [`JobRecord::tres_alloc`](crate::JobRecord::tres_alloc) lists what the job held, by resource
//! number. `count` names the list with the table from
//! [`Accounting::tres`](crate::Accounting::tres) and reads one resource. `gres/gpu` is the
//! total over all GPU types. Slurm lists a typed entry such as `gres/gpu:a100` beside it, and
//! adding both would count each GPU twice.
//!
//! Each total is a `Duration` of resource time: the time inside the window times the count.
//! `hours` converts it at the end.
//!
//! # Running it
//!
//! ```text
//! $ cargo run --example usage 1
#![doc = include_str!("usage.txt")]
//! ```
//!
//! The private test cluster has no GPUs. The two jobs are a running job of two cores and one
//! job that ended.
//!
//! # Limits
//!
//! - The sum uses the time between start and end. It does not subtract
//!   [`suspended`](crate::JobRecord::suspended) time.
//! - Held resources are not used resources. See [`efficiency`](super::efficiency) for that.
//! - A window of weeks on a large cluster is a large reply. Query it a day at a time and add
//!   the days up.
//! - A site with `PrivateData=jobs` shows a user only their own records, so the same command
//!   prints different tables for different callers.
