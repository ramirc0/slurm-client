//! Explain why a job waits.
//!
//! # Task
//!
//! A job has been pending for an hour and its owner asks why. The answer is spread over four
//! commands: `squeue` for the reason and the planned start, `sprio` for the priority factors,
//! and `sshare` for the fair share behind the largest of them. This program reads all four
//! sources for one job and prints one account of it.
//!
//! # Program
//!
//! `examples/waiting.rs`:
//!
#![doc = "```no_run"]
#![doc = include_str!("../../examples/waiting.rs")]
#![doc = "```"]
//!
//! # Walkthrough
//!
//! ## The job and its reason
//!
//! [`Client::job`](crate::Client::job) returns no record for a job the controller has
//! forgotten, and the program says so. For a pending job,
//! [`Job::state_reason`](crate::Job::state_reason) is what `squeue` prints in its last column.
//! A [`StateReason`](crate::StateReason) displays as Slurm's own word, such as `Resources` or
//! `Priority`. `Resources` means the job is next in line and waits for cores. `Priority` means
//! other jobs go first.
//!
//! A held job has priority zero. No priority record exists for it, so `main` stops there.
//!
//! ## The factors
//!
//! [`Client::priorities`](crate::Client::priorities) returns a record for every pending job
//! that is not held. No call asks for one job, so `main` filters the list. A job that waits in
//! several partitions has one record per partition, each with its own factors.
//!
//! [`Priority`](crate::Priority) has two cases. `Fixed` is a priority that an administrator
//! set, and it has no factors. `Weighed` holds [`PriorityFactors`](crate::PriorityFactors),
//! where each value already has its `PriorityWeight*` setting applied. The values therefore add
//! up to the job's priority, with `nice` subtracted. `print_factors` shows the nice value with
//! its sign turned, so every printed line is a term of that sum.
//!
//! The controller sends a factor for every trackable resource it knows. `print_factors` keeps
//! those with a weight, as `sprio` does.
//!
//! ## The rank
//!
//! The rank is the job's place among the jobs it competes with. `competes` takes pending jobs
//! that are not held and that share a partition with this one.
//! [`Job::partition`](crate::Job::partition) is a comma-separated list for a job submitted to
//! several partitions, so `partitions` splits it.
//!
//! The rank is a guide. Backfill starts a lower job first when that delays no higher one.
//!
//! ## The expected start
//!
//! For a pending job, [`Job::start_time`](crate::Job::start_time) is the start the backfill
//! scheduler has planned. It is `None` until backfill has reached the job, and it moves as other
//! jobs end early.
//!
//! ## The fair share
//!
//! [`Client::shares`](crate::Client::shares) returns the standing of every association the
//! caller may see. An association is a user in an account, and
//! [`Job::association_id`](crate::Job::association_id) names the one the job runs under.
//! [`fair_share`](crate::AssociationShares::fair_share) runs from zero to one. It falls as the
//! association's share of the recent usage rises above its share of the cluster. The program
//! prints both sides.
//!
//! # Running it
//!
//! ```text
//! $ cargo run --example waiting 4
#![doc = include_str!("waiting.txt")]
//! ```
//!
//! Here `alice` has all of the recent usage and half of the shares, so her fair-share factor is
//! a third and adds 3333 of the 10000 that `PriorityWeightFairshare` allows.
//!
//! # Limits
//!
//! - A site with `PrivateData=jobs` or `PrivateData=usage` shows a user only their own jobs
//!   and associations. The rank then counts fewer rivals than the scheduler sees.
//! - The rank ignores `PriorityTier`. A partition with a higher tier is scheduled first,
//!   whatever the job priorities are.
//! - For a job array, the program reads the first record only.
//! - The three list calls return the whole queue. On a large cluster, cache them when
//!   explaining many jobs.
