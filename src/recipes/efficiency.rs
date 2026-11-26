//! Compare the CPU time and memory a job used with what it held.
//!
//! # Task
//!
//! A job asked for 16 cores and 64 GiB, and you want to know whether the next run needs them.
//! `seff` answers for one job from the accounting database. This program computes the same two
//! ratios for any number of jobs.
//!
//! # Program
//!
//! `examples/efficiency.rs`:
//!
#![doc = "```no_run"]
#![doc = include_str!("../../examples/efficiency.rs")]
#![doc = "```"]
//!
//! # Walkthrough
//!
//! ## One connection, two calls
//!
//! [`Client::accounting`](crate::Client::accounting) opens a connection to slurmdbd, and both
//! calls use it. [`Accounting::tres`](crate::Accounting::tres) returns the site's table of
//! trackable resources. [`Accounting::jobs`](crate::Accounting::jobs) returns the records that
//! a [`JobQuery`](crate::JobQuery) selects, here by job number. The query keeps the step
//! records, because both ratios come from them.
//!
//! ## `count`
//!
//! slurmdbd names resources by number, as in `1=2,2=1024,4=1`.
//! [`Tres::named`](crate::Tres::named) replaces each number with its name from the table, and
//! [`Tres::count_of`](crate::Tres::count_of) then reads one resource. The numbers of `cpu` and
//! `mem` are the same at every site, but those of GPUs and licenses are not, so the program
//! goes through the table for all of them.
//!
//! ## The CPU ratio
//!
//! [`JobRecord::total_cpu`](crate::JobRecord::total_cpu) is the CPU time of the job's
//! processes. slurmdbd stores it per step, and the decoder sums the ended steps into the job as
//! `sacct` does. The job held [`elapsed`](crate::JobRecord::elapsed) times its cores, which
//! [`tres_alloc`](crate::JobRecord::tres_alloc) counts under `cpu`. The ratio of the two is the
//! share of the held core time that did work.
//!
//! ## `peak_memory`
//!
//! Memory use sits on the steps, in [`StepUsage::tres_in`](crate::StepUsage::tres_in). Its
//! [`total`](crate::TresUsage::total) list sums the peaks of a step's tasks. The steps of a job
//! mostly run one after another, so the function takes the largest step and not their sum.
//!
//! The units differ between the two sides. In an allocation, `mem` counts mebibytes. In a
//! usage list it counts bytes. `report` divides the usage before it compares them.
//!
//! # Running it
//!
//! The job held two cores and 1 GiB for a script that kept one core busy and 400 MiB allocated.
//!
//! ```text
//! $ cargo run --example efficiency 4050175
#![doc = include_str!("efficiency.txt")]
//! ```
//!
//! # Limits
//!
//! - Memory use is sampled, every 30 seconds by default. A short job or a brief peak can show
//!   less than it used.
//! - A site with `JobAcctGatherType=jobacct_gather/none` records no usage. The program then
//!   prints that none is recorded.
//! - A job that was killed for memory can show a peak near its request. Read that as a job
//!   that needs more.
//! - Several steps that run at once use more together than the largest of them.
//! - A site with `PrivateData=jobs` shows a user only their own records.
