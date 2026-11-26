//! Lower the time limit of your pending jobs so backfill can start them.
//!
//! # Task
//!
//! You submitted a batch of jobs with the partition's full time limit, and they wait behind a
//! large job. Backfill starts a waiting job early only if the job would end before the large
//! one is due to start, and it judges that by the time limit. Jobs with an honest, short limit
//! slip into the gaps. `scontrol update JobId=<id> TimeLimit=<minutes>` changes one job. This
//! program changes every pending job of yours in a partition.
//!
//! # Program
//!
//! `examples/shorten.rs`:
//!
#![doc = "```no_run"]
#![doc = include_str!("../../examples/shorten.rs")]
#![doc = "```"]
//!
//! # Walkthrough
//!
//! ## Whose jobs
//!
//! [`Client::jobs_of`](crate::Client::jobs_of) has the controller filter by owner, which is
//! cheaper than reading the whole queue. It takes a [`Uid`](crate::Uid). The standard library
//! has no `getuid`, and this crate forbids unsafe code, so `main` reads the owner of
//! `/proc/self`, which is the calling process's user.
//!
//! The controller identifies the caller by the credential on each request, not by this number.
//! Asking for another user's jobs works where the site allows it. Changing them does not.
//!
//! ## Which jobs
//!
//! `main` keeps the jobs that are pending in the named partition, and `outlasts` keeps those
//! with a longer limit than the new one. [`Job::time_limit`](crate::Job::time_limit) has three
//! cases. `Some(Limit::Finite(_))` is a limit in force. `Some(Limit::Unlimited)` is a job with
//! none. `None` is a job that takes the partition's limit when it starts. The last two count as
//! longer than any new limit.
//!
//! A job submitted to several partitions has them all in
//! [`Job::partition`](crate::Job::partition), such as `debug,long`. The comparison is exact, so
//! this program leaves such a job alone.
//!
//! ## The change
//!
//! A [`JobUpdate`](crate::JobUpdate) holds only what should change, and the same value serves
//! every job. [`Client::update`](crate::Client::update) sends what `scontrol update` sends.
//! Slurm counts a time limit in whole minutes.
//!
//! A pending job array is one record, and one update changes every task that has not started.
//!
//! ## Refusals
//!
//! The controller decides who may change what. A user may lower a limit on their own job. A
//! raise needs an operator. The program treats a refusal as a result for that job and carries
//! on with the others. It handles two shapes:
//!
//! - [`Error::Slurm`](crate::Error::Slurm) holds one [`ReturnCode`](crate::ReturnCode) for the
//!   whole request. It displays as Slurm's name, number and sentence.
//! - [`Error::Refused`](crate::Error::Refused) holds a [`JobRefusal`](crate::JobRefusal) for
//!   each group of array tasks that the controller refused, which may be some of them.
//!
//! Any other error, such as [`Error::Unreachable`](crate::Error::Unreachable), is not about one
//! job, so it ends the program.
//!
//! # Running it
//!
//! ```text
//! $ cargo run --example shorten 10 debug | head -5
#![doc = include_str!("shorten.txt")]
//! ```
//!
//! Job 8 is an array of five tasks. One job in the test cluster was submitted with
//! `--time-min=2`, and the controller refuses to take it below that:
//!
//! ```text
//! $ cargo run --example shorten 1 debug
//! job 27: refused: ESLURM_INVALID_TIME_MIN_LIMIT (2124): Invalid time-min specification (exceeds job's time or other limits)
//! Error: "the controller refused 1 of the changes"
//! ```
//!
//! # Limits
//!
//! - The change cannot be undone by the user. Only an operator can raise the limit again.
//! - A job that runs past its limit is killed. Set a limit the job can meet.
//! - The program makes one call per job. For thousands of jobs, pause between calls, because a
//!   controller can limit how often a user calls it.
//! - Running jobs are skipped. The controller would accept a lower limit for them too.
