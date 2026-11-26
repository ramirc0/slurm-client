//! Submit a batch job, wait for it and report its result.
//!
//! # Task
//!
//! A pipeline step runs as a batch job, and the next step must not start until it ends well.
//! `sbatch --wait` does this from a shell. This program does it from Rust, and exits with the
//! job's own status so a caller such as `make` can test it.
//!
//! # Program
//!
//! `examples/submit_and_wait.rs`:
//!
#![doc = "```no_run"]
#![doc = include_str!("../../examples/submit_and_wait.rs")]
#![doc = "```"]
//!
//! # Walkthrough
//!
//! ## Submitting
//!
//! [`BatchJob::new`](crate::BatchJob::new) takes the script's text. As with `sbatch`, the job
//! starts in the caller's working directory with the caller's environment. `#SBATCH` lines in
//! the script are not read, so every option is a setter. `main` sets the three that most sites
//! need: a name, a time limit and a memory request. A cluster that schedules memory and sets no
//! default gives a job without a request the whole node, and such a job waits for an empty one.
//!
//! [`Client::submit`](crate::Client::submit) returns the job's number, or the controller's
//! refusal as [`Error::Slurm`](crate::Error::Slurm). A value that Slurm would misread fails
//! earlier with [`Error::Invalid`](crate::Error::Invalid), before anything is sent.
//!
//! ## `leave_the_queue`
//!
//! The loop asks the controller for the one job with [`Client::job`](crate::Client::job) every
//! five seconds. A controller can limit how often a user calls it, so a caller that tracks
//! many jobs SHOULD make one [`Client::jobs_of`](crate::Client::jobs_of) call per round instead.
//!
//! The loop ends in two cases. The first is a record that `still_going` rejects. The second is
//! no record: the controller drops a finished job after `MinJobAge`, five minutes by default,
//! and [`Client::job`](crate::Client::job) then returns an empty list instead of an error. A
//! caller that slept through the job's end lands there.
//!
//! ## `still_going`
//!
//! A [`JobState`](crate::JobState) is a base state and flags. A job whose processes have ended
//! keeps the `COMPLETING` flag while its nodes clean up, and its accounting record has no end
//! until that is done. A requeued job returns to `Pending`, so the loop keeps waiting for it.
//!
//! ## `final_record`
//!
//! The result comes from slurmdbd, which keeps it after the controller has forgotten the job.
//! [`Client::accounting`](crate::Client::accounting) opens one connection, and
//! [`JobQuery::by_id`](crate::JobQuery::by_id) selects the job whenever it ran.
//! [`without_steps`](crate::JobQuery::without_steps) leaves out the step records, which this
//! program does not read.
//!
//! The controller sends records to slurmdbd in batches, so the end may arrive seconds after the
//! job left the queue. The function retries until the record has an
//! [`end_time`](crate::JobRecord::end_time), for two minutes at most.
//!
//! ## The exit status
//!
//! [`JobRecord::exit_code`](crate::JobRecord::exit_code) is the batch script's wait status. A
//! job can fail with status zero, as a `Timeout` or a `Cancelled` job does. `main` therefore
//! tests the state first and passes a nonzero status through only when there is one.
//!
//! # Running it
//!
//! `works.sh` sleeps for 12 seconds and prints the host name.
//!
//! ```text
//! $ cargo run --example submit_and_wait works.sh 1 100
#![doc = include_str!("submit_and_wait.txt")]
//! ```
//!
//! # Limits
//!
//! - A cluster without slurmdbd fails in `final_record` with
//!   [`Error::NoAccounting`](crate::Error::NoAccounting). There, keep the last record that
//!   [`Client::job`](crate::Client::job) returned and read its
//!   [`exit_code`](crate::Job::exit_code).
//! - The program does not cancel the job when it is interrupted. Catch the signal and call
//!   [`Client::cancel`](crate::Client::cancel) for that.
//! - A job array has one record per task. This program reads only the first.
//! - The job's output goes to `slurm-<id>.out` in the working directory, as with `sbatch`.
