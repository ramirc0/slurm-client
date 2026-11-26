//! Write queue and scheduler metrics for Prometheus on a timer.
//!
//! # Task
//!
//! You run the cluster and want graphs and alerts: how deep the queue is, how long a scheduling
//! cycle takes, whether records pile up on their way to slurmdbd. `sdiag` and `squeue` print
//! these numbers once. This program samples them every few seconds and writes them in the
//! Prometheus text format, to a file that node\_exporter's textfile collector serves.
//!
//! # Program
//!
//! `examples/exporter.rs`:
//!
#![doc = "```no_run"]
#![doc = include_str!("../../examples/exporter.rs")]
#![doc = "```"]
//!
//! # Walkthrough
//!
//! ## One client for the life of the process
//!
//! [`Client::connect`](crate::Client::connect) asks the controller which protocol version it
//! accepts, and the controller logs an error for each version it rejects. `main` connects once,
//! before the loop, so that happens once. Each later call opens its own connection to the
//! controller and signs its own request, so the client holds nothing that an outage could
//! break.
//!
//! A program that a timer starts anew for each sample SHOULD set
//! [`Config::protocol`](crate::Config::protocol) instead. `connect` then sends nothing.
//!
//! ## `sample`
//!
//! One round is two calls. [`Client::jobs`](crate::Client::jobs) returns the queue, and the
//! function counts jobs and cores by [`JobBaseState`](crate::JobBaseState). The label is the
//! state's name in lower case. A state this crate does not know still gets a label, because
//! the enum carries the raw number.
//!
//! [`Client::statistics`](crate::Client::statistics) returns what `sdiag` prints, as
//! [`Statistics`](crate::Statistics) with a part for the main scheduler and one for backfill.
//! Durations are typed, so the function converts them to seconds, the unit Prometheus expects.
//! The counters start from zero when the controller restarts or an operator resets them, which
//! Prometheus's `rate` handles.
//!
//! Three of the numbers tell most about the controller's health:
//!
//! - `slurm_scheduler_last_cycle_seconds` rises when the scheduler has too much to consider.
//! - `slurm_agent_queue` rises when the controller cannot reach its nodes.
//! - `slurm_dbd_agent_queue` rises when slurmdbd is down or slow. The controller drops records
//!   once that queue is full.
//!
//! ## An outage
//!
//! `sample` returns the first error of its round. `main` does not pass it on. It prints the
//! error and publishes `slurm_up 0` alone, so the graphs show a gap and an alert on `slurm_up`
//! can fire. The next round tries again. With several controllers in slurm.conf, each call
//! tries them in order, so a failover needs no code here.
//!
//! ## `publish`
//!
//! node\_exporter may read the file at any moment. `publish` writes a draft beside it and
//! renames the draft over it, which replaces the file in one step. The draft ends in `.tmp`,
//! and the collector reads only files that end in `.prom`.
//!
//! # Running it
//!
//! ```text
//! $ cargo run --example exporter /tmp/slurm.prom 2 &
//! $ cat /tmp/slurm.prom
#![doc = include_str!("exporter.txt")]
//! ```
//!
//! With the controller frozen, a round ends after
//! [`Config::timeout`](crate::Config::timeout):
//!
//! ```text
//! no sample: no answer: cluster:6817: no reply within 10s
//! $ cat /tmp/slurm.prom
//! slurm_up 0
//! ```
//!
//! # Limits
//!
//! - A pending job array is one record until its tasks start, so `slurm_jobs` counts it once.
//! - The job list of a large cluster is megabytes. A pause under 15 seconds adds load for
//!   little gain, because Prometheus scrapes at about that pace.
//! - The file has no `# HELP` or `# TYPE` lines. Prometheus accepts that and treats each
//!   series as untyped.
//! - Labels per user or per account make many series. Add them only for what you will graph.
