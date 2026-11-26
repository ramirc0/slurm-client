//! Worked programs for common tasks, each with a walkthrough.
//!
//! Every recipe is a program under `examples/` in the crate's source. Run one on a host of your
//! cluster with `cargo run --example <name>`. The programs use only this crate, the standard
//! library and tokio.
//!
//! | Recipe | Task | Slurm's command |
//! | --- | --- | --- |
//! | [`capacity`] | Free cores, memory and GPUs in each partition | `sinfo` |
//! | [`submit_and_wait`] | Submit a batch job, wait for it and report its result | `sbatch --wait` |
//! | [`waiting`] | Explain why a job waits: reason, priority factors, rank and fair share | `squeue --start`, `sprio`, `sshare` |
//! | [`shorten`] | Lower the time limit of your pending jobs so backfill can start them | `scontrol update` |
//! | [`efficiency`] | Compare the CPU time and memory a job used with what it held | `seff` |
//! | [`usage`] | Sum core-hours and GPU-hours by user over a window | `sreport` |
//! | [`exporter`] | Write queue and scheduler metrics for Prometheus on a timer | `sdiag`, `squeue` |

pub mod capacity;
pub mod efficiency;
pub mod exporter;
pub mod shorten;
pub mod submit_and_wait;
pub mod usage;
pub mod waiting;
