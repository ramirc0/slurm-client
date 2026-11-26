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

pub mod capacity;
pub mod shorten;
pub mod submit_and_wait;
pub mod waiting;
