//! A client for the Slurm workload manager that speaks Slurm's own RPC protocol to slurmctld, as
//! squeue, sinfo and scontrol do. It needs no Slurm library or command. It frames its own messages
//! and asks the local munged or SACK socket for the credential that signs each one.
//!
//! [`Config::discover`] reads slurm.conf, and a [`Client`] makes the calls. Each call returns typed
//! records that hold every field Slurm sends. The [`recipes`] walk through whole programs.
//!
//! # Examples
//!
//! ```no_run
//! # async fn show() -> Result<(), slurm_client::Error> {
//! use slurm_client::{Client, Config};
//!
//! let slurm = Client::connect(Config::discover()?).await?;
//! for partition in slurm.partitions().await?.records {
//!     println!("{} {:?} {}", partition.name, partition.state, partition.nodes);
//! }
//! # Ok(())
//! # }
//! ```

mod accounting;
mod association;
mod auth;
mod client;
mod conf;
mod configuration;
#[cfg(any(test, fuzzing))]
mod decoders;
mod error;
mod frame;
mod gres;
mod hostlist;
mod job;
mod license;
mod limit;
mod listing;
mod memory;
mod message;
mod node;
mod pack;
mod partition;
mod priority;
mod protocol;
pub mod recipes;
mod reservation;
mod rpc;
mod share;
mod statistics;
mod step;
mod tres;
mod user;

pub use accounting::{JobQuery, JobRecord, JobRecordFlags, StepRecord, StepUsage, TresUsage};
pub use association::{Association, AssociationFlags};
pub use auth::Auth;
pub use client::{Accounting, Client, Config};
pub use configuration::{Configuration, PluginSettings};
#[cfg(fuzzing)]
pub use decoders::every as decode_every;
pub use error::{DecodeError, Error, JobRefusal, ReturnCode};
pub use gres::{Gres, GresEntry, GresError};
pub use hostlist::{Hostlist, HostlistError};
pub use job::{
    BatchJob, ExitCode, Job, JobBaseState, JobFlags, JobId, JobResources, JobShared, JobState,
    JobStateFlags, JobUpdate, MailFlags, MultiCore, StateReason,
};
pub use license::License;
pub use limit::Limit;
pub use listing::Listing;
pub use memory::Memory;
pub use message::MessageType;
pub use node::{Energy, ExternalSensors, Node, NodeBaseState, NodeState, NodeStateFlags};
pub use partition::{
    JobDefault, Oversubscribe, Partition, PartitionFlags, PartitionState, PreemptMode,
};
pub use priority::{JobPriority, Priority, PriorityFactors, TresPriority};
pub use protocol::Protocol;
pub use reservation::{Reservation, ReservationFlags, ReservedCores};
pub use share::{AssociationShares, RawShares, Shares, TresShares};
pub use statistics::{
    BackfillExits, BackfillStatistics, MessageStatistics, PendingRpcs, QueuedRpc,
    RpcQueueStatistics, SchedulerExits, SchedulerStatistics, Statistics, UserStatistics,
};
pub use step::{Step, StepId};
pub use tres::{Tres, TresCount, TresError, TresKind};
pub use user::{Gid, Uid};
