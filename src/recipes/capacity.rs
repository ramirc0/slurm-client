//! Free cores, memory and GPUs in each partition.
//!
//! # Task
//!
//! Before a large submission, you want to know which partition can start the work now. `sinfo`
//! answers in node counts per state. This program answers in cores, memory and GPUs that a new
//! job could take.
//!
//! # Program
//!
//! `examples/capacity.rs`:
//!
#![doc = "```no_run"]
#![doc = include_str!("../../examples/capacity.rs")]
#![doc = "```"]
//!
//! # Walkthrough
//!
//! ## Two calls for the whole cluster
//!
//! `main` asks for every node once with [`Client::nodes`](crate::Client::nodes) and for every
//! partition once with [`Client::partitions`](crate::Client::partitions). The controller has no
//! call for the nodes of one partition, and a node may belong to several. The program therefore
//! indexes the nodes by name and looks each partition's members up in that index.
//!
//! [`Partition::nodes`](crate::Partition::nodes) is a [`Hostlist`](crate::Hostlist), which
//! holds Slurm's compressed form, such as `node[01-16],gpu[1-4]`.
//! [`Hostlist::expand`](crate::Hostlist::expand) turns it into one name per node.
//!
//! ## `takes_work`
//!
//! A node's idle cores are free only if the node accepts new jobs. A [`NodeState`](crate::NodeState)
//! has two parts. [`NodeBaseState`](crate::NodeBaseState) says what the node is doing, and
//! [`NodeStateFlags`](crate::NodeStateFlags) says what else is true of it. A draining node is
//! often `Mixed` or `Idle` with the `DRAIN` flag, so a test of the base state alone counts its
//! cores as free. `takes_work` needs a running base state and none of the flags that keep new
//! work away.
//!
//! The base state is matched by its three working values because the enum is non-exhaustive.
//! A state this crate does not know counts as not working.
//!
//! ## `gpus`
//!
//! [`Node::gres`](crate::Node::gres) is what the node has, such as `gpu:a100:4`, and
//! [`Node::gres_used`](crate::Node::gres_used) is what jobs hold, such as
//! `gpu:a100:2(IDX:0,2)`. [`Gres::entries`](crate::Gres::entries) splits either list and reads
//! the count, with or without a type and an index list. A node may list several GPU types, so
//! `gpus` sums every entry named `gpu`.
//!
//! ## `free_on`
//!
//! Free is the configured amount less the allocated amount. [`Node::alloc_memory`](crate::Node::alloc_memory)
//! is what jobs requested. [`Node::free_memory`](crate::Node::free_memory) is what the operating
//! system reports, and the scheduler does not use it. The subtractions saturate, because the two
//! sides of each come from different moments in the controller.
//!
//! # Running it
//!
//! ```text
//! $ cargo run --example capacity
#![doc = include_str!("capacity.txt")]
//! ```
//!
//! The private test cluster has one node of four cores in three partitions, and a running job
//! holds two cores. `tuned` is draining, which is a state of the partition and not of its node.
//!
//! # Limits
//!
//! - The sum ignores limits that the scheduler applies later. Examples are a partition's
//!   `MaxCPUsPerNode`, an association's `GrpTRES`, and a reservation that holds the node.
//! - A node in two partitions is counted in both rows. The rows do not add up to the cluster.
//! - Free cores on many nodes do not mean one job can have them on one node. Keep the per-node
//!   values from `free_on` to answer that.
//! - On a cluster with thousands of nodes, the node reply is several megabytes. Poll it no more
//!   often than you need.
