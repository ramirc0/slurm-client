//! Nodes, as slurmctld reports them.

use std::time::SystemTime;

use bitflags::bitflags;

use crate::gres::Gres;
use crate::tres::Tres;
use crate::user::Uid;

/// One node, with every field of Slurm's `node_info_t`.
///
/// # Examples
///
/// ```no_run
/// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
/// use slurm_client::NodeBaseState;
///
/// for node in slurm.nodes().await?.records {
///     if node.state.base == NodeBaseState::Idle {
///         println!("{} has {} idle CPUs", node.name, node.cpus);
///     }
/// }
/// # Ok(())
/// # }
/// ```
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq)]
pub struct Node {
    /// The node's name.
    pub name: String,
    /// The host name slurmd runs under.
    pub hostname: Option<String>,
    /// The address the controller reaches the node at.
    pub address: Option<String>,
    /// The node's `BcastAddr`.
    pub broadcast_address: Option<String>,
    /// The port slurmd listens on.
    pub port: u16,
    /// The state the node takes after its pending reboot.
    pub next_state: Option<NodeState>,
    /// The node's state.
    pub state: NodeState,
    /// The Slurm version slurmd runs.
    pub version: Option<String>,
    /// How many CPUs the node is configured with.
    pub cpus: u16,
    /// How many baseboards.
    pub boards: u16,
    /// How many sockets.
    pub sockets: u16,
    /// How many cores per socket.
    pub cores_per_socket: u16,
    /// How many threads per core.
    pub threads_per_core: u16,
    /// The node's memory in mebibytes.
    pub real_memory: u64,
    /// The node's temporary disk space in mebibytes.
    pub tmp_disk: u32,
    /// The node's multi-category security label.
    pub mcs_label: Option<String>,
    /// The only user who may use the node.
    pub owner: Option<Uid>,
    /// How many cores are set aside for the system.
    pub specialized_cores: u16,
    /// Default task binding, as Slurm's `CPU_BIND_*` bits. Zero is unset.
    pub cpu_bind: u32,
    /// Mebibytes of memory set aside for the system.
    pub specialized_memory: u64,
    /// The CPUs set aside for the system, as abstract IDs.
    pub specialized_cpus: Option<String>,
    /// How many CPUs jobs can use, which leaves out the specialized ones.
    pub effective_cpus: u16,
    /// The one-minute load average.
    pub cpu_load: Option<f64>,
    /// Free memory in mebibytes, as the node last reported it.
    pub free_memory: Option<u64>,
    /// The node's scheduling weight. Lighter nodes are allocated first.
    pub weight: u32,
    /// The user who set the reason.
    pub reason_uid: Option<Uid>,
    /// When the node booted.
    pub boot_time: Option<SystemTime>,
    /// When the node last ran a job.
    pub last_busy: Option<SystemTime>,
    /// When the reason was set.
    pub reason_time: Option<SystemTime>,
    /// When a downed or drained node returns to service by itself.
    pub resume_after: Option<SystemTime>,
    /// When slurmd started.
    pub slurmd_start_time: Option<SystemTime>,
    /// How many CPUs are allocated to jobs.
    pub alloc_cpus: u16,
    /// Mebibytes of memory allocated to jobs.
    pub alloc_memory: u64,
    /// The trackable resources allocated to jobs, such as `cpu=8,mem=64G,gres/gpu=2`.
    pub alloc_tres: Option<Tres>,
    /// The allocated resources weighed by the partition's billing weights. Slurm 25.11 sends none.
    pub alloc_tres_weighted: f64,
    /// The node's CPU architecture.
    pub architecture: Option<String>,
    /// The features the node can have.
    pub features: Vec<String>,
    /// The features the node has now.
    pub active_features: Vec<String>,
    /// The node's generic resources, such as `gpu:4`.
    pub gres: Option<Gres>,
    /// The generic resources being drained.
    pub gres_drain: Option<Gres>,
    /// The generic resources in use, such as `gpu:2`.
    pub gres_used: Option<Gres>,
    /// The node's operating system.
    pub operating_system: Option<String>,
    /// The administrator's comment.
    pub comment: Option<String>,
    /// The node's `Extra` text.
    pub extra: Option<String>,
    /// The cloud instance's ID.
    pub instance_id: Option<String>,
    /// The cloud instance's type.
    pub instance_type: Option<String>,
    /// Why the node is down, drained or failing.
    pub reason: Option<String>,
    /// The node's energy use.
    pub energy: Energy,
    /// What external sensors measure at the node. Slurm 25.11 sends none.
    pub external_sensors: ExternalSensors,
    /// The node's power cap in watts. Slurm 25.11 sends none.
    pub power_cap: Option<u32>,
    /// The node's trackable resources, such as `cpu=32,mem=350000M,billing=32,gres/gpu=4`.
    pub tres: Option<Tres>,
    /// The reservation that holds the node.
    pub reservation: Option<String>,
    /// The state of the node's TLS certificate, as Slurm's `NODE_CERT_*` bits. Slurm 25.11 and
    /// later.
    pub certificate_flags: u16,
    /// When the node's TLS certificate was last renewed. Slurm 25.11 and later.
    pub certificate_renewed: Option<SystemTime>,
    /// The cores held back for jobs that use GPUs. Slurm 25.11 and later.
    pub gpu_cores: Option<String>,
    /// How many cores are held back for each GPU. Slurm 25.11 and later.
    pub reserved_cores_per_gpu: u16,
    /// The node's own `SlurmdParameters`. Slurm 25.11 and later.
    pub parameters: Option<String>,
    /// The node's place in each topology. Slurm 25.11 and later.
    pub topology: Option<String>,
}

/// A node's state: one base state and any number of flags.
///
/// # Examples
///
/// ```
/// use slurm_client::{NodeBaseState, NodeState, NodeStateFlags};
///
/// let state = NodeState { base: NodeBaseState::Idle, flags: NodeStateFlags::DRAIN };
/// assert!(state.flags.contains(NodeStateFlags::DRAIN));
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct NodeState {
    /// What the node is doing.
    pub base: NodeBaseState,
    /// What else is true of it.
    pub flags: NodeStateFlags,
}

/// What a node is doing.
///
/// # Examples
///
/// ```
/// use slurm_client::NodeBaseState;
///
/// assert_ne!(NodeBaseState::Idle, NodeBaseState::Mixed);
/// ```
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum NodeBaseState {
    /// Not yet known.
    Unknown,
    /// Unusable.
    Down,
    /// Free.
    Idle,
    /// Every CPU is allocated.
    Allocated,
    /// In error. Slurm no longer uses this state.
    Error,
    /// Some CPUs are allocated. The controller sends such a node as allocated or idle, and this
    /// crate marks it mixed by the rule Slurm's own commands use.
    Mixed,
    /// Reserved for future use.
    Future,
    /// A state this crate does not know, as Slurm numbers it.
    Other(u32),
}

bitflags! {
    /// What else is true of a node, as Slurm's `NODE_STATE_*` flags.
    ///
    /// # Examples
    ///
    /// ```
    /// use slurm_client::NodeStateFlags;
    ///
    /// let flags = NodeStateFlags::DRAIN | NodeStateFlags::NOT_RESPONDING;
    /// assert!(flags.intersects(NodeStateFlags::DRAIN | NodeStateFlags::FAIL));
    /// ```
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
    pub struct NodeStateFlags: u32 {
        /// On a Cray network that is being reconfigured.
        const NET = 1 << 4;
        /// In an advanced reservation.
        const RESERVED = 1 << 5;
        /// A request to clear the drain flag.
        const UNDRAIN = 1 << 6;
        /// Comes from a cloud.
        const CLOUD = 1 << 7;
        /// A request to return the node to service.
        const RESUME = 1 << 8;
        /// Takes no new work.
        const DRAIN = 1 << 9;
        /// Finishing its jobs.
        const COMPLETING = 1 << 10;
        /// Not answering the controller.
        const NOT_RESPONDING = 1 << 11;
        /// Powered down.
        const POWERED_DOWN = 1 << 12;
        /// Failing, and takes no new work.
        const FAIL = 1 << 13;
        /// Powering up.
        const POWERING_UP = 1 << 14;
        /// In a maintenance reservation.
        const MAINTENANCE = 1 << 15;
        /// A reboot is requested.
        const REBOOT_REQUESTED = 1 << 16;
        /// A request to cancel the pending reboot.
        const REBOOT_CANCEL = 1 << 17;
        /// Powering down.
        const POWERING_DOWN = 1 << 18;
        /// A dynamic node that has not registered.
        const DYNAMIC_FUTURE = 1 << 19;
        /// The reboot command was sent.
        const REBOOT_ISSUED = 1 << 20;
        /// Planned for a job by the backfill scheduler.
        const PLANNED = 1 << 21;
        /// Registered with an invalid configuration.
        const INVALID_REGISTRATION = 1 << 22;
        /// An administrator asked for a power down.
        const POWER_DOWN = 1 << 23;
        /// An administrator asked for a power up.
        const POWER_UP = 1 << 24;
        /// Drains, then powers down.
        const POWER_DRAIN = 1 << 25;
        /// A dynamic node that has registered.
        const DYNAMIC_NORMAL = 1 << 26;
    }
}

/// A node's energy use, as its energy accounting plugin measures it.
///
/// # Examples
///
/// ```
/// use slurm_client::Energy;
///
/// let unmeasured = Energy::default();
/// assert_eq!(unmeasured.current_watts, None);
/// ```
#[non_exhaustive]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Energy {
    /// Joules consumed when accounting started.
    pub base_consumed_energy: u64,
    /// Average power in watts.
    pub average_watts: u32,
    /// Joules consumed since accounting started.
    pub consumed_energy: Option<u64>,
    /// Power draw in watts at the last poll.
    pub current_watts: Option<u32>,
    /// Joules consumed as of the poll before the last.
    pub previous_consumed_energy: u64,
    /// When the node was last polled.
    pub poll_time: Option<SystemTime>,
    /// When the slurmd that took the readings started. Slurm 25.11 and later.
    pub slurmd_start_time: Option<SystemTime>,
}

/// What external sensors measure at a node.
///
/// # Examples
///
/// ```
/// use slurm_client::ExternalSensors;
///
/// assert_eq!(ExternalSensors::default().temperature, None);
/// ```
#[non_exhaustive]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ExternalSensors {
    /// Joules consumed.
    pub consumed_energy: Option<u64>,
    /// Temperature in degrees Celsius.
    pub temperature: Option<u32>,
    /// When the energy reading was taken.
    pub energy_update_time: Option<SystemTime>,
    /// Power draw in watts.
    pub current_watts: Option<u32>,
}
