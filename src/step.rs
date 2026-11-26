//! Job steps, as slurmctld reports them.

use std::fmt;
use std::time::{Duration, SystemTime};

use crate::hostlist::Hostlist;
use crate::job::{JobId, JobState};
use crate::limit::Limit;
use crate::tres::Tres;
use crate::user::Uid;

/// Which step of a job.
///
/// # Examples
///
/// ```
/// use slurm_client::StepId;
///
/// assert_eq!(StepId::Number(0).to_string(), "0");
/// assert_eq!(StepId::Batch.to_string(), "batch");
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum StepId {
    /// A step that `srun` started, numbered from zero.
    Number(u32),
    /// The batch script.
    Batch,
    /// The container that holds processes started outside Slurm, such as over SSH.
    Extern,
    /// The shell of an interactive `salloc`.
    Interactive,
    /// A step that waits for resources and has no number yet.
    Pending,
}

impl fmt::Display for StepId {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Number(number) => number.fmt(f),
            Self::Batch => f.write_str("batch"),
            Self::Extern => f.write_str("extern"),
            Self::Interactive => f.write_str("interactive"),
            Self::Pending => f.write_str("pending"),
        }
    }
}

/// One job step, with every field of Slurm's `job_step_info_t`.
///
/// # Examples
///
/// ```no_run
/// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
/// for step in slurm.steps().await?.records {
///     println!("{}.{} runs {} tasks on {}", step.job_id, step.id, step.tasks, step.nodes);
/// }
/// # Ok(())
/// # }
/// ```
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Step {
    /// The job the step belongs to.
    pub job_id: JobId,
    /// The job's SLUID, the identifier Slurm gives each job across clusters. Slurm 25.11 and
    /// later.
    pub sluid: Option<u64>,
    /// Which of the job's steps this is.
    pub id: StepId,
    /// The component of a heterogeneous step.
    pub het_component: Option<u32>,
    /// The job's name. Slurm 25.11 and later.
    pub job_name: Option<String>,
    /// The step's working directory. Slurm 25.11 and later.
    pub work_dir: Option<String>,
    /// Where the step's standard error goes. Slurm 25.11 and later.
    pub std_err: Option<String>,
    /// Where the step's standard input comes from. Slurm 25.11 and later.
    pub std_in: Option<String>,
    /// Where the step's standard output goes. Slurm 25.11 and later.
    pub std_out: Option<String>,
    /// The first job of the array the step's job belongs to.
    pub array_job_id: Option<JobId>,
    /// The job's index in that array.
    pub array_task_id: Option<u32>,
    /// The job's owner.
    pub user_id: Uid,
    /// How many CPUs the step holds.
    pub cpus: u32,
    /// The lowest CPU frequency asked for, in kilohertz or as Slurm's `CPU_FREQ_*` bits.
    pub cpu_frequency_min: Option<u32>,
    /// The highest CPU frequency asked for.
    pub cpu_frequency_max: Option<u32>,
    /// The CPU frequency governor asked for, as Slurm's `CPU_FREQ_*` bits.
    pub cpu_frequency_governor: Option<u32>,
    /// How many tasks the step runs.
    pub tasks: u32,
    /// How tasks are spread over nodes, as Slurm's `SLURM_DIST_*` value.
    pub task_distribution: u32,
    /// The step's time limit.
    pub time_limit: Option<Limit<Duration>>,
    /// The step's state.
    pub state: JobState,
    /// The process ID of the `srun` that started the step.
    pub srun_pid: u32,
    /// The host that `srun` runs on.
    pub srun_host: Option<String>,
    /// When the step started.
    pub start_time: Option<SystemTime>,
    /// How long the step has run, without the time it was suspended.
    pub run_time: Duration,
    /// The cluster the step runs on.
    pub cluster: Option<String>,
    /// The OCI container bundle the step runs in.
    pub container: Option<String>,
    /// The OCI container's ID.
    pub container_id: Option<String>,
    /// The job's partition.
    pub partition: Option<String>,
    /// The ports held for MPI.
    pub reserved_ports: Option<String>,
    /// The nodes the step runs on.
    pub nodes: Hostlist,
    /// The index of each of those nodes in the controller's node table, ascending.
    pub node_indices: Vec<u32>,
    /// The step's name.
    pub name: Option<String>,
    /// The step's network specification.
    pub network: Option<String>,
    /// The command line that started the step.
    pub submit_line: Option<String>,
    /// The protocol version the step was started with.
    pub start_protocol_version: u16,
    /// The trackable resources the step holds, such as `cpu=2,mem=100M,node=1`.
    pub tres_alloc: Option<Tres>,
    /// CPUs for each unit of a resource, such as `gres/gpu:8`.
    pub cpus_per_tres: Option<Tres>,
    /// Mebibytes of memory for each unit of a resource.
    pub mem_per_tres: Option<Tres>,
    /// How tasks are bound to generic resources.
    pub tres_bind: Option<String>,
    /// The frequency of generic resources.
    pub tres_freq: Option<String>,
    /// Resources for the whole step.
    pub tres_per_step: Option<Tres>,
    /// Resources for each node.
    pub tres_per_node: Option<Tres>,
    /// Resources for each socket.
    pub tres_per_socket: Option<Tres>,
    /// Resources for each task.
    pub tres_per_task: Option<Tres>,
}
