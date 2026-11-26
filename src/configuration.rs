//! The cluster's configuration, as slurmctld reports it.

use std::ops::RangeInclusive;
use std::time::{Duration, SystemTime};

use crate::limit::Limit;
use crate::memory::Memory;
use crate::partition::{JobDefault, PreemptMode};
use crate::user::Uid;

/// The cluster's configuration, with every field of Slurm's `slurm_conf_t` that a controller
/// sends. Most fields are a slurm.conf parameter and are documented under that name in
/// `man slurm.conf`.
///
/// # Examples
///
/// ```no_run
/// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
/// let configuration = slurm.configuration().await?;
/// println!("{:?} runs Slurm {:?}", configuration.cluster_name, configuration.version);
/// println!("jobs are killed {:?} after their time limit", configuration.kill_wait);
/// # Ok(())
/// # }
/// ```
#[non_exhaustive]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each is a yes-or-no slurm.conf parameter"
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Configuration {
    /// When the controller last changed its configuration.
    pub updated: Option<SystemTime>,
    /// `AccountingStorageEnforce`, as Slurm's `ACCOUNTING_ENFORCE_*` bits.
    pub accounting_storage_enforce: u16,
    /// `AccountingStorageBackupHost`.
    pub accounting_storage_backup_host: Option<String>,
    /// `AccountingStorageHost`, where slurmdbd runs.
    pub accounting_storage_host: Option<String>,
    /// `AccountingStorageExternalHost`.
    pub accounting_storage_external_host: Option<String>,
    /// `AccountingStorageParameters`.
    pub accounting_storage_parameters: Option<String>,
    /// `AccountingStoragePort`.
    pub accounting_storage_port: u16,
    /// `AccountingStorageTRES`, the resources that accounting tracks.
    pub accounting_storage_tres: Option<String>,
    /// `AccountingStorageType`.
    pub accounting_storage_type: Option<String>,
    /// `AccountingStorageUser`. Slurm 25.11 sends none.
    pub accounting_storage_user: Option<String>,
    /// The settings of `acct_gather.conf`.
    pub acct_gather_conf: Vec<(String, String)>,
    /// `AcctGatherEnergyType`.
    pub acct_gather_energy_type: Option<String>,
    /// `AcctGatherFilesystemType`.
    pub acct_gather_filesystem_type: Option<String>,
    /// `AcctGatherInterconnectType`.
    pub acct_gather_interconnect_type: Option<String>,
    /// `AcctGatherNodeFreq`.
    pub acct_gather_node_frequency: Duration,
    /// `AcctGatherProfileType`.
    pub acct_gather_profile_type: Option<String>,
    /// `AuthAltTypes`.
    pub auth_alt_types: Option<String>,
    /// `AuthAltParameters`.
    pub auth_alt_parameters: Option<String>,
    /// `AuthInfo`.
    pub auth_info: Option<String>,
    /// `AuthType`.
    pub auth_type: Option<String>,
    /// `BatchStartTimeout`.
    pub batch_start_timeout: Duration,
    /// When slurmctld started.
    pub boot_time: Option<SystemTime>,
    /// `BurstBufferType`.
    pub burst_buffer_type: Option<String>,
    /// `BcastExclude`.
    pub bcast_exclude: Option<String>,
    /// `BcastParameters`.
    pub bcast_parameters: Option<String>,
    /// The settings of `cgroup.conf`.
    pub cgroup_conf: Vec<(String, String)>,
    /// `CliFilterPlugins`.
    pub cli_filter_plugins: Option<String>,
    /// `ClusterName`.
    pub cluster_name: Option<String>,
    /// `CommunicationParameters`.
    pub communication_parameters: Option<String>,
    /// `CompleteWait`.
    pub complete_wait: Duration,
    /// Internal switches, as Slurm's `CONF_FLAG_*` bits.
    pub flags: u32,
    /// The address of each controller, primary first.
    pub controller_addresses: Vec<String>,
    /// The host name of each controller, primary first, from `SlurmctldHost`.
    pub controller_hosts: Vec<String>,
    /// `CoreSpecPlugin`. Slurm 25.11 sends none.
    pub core_spec_plugin: Option<String>,
    /// `CpuFreqDef`, as Slurm's `CPU_FREQ_*` bits.
    pub cpu_frequency_default: Option<u32>,
    /// `CpuFreqGovernors`, as Slurm's `CPU_FREQ_*` bits.
    pub cpu_frequency_governors: u32,
    /// `CredType`.
    pub cred_type: Option<String>,
    /// `DefMemPerCPU` or `DefMemPerNode`. `None` is unlimited.
    pub default_memory: Option<Memory>,
    /// `DebugFlags`, as Slurm's `DEBUG_FLAG_*` bits.
    pub debug_flags: u64,
    /// `DependencyParameters`.
    pub dependency_parameters: Option<String>,
    /// `EioTimeout`.
    pub eio_timeout: Duration,
    /// `EnforcePartLimits`: 0 is `NO`, 1 is `ANY` and 2 is `ALL`.
    pub enforce_partition_limits: u16,
    /// `Epilog`.
    pub epilog: Vec<String>,
    /// `EpilogMsgTime`.
    pub epilog_message_time: Duration,
    /// `EpilogSlurmctld`.
    pub epilog_slurmctld: Vec<String>,
    /// The settings of `ext_sensors.conf`. Slurm 25.11 sends none.
    pub ext_sensors_conf: Vec<(String, String)>,
    /// `ExtSensorsType`. Slurm 25.11 sends none.
    pub ext_sensors_type: Option<String>,
    /// `ExtSensorsFreq`. Slurm 25.11 sends none.
    pub ext_sensors_frequency: Duration,
    /// `FederationParameters`.
    pub federation_parameters: Option<String>,
    /// `FirstJobId`.
    pub first_job_id: u32,
    /// `FairShareDampeningFactor`.
    pub fair_share_dampening_factor: u16,
    /// `GetEnvTimeout`. Slurm 25.11 sends none.
    pub get_env_timeout: Duration,
    /// `GresTypes`.
    pub gres_types: Option<String>,
    /// `GroupUpdateTime`.
    pub group_update_time: Duration,
    /// `GroupUpdateForce`.
    pub group_update_force: bool,
    /// `GpuFreqDef`.
    pub gpu_frequency_default: Option<String>,
    /// The hash of the controller's slurm.conf, which `DebugFlags=NO_CONF_HASH` turns off.
    pub hash_value: Option<u32>,
    /// `HealthCheckInterval`.
    pub health_check_interval: Duration,
    /// `HealthCheckNodeState`, as Slurm's `HEALTH_CHECK_*` bits.
    pub health_check_node_state: u16,
    /// `HealthCheckProgram`.
    pub health_check_program: Option<String>,
    /// `InactiveLimit`.
    pub inactive_limit: Duration,
    /// `InteractiveStepOptions`.
    pub interactive_step_options: Option<String>,
    /// `JobAcctGatherFrequency`.
    pub job_acct_gather_frequency: Option<String>,
    /// `JobAcctGatherType`.
    pub job_acct_gather_type: Option<String>,
    /// `JobAcctGatherParams`.
    pub job_acct_gather_parameters: Option<String>,
    /// `JobCompHost`.
    pub job_comp_host: Option<String>,
    /// `JobCompLoc`.
    pub job_comp_location: Option<String>,
    /// `JobCompParams`.
    pub job_comp_parameters: Option<String>,
    /// `JobCompPort`.
    pub job_comp_port: u32,
    /// `JobCompType`.
    pub job_comp_type: Option<String>,
    /// `JobCompUser`.
    pub job_comp_user: Option<String>,
    /// `JobContainerType`, which Slurm 25.11 calls `NamespaceType`.
    pub job_container_type: Option<String>,
    /// `JobDefaults`, the per-GPU defaults for jobs that ask for none.
    pub job_defaults: Vec<JobDefault>,
    /// `JobFileAppend`.
    pub job_file_append: bool,
    /// `JobRequeue`.
    pub job_requeue: bool,
    /// `JobSubmitPlugins`.
    pub job_submit_plugins: Option<String>,
    /// `KillOnBadExit`.
    pub kill_on_bad_exit: bool,
    /// `KillWait`.
    pub kill_wait: Duration,
    /// `LaunchParameters`.
    pub launch_parameters: Option<String>,
    /// `Licenses`.
    pub licenses: Option<String>,
    /// `LogTimeFormat`, as Slurm's `LOG_FMT_*` value.
    pub log_time_format: u16,
    /// `MaxArraySize`.
    pub max_array_size: u32,
    /// `MaxBatchRequeue`.
    pub max_batch_requeue: u32,
    /// `MaxDBDMsgs`.
    pub max_dbd_messages: u32,
    /// `MailDomain`.
    pub mail_domain: Option<String>,
    /// `MailProg`.
    pub mail_program: Option<String>,
    /// `MaxJobCount`.
    pub max_job_count: u32,
    /// `MaxJobId`.
    pub max_job_id: u32,
    /// `MaxMemPerCPU` or `MaxMemPerNode`. `None` is unlimited.
    pub max_memory: Option<Memory>,
    /// `MaxNodeCount`.
    pub max_node_count: u32,
    /// `MaxStepCount`.
    pub max_step_count: u32,
    /// `MaxTasksPerNode`.
    pub max_tasks_per_node: u16,
    /// `MCSPlugin`.
    pub mcs_plugin: Option<String>,
    /// `MCSParameters`.
    pub mcs_parameters: Option<String>,
    /// `MinJobAge`.
    pub min_job_age: Duration,
    /// The settings of `mpi.conf`.
    pub mpi_conf: Vec<(String, String)>,
    /// `MpiDefault`.
    pub mpi_default: Option<String>,
    /// `MpiParams`.
    pub mpi_parameters: Option<String>,
    /// `MessageTimeout`.
    pub message_timeout: Duration,
    /// The ID the next job gets.
    pub next_job_id: u32,
    /// The settings of each node features plugin.
    pub node_features_conf: Vec<PluginSettings>,
    /// `NodeFeaturesPlugins`.
    pub node_features_plugins: Option<String>,
    /// The prefix that the cluster's node names share. Slurm 25.11 sends none.
    pub node_prefix: Option<String>,
    /// `OverTimeLimit`.
    pub over_time_limit: Option<Limit<Duration>>,
    /// `PluginDir`.
    pub plugin_dir: Option<String>,
    /// `PlugStackConfig`.
    pub plug_stack_config: Option<String>,
    /// `PowerParameters`. Slurm 25.11 sends none.
    pub power_parameters: Option<String>,
    /// `PowerPlugin`. Slurm 25.11 sends none.
    pub power_plugin: Option<String>,
    /// `PreemptMode`.
    pub preempt_mode: PreemptMode,
    /// `PreemptParameters`.
    pub preempt_parameters: Option<String>,
    /// `PreemptType`.
    pub preempt_type: Option<String>,
    /// `PreemptExemptTime`.
    pub preempt_exempt_time: Option<Limit<Duration>>,
    /// `PrepParameters`.
    pub prep_parameters: Option<String>,
    /// `PrepPlugins`.
    pub prep_plugins: Option<String>,
    /// `PriorityDecayHalfLife`.
    pub priority_decay_half_life: Duration,
    /// `PriorityCalcPeriod`.
    pub priority_calc_period: Duration,
    /// `PriorityFavorSmall`.
    pub priority_favor_small: bool,
    /// `PriorityFlags`, as Slurm's `PRIORITY_FLAGS_*` bits.
    pub priority_flags: u16,
    /// `PriorityMaxAge`.
    pub priority_max_age: Duration,
    /// `PriorityParameters`.
    pub priority_parameters: Option<String>,
    /// `PriorityUsageResetPeriod`, as Slurm's `PRIORITY_RESET_*` value.
    pub priority_usage_reset_period: u16,
    /// `PriorityType`.
    pub priority_type: Option<String>,
    /// `PriorityWeightAge`.
    pub priority_weight_age: u32,
    /// `PriorityWeightAssoc`.
    pub priority_weight_association: u32,
    /// `PriorityWeightFairShare`.
    pub priority_weight_fair_share: u32,
    /// `PriorityWeightJobSize`.
    pub priority_weight_job_size: u32,
    /// `PriorityWeightPartition`.
    pub priority_weight_partition: u32,
    /// `PriorityWeightQOS`.
    pub priority_weight_qos: u32,
    /// `PriorityWeightTRES`.
    pub priority_weight_tres: Option<String>,
    /// `PrivateData`, as Slurm's `PRIVATE_DATA_*` bits.
    pub private_data: u16,
    /// `ProctrackType`.
    pub proctrack_type: Option<String>,
    /// `Prolog`.
    pub prolog: Vec<String>,
    /// `PrologTimeout`. Before Slurm 25.11 it is `PrologEpilogTimeout`.
    pub prolog_timeout: Option<Duration>,
    /// `EpilogTimeout`. Before Slurm 25.11 it is `PrologEpilogTimeout`.
    pub epilog_timeout: Option<Duration>,
    /// `CertmgrParameters`. Slurm 25.11 and later.
    pub certmgr_parameters: Option<String>,
    /// `CertmgrType`. Slurm 25.11 and later.
    pub certmgr_type: Option<String>,
    /// `CliFilterParameters`. Slurm 25.11 and later.
    pub cli_filter_parameters: Option<String>,
    /// `DataParserParameters`. Slurm 25.11 and later.
    pub data_parser_parameters: Option<String>,
    /// `HashPlugin`. Slurm 25.11 and later.
    pub hash_plugin: Option<String>,
    /// `HttpParserType`. Slurm 25.11 and later.
    pub http_parser_type: Option<String>,
    /// `MetricsType`. Slurm 25.11 and later.
    pub metrics_type: Option<String>,
    /// `TLSParameters`. Slurm 25.11 and later.
    pub tls_parameters: Option<String>,
    /// `TLSType`. Slurm 25.11 and later.
    pub tls_type: Option<String>,
    /// `UrlParserType`. Slurm 25.11 and later.
    pub url_parser_type: Option<String>,
    /// `PrologSlurmctld`.
    pub prolog_slurmctld: Vec<String>,
    /// `PrologFlags`, as Slurm's `PROLOG_FLAG_*` bits.
    pub prolog_flags: u16,
    /// `PropagatePrioProcess`.
    pub propagate_prio_process: u16,
    /// `PropagateResourceLimits`.
    pub propagate_resource_limits: Option<String>,
    /// `PropagateResourceLimitsExcept`.
    pub propagate_resource_limits_except: Option<String>,
    /// `RebootProgram`.
    pub reboot_program: Option<String>,
    /// `ReconfigFlags`, as Slurm's `RECONFIG_*` bits.
    pub reconfig_flags: u16,
    /// `RequeueExit`.
    pub requeue_exit: Option<String>,
    /// `RequeueExitHold`.
    pub requeue_exit_hold: Option<String>,
    /// `ResumeFailProgram`.
    pub resume_fail_program: Option<String>,
    /// `ResumeProgram`.
    pub resume_program: Option<String>,
    /// `ResumeRate`, in nodes per minute.
    pub resume_rate: u16,
    /// `ResumeTimeout`.
    pub resume_timeout: Duration,
    /// `ResvEpilog`.
    pub reservation_epilog: Option<String>,
    /// `ResvOverRun`.
    pub reservation_over_run: Option<Limit<Duration>>,
    /// `ResvProlog`.
    pub reservation_prolog: Option<String>,
    /// `ReturnToService`.
    pub return_to_service: u16,
    /// `SchedulerParameters`.
    pub scheduler_parameters: Option<String>,
    /// `SlurmSchedLogFile`.
    pub scheduler_log_file: Option<String>,
    /// `SlurmSchedLogLevel`.
    pub scheduler_log_level: u16,
    /// `SchedulerTimeSlice`.
    pub scheduler_time_slice: Duration,
    /// `SchedulerType`.
    pub scheduler_type: Option<String>,
    /// `ScronParameters`.
    pub scron_parameters: Option<String>,
    /// `SelectType`.
    pub select_type: Option<String>,
    /// The settings of the select plugin.
    pub select_conf: Vec<(String, String)>,
    /// `SelectTypeParameters`, as Slurm's `CR_*` bits.
    pub select_type_parameters: u16,
    /// The path of the controller's slurm.conf.
    pub slurm_conf: Option<String>,
    /// The user that slurmctld runs as.
    pub slurm_user_id: Uid,
    /// `SlurmUser`.
    pub slurm_user_name: Option<String>,
    /// The user that slurmd runs as.
    pub slurmd_user_id: Uid,
    /// `SlurmdUser`.
    pub slurmd_user_name: Option<String>,
    /// `SlurmctldAddr`.
    pub slurmctld_address: Option<String>,
    /// `SlurmctldDebug`, as a syslog-like level.
    pub slurmctld_debug: u16,
    /// `SlurmctldLogFile`.
    pub slurmctld_log_file: Option<String>,
    /// `SlurmctldParameters`.
    pub slurmctld_parameters: Option<String>,
    /// `SlurmctldPidFile`.
    pub slurmctld_pid_file: Option<String>,
    /// `SlurmctldPort`, the first port when there are several.
    pub slurmctld_port: u32,
    /// How many ports slurmctld listens on.
    pub slurmctld_port_count: u16,
    /// `SlurmctldPrimaryOffProg`.
    pub slurmctld_primary_off_program: Option<String>,
    /// `SlurmctldPrimaryOnProg`.
    pub slurmctld_primary_on_program: Option<String>,
    /// `SlurmctldSyslogDebug`.
    pub slurmctld_syslog_debug: u16,
    /// `SlurmctldTimeout`.
    pub slurmctld_timeout: Duration,
    /// `SlurmdDebug`.
    pub slurmd_debug: u16,
    /// `SlurmdLogFile`.
    pub slurmd_log_file: Option<String>,
    /// `SlurmdParameters`.
    pub slurmd_parameters: Option<String>,
    /// `SlurmdPidFile`.
    pub slurmd_pid_file: Option<String>,
    /// `SlurmdPort`.
    pub slurmd_port: u32,
    /// `SlurmdSpoolDir`.
    pub slurmd_spool_dir: Option<String>,
    /// `SlurmdSyslogDebug`.
    pub slurmd_syslog_debug: u16,
    /// `SlurmdTimeout`.
    pub slurmd_timeout: Duration,
    /// `SrunEpilog`.
    pub srun_epilog: Option<String>,
    /// `SrunPortRange`.
    pub srun_port_range: Option<RangeInclusive<u16>>,
    /// `SrunProlog`.
    pub srun_prolog: Option<String>,
    /// `StateSaveLocation`.
    pub state_save_location: Option<String>,
    /// `SuspendExcNodes`.
    pub suspend_exclude_nodes: Option<String>,
    /// `SuspendExcParts`.
    pub suspend_exclude_partitions: Option<String>,
    /// `SuspendExcStates`.
    pub suspend_exclude_states: Option<String>,
    /// `SuspendProgram`.
    pub suspend_program: Option<String>,
    /// `SuspendRate`, in nodes per minute.
    pub suspend_rate: u16,
    /// `SuspendTime`.
    pub suspend_time: Option<Limit<Duration>>,
    /// `SuspendTimeout`.
    pub suspend_timeout: Duration,
    /// `SwitchParameters`.
    pub switch_parameters: Option<String>,
    /// `SwitchType`.
    pub switch_type: Option<String>,
    /// `TaskEpilog`.
    pub task_epilog: Option<String>,
    /// `TaskProlog`.
    pub task_prolog: Option<String>,
    /// `TaskPlugin`.
    pub task_plugin: Option<String>,
    /// `TaskPluginParam`, as Slurm's `CPU_BIND_*` bits.
    pub task_plugin_parameters: u32,
    /// `TCPTimeout`.
    pub tcp_timeout: Duration,
    /// `TmpFS`.
    pub tmp_fs: Option<String>,
    /// `TopologyParam`.
    pub topology_parameters: Option<String>,
    /// `TopologyPlugin`.
    pub topology_plugin: Option<String>,
    /// `TreeWidth`.
    pub tree_width: u16,
    /// `UnkillableStepProgram`.
    pub unkillable_step_program: Option<String>,
    /// `UnkillableStepTimeout`.
    pub unkillable_step_timeout: Duration,
    /// The controller's Slurm version.
    pub version: Option<String>,
    /// `VSizeFactor`, in percent.
    pub vsize_factor: u16,
    /// `WaitTime`.
    pub wait_time: Duration,
    /// `X11Parameters`.
    pub x11_parameters: Option<String>,
}

/// The settings of one plugin, as key and value pairs.
///
/// # Examples
///
/// ```no_run
/// # async fn show(slurm: &slurm_client::Client) -> Result<(), slurm_client::Error> {
/// for plugin in slurm.configuration().await?.node_features_conf {
///     println!("{} has {} settings", plugin.name, plugin.settings.len());
/// }
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PluginSettings {
    /// The plugin's name.
    pub name: String,
    /// Each setting's name and value.
    pub settings: Vec<(String, String)>,
}
