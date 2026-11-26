//! `REQUEST_BUILD_INFO` and its reply.

use std::time::Duration;

use super::partitions::job_default;
use crate::configuration::{Configuration, PluginSettings};
use crate::error::DecodeError;
use crate::memory::Memory;
use crate::pack::{INFINITE64, Pack, Unpack};
use crate::partition::PreemptMode;
use crate::protocol::Protocol;
use crate::user::Uid;

/// A request for the configuration, whatever its last update.
pub(crate) fn request(_protocol: Protocol) -> Vec<u8> {
    let mut body = Pack::default();
    body.time(0);
    body.into_bytes()
}

fn seconds(seconds: impl Into<u64>) -> Duration {
    Duration::from_secs(seconds.into())
}

fn minutes(minutes: impl Into<u64>) -> Duration {
    Duration::from_secs(minutes.into() * 60)
}

/// A cluster-wide memory limit, where `INFINITE64` is no limit.
fn memory(megabytes: u64) -> Option<Memory> {
    Memory::from_wire(Some(megabytes).filter(|&megabytes| megabytes != INFINITE64))
}

/// `unpack_config_key_pair`, in a list.
fn key_pairs(u: &mut Unpack) -> Result<Vec<(String, String)>, DecodeError> {
    u.list(|u| {
        let name = u.str()?.unwrap_or_default();
        let value = u.str()?.unwrap_or_default();
        Ok((name, value))
    })
}

/// `unpack_config_plugin_params`.
fn plugin_settings(u: &mut Unpack) -> Result<PluginSettings, DecodeError> {
    let name = u.str()?.unwrap_or_default();
    let key_pairs = key_pairs(u)?;
    Ok(PluginSettings {
        name,
        settings: key_pairs,
    })
}

/// A string that 25.11 added to the layout.
fn added(u: &mut Unpack, protocol: Protocol) -> Result<Option<String>, DecodeError> {
    if protocol >= Protocol::V25_11 {
        u.str()
    } else {
        Ok(None)
    }
}

/// A string that 25.11 dropped from the layout.
fn dropped(u: &mut Unpack, protocol: Protocol) -> Result<Option<String>, DecodeError> {
    if protocol >= Protocol::V25_11 {
        Ok(None)
    } else {
        u.str()
    }
}

/// The programs of a prolog or epilog setting. 25.11 allows several and packs an array.
fn scripts(u: &mut Unpack, protocol: Protocol) -> Result<Vec<String>, DecodeError> {
    if protocol >= Protocol::V25_11 {
        u.str_array()
    } else {
        Ok(u.str()?.into_iter().collect())
    }
}

/// Decodes a `RESPONSE_BUILD_INFO` body, as `_unpack_slurm_ctl_conf_msg` does.
#[expect(clippy::similar_names, reason = "the walk keeps Slurm's field names")]
pub(crate) fn decode(body: &[u8], protocol: Protocol) -> Result<Configuration, DecodeError> {
    let u = &mut Unpack::new(body);
    let last_update = u.opt_time()?;
    let accounting_storage_enforce = u.u16()?;
    let accounting_storage_backup_host = u.str()?;
    let accounting_storage_host = u.str()?;
    let accounting_storage_ext_host = u.str()?;
    let accounting_storage_params = u.str()?;
    let accounting_storage_port = u.u16()?;
    let accounting_storage_tres = u.str()?;
    let accounting_storage_type = u.str()?;
    let accounting_storage_user = dropped(u, protocol)?;
    let acct_gather_conf = key_pairs(u)?;
    let acct_gather_energy_type = u.str()?;
    let acct_gather_filesystem_type = u.str()?;
    let acct_gather_interconnect_type = u.str()?;
    let acct_gather_node_freq = u.u16()?;
    let acct_gather_profile_type = u.str()?;
    let authalttypes = u.str()?;
    let authalt_params = u.str()?;
    let authinfo = u.str()?;
    let authtype = u.str()?;
    let batch_start_timeout = u.u16()?;
    let boot_time = u.opt_time()?;
    let bb_type = u.str()?;
    let bcast_exclude = u.str()?;
    let bcast_parameters = u.str()?;
    let certmgr_params = added(u, protocol)?;
    let certmgr_type = added(u, protocol)?;
    let cgroup_conf = key_pairs(u)?;
    let cli_filter_params = added(u, protocol)?;
    let cli_filter_plugins = u.str()?;
    let cluster_name = u.str()?;
    let comm_params = u.str()?;
    let complete_wait = u.u16()?;
    let conf_flags = u.u32()?;
    let control_addr = u.str_array()?;
    let control_machine = u.str_array()?;
    let core_spec_plugin = dropped(u, protocol)?;
    let cpu_freq_def = u.opt_u32()?;
    let cpu_freq_govs = u.u32()?;
    let cred_type = u.str()?;
    let data_parser_parameters = added(u, protocol)?;
    let def_mem_per_cpu = u.u64()?;
    let debug_flags = u.u64()?;
    let dependency_params = u.str()?;
    let eio_timeout = u.u16()?;
    let enforce_part_limits = u.u16()?;
    let epilog = scripts(u, protocol)?;
    let epilog_msg_time = u.u32()?;
    let epilog_slurmctld = scripts(u, protocol)?;
    let epilog_timeout = if protocol >= Protocol::V25_11 {
        u.opt_u16()?
    } else {
        None
    };
    let (ext_sensors_conf, ext_sensors_type, ext_sensors_freq) = if protocol >= Protocol::V25_11 {
        (Vec::new(), None, 0)
    } else {
        (key_pairs(u)?, u.str()?, u.u16()?)
    };
    let fed_params = u.str()?;
    let first_job_id = u.u32()?;
    let fs_dampening_factor = u.u16()?;
    let get_env_timeout = if protocol >= Protocol::V25_11 {
        0
    } else {
        u.u16()?
    };
    let gres_plugins = u.str()?;
    let group_time = u.u16()?;
    let group_force = u.u16()?;
    let gpu_freq_def = u.str()?;
    let hash_plugin = added(u, protocol)?;
    let hash_val = u.opt_u32()?;
    let health_check_interval = u.u16()?;
    let health_check_node_state = u.u16()?;
    let health_check_program = u.str()?;
    let http_parser_type = added(u, protocol)?;
    let inactive_limit = u.u16()?;
    let interactive_step_opts = u.str()?;
    let job_acct_gather_freq = u.str()?;
    let job_acct_gather_type = u.str()?;
    let job_acct_gather_params = u.str()?;
    let job_comp_host = u.str()?;
    let job_comp_loc = u.str()?;
    let job_comp_params = u.str()?;
    let job_comp_port = u.u32()?;
    let job_comp_type = u.str()?;
    let job_comp_user = u.str()?;
    let job_container_plugin = u.str()?;
    let job_defaults_list = u.list(job_default)?;
    let job_file_append = u.u16()?;
    let job_requeue = u.u16()?;
    let job_submit_plugins = u.str()?;
    let kill_on_bad_exit = u.u16()?;
    let kill_wait = u.u16()?;
    let launch_params = u.str()?;
    let licenses = u.str()?;
    let log_fmt = u.u16()?;
    let max_array_sz = u.u32()?;
    let max_batch_requeue = u.u32()?;
    let max_dbd_msgs = u.u32()?;
    let mail_domain = u.str()?;
    let mail_prog = u.str()?;
    let max_job_cnt = u.u32()?;
    let max_job_id = u.u32()?;
    let max_mem_per_cpu = u.u64()?;
    let max_node_cnt = u.u32()?;
    let max_step_cnt = u.u32()?;
    let max_tasks_per_node = u.u16()?;
    let mcs_plugin = u.str()?;
    let mcs_plugin_params = u.str()?;
    let metrics_type = added(u, protocol)?;
    let min_job_age = u.u32()?;
    let mpi_conf = key_pairs(u)?;
    let mpi_default = u.str()?;
    let mpi_params = u.str()?;
    let msg_timeout = u.u16()?;
    let next_job_id = u.u32()?;
    let node_features_conf = u.list(plugin_settings)?;
    let node_features_plugins = u.str()?;
    let node_prefix = dropped(u, protocol)?;
    let over_time_limit = u.limit_u16()?;
    let plugindir = u.str()?;
    let plugstack = u.str()?;
    let power_parameters = dropped(u, protocol)?;
    let power_plugin = dropped(u, protocol)?;
    let preempt_mode = u.u16()?;
    let preempt_params = u.str()?;
    let preempt_type = u.str()?;
    let preempt_exempt_time = u.limit_u32()?;
    let prep_params = u.str()?;
    let prep_plugins = u.str()?;
    let priority_decay_hl = u.u32()?;
    let priority_calc_period = u.u32()?;
    let priority_favor_small = u.u16()?;
    let priority_flags = u.u16()?;
    let priority_max_age = u.u32()?;
    let priority_params = u.str()?;
    let priority_reset_period = u.u16()?;
    let priority_type = u.str()?;
    let priority_weight_age = u.u32()?;
    let priority_weight_assoc = u.u32()?;
    let priority_weight_fs = u.u32()?;
    let priority_weight_js = u.u32()?;
    let priority_weight_part = u.u32()?;
    let priority_weight_qos = u.u32()?;
    let priority_weight_tres = u.str()?;
    let private_data = u.u16()?;
    let proctrack_type = u.str()?;
    let prolog = scripts(u, protocol)?;
    // Until 25.11 one `PrologEpilogTimeout` comes here, for both.
    let prolog_epilog_timeout = if protocol >= Protocol::V25_11 {
        epilog_timeout
    } else {
        u.opt_u16()?
    };
    let prolog_slurmctld = scripts(u, protocol)?;
    let prolog_timeout = if protocol >= Protocol::V25_11 {
        u.opt_u16()?
    } else {
        prolog_epilog_timeout
    };
    let prolog_flags = u.u16()?;
    let propagate_prio_process = u.u16()?;
    let propagate_rlimits = u.str()?;
    let propagate_rlimits_except = u.str()?;
    let reboot_program = u.str()?;
    let reconfig_flags = u.u16()?;
    let requeue_exit = u.str()?;
    let requeue_exit_hold = u.str()?;
    let resume_fail_program = u.str()?;
    let resume_program = u.str()?;
    let resume_rate = u.u16()?;
    let resume_timeout = u.u16()?;
    let resv_epilog = u.str()?;
    let resv_over_run = u.limit_u16()?;
    let resv_prolog = u.str()?;
    let ret2service = u.u16()?;
    let sched_params = u.str()?;
    let sched_logfile = u.str()?;
    let sched_log_level = u.u16()?;
    let sched_time_slice = u.u16()?;
    let schedtype = u.str()?;
    let scron_params = u.str()?;
    let select_type = u.str()?;
    let select_conf_key_pairs = key_pairs(u)?;
    let select_type_param = u.u16()?;
    let slurm_conf = u.str()?;
    let slurm_user_id = u.u32()?;
    let slurm_user_name = u.str()?;
    let slurmd_user_id = u.u32()?;
    let slurmd_user_name = u.str()?;
    let slurmctld_addr = u.str()?;
    let slurmctld_debug = u.u16()?;
    let slurmctld_logfile = u.str()?;
    let slurmctld_params = u.str()?;
    let slurmctld_pidfile = u.str()?;
    let slurmctld_port = u.u32()?;
    let slurmctld_port_count = u.u16()?;
    let slurmctld_primary_off_prog = u.str()?;
    let slurmctld_primary_on_prog = u.str()?;
    let slurmctld_syslog_debug = u.u16()?;
    let slurmctld_timeout = u.u16()?;
    let slurmd_debug = u.u16()?;
    let slurmd_logfile = u.str()?;
    let slurmd_params = u.str()?;
    let slurmd_pidfile = u.str()?;
    let slurmd_port = u.u32()?;
    let slurmd_spooldir = u.str()?;
    let slurmd_syslog_debug = u.u16()?;
    let slurmd_timeout = u.u16()?;
    let srun_epilog = u.str()?;
    let srun_port_range = (u.u16()?, u.u16()?);
    let srun_prolog = u.str()?;
    let state_save_location = u.str()?;
    let suspend_exc_nodes = u.str()?;
    let suspend_exc_parts = u.str()?;
    let suspend_exc_states = u.str()?;
    let suspend_program = u.str()?;
    let suspend_rate = u.u16()?;
    let suspend_time = u.limit_u32()?;
    let suspend_timeout = u.u16()?;
    let switch_param = u.str()?;
    let switch_type = u.str()?;
    let task_epilog = u.str()?;
    let task_prolog = u.str()?;
    let task_plugin = u.str()?;
    let task_plugin_param = u.u32()?;
    let tcp_timeout = u.u16()?;
    let tls_params = added(u, protocol)?;
    let tls_type = added(u, protocol)?;
    let tmp_fs = u.str()?;
    let topology_param = u.str()?;
    let topology_plugin = u.str()?;
    let tree_width = u.u16()?;
    let unkillable_program = u.str()?;
    let unkillable_timeout = u.u16()?;
    let url_parser_type = added(u, protocol)?;
    let version = u.str()?;
    let vsize_factor = u.u16()?;
    let wait_time = u.u16()?;
    let x11_params = u.str()?;
    u.finish()?;

    Ok(Configuration {
        updated: last_update,
        accounting_storage_enforce,
        accounting_storage_backup_host,
        accounting_storage_host,
        accounting_storage_external_host: accounting_storage_ext_host,
        accounting_storage_parameters: accounting_storage_params,
        accounting_storage_port,
        accounting_storage_tres,
        accounting_storage_type,
        accounting_storage_user,
        acct_gather_conf,
        acct_gather_energy_type,
        acct_gather_filesystem_type,
        acct_gather_interconnect_type,
        acct_gather_node_frequency: seconds(acct_gather_node_freq),
        acct_gather_profile_type,
        auth_alt_types: authalttypes,
        auth_alt_parameters: authalt_params,
        auth_info: authinfo,
        auth_type: authtype,
        batch_start_timeout: seconds(batch_start_timeout),
        boot_time,
        burst_buffer_type: bb_type,
        bcast_exclude,
        bcast_parameters,
        cgroup_conf,
        cli_filter_plugins,
        cluster_name,
        communication_parameters: comm_params,
        complete_wait: seconds(complete_wait),
        flags: conf_flags,
        controller_addresses: control_addr,
        controller_hosts: control_machine,
        core_spec_plugin,
        cpu_frequency_default: cpu_freq_def,
        cpu_frequency_governors: cpu_freq_govs,
        cred_type,
        default_memory: memory(def_mem_per_cpu),
        debug_flags,
        dependency_parameters: dependency_params,
        eio_timeout: seconds(eio_timeout),
        enforce_partition_limits: enforce_part_limits,
        epilog,
        epilog_message_time: Duration::from_micros(u64::from(epilog_msg_time)),
        epilog_slurmctld,
        ext_sensors_conf,
        ext_sensors_type,
        ext_sensors_frequency: seconds(ext_sensors_freq),
        federation_parameters: fed_params,
        first_job_id,
        fair_share_dampening_factor: fs_dampening_factor,
        get_env_timeout: seconds(get_env_timeout),
        gres_types: gres_plugins,
        group_update_time: seconds(group_time),
        group_update_force: group_force != 0,
        gpu_frequency_default: gpu_freq_def,
        hash_value: hash_val,
        health_check_interval: seconds(health_check_interval),
        health_check_node_state,
        health_check_program,
        inactive_limit: seconds(inactive_limit),
        interactive_step_options: interactive_step_opts,
        job_acct_gather_frequency: job_acct_gather_freq,
        job_acct_gather_type,
        job_acct_gather_parameters: job_acct_gather_params,
        job_comp_host,
        job_comp_location: job_comp_loc,
        job_comp_parameters: job_comp_params,
        job_comp_port,
        job_comp_type,
        job_comp_user,
        job_container_type: job_container_plugin,
        job_defaults: job_defaults_list,
        job_file_append: job_file_append != 0,
        job_requeue: job_requeue != 0,
        job_submit_plugins,
        kill_on_bad_exit: kill_on_bad_exit != 0,
        kill_wait: seconds(kill_wait),
        launch_parameters: launch_params,
        licenses,
        log_time_format: log_fmt,
        max_array_size: max_array_sz,
        max_batch_requeue,
        max_dbd_messages: max_dbd_msgs,
        mail_domain,
        mail_program: mail_prog,
        max_job_count: max_job_cnt,
        max_job_id,
        max_memory: memory(max_mem_per_cpu),
        max_node_count: max_node_cnt,
        max_step_count: max_step_cnt,
        max_tasks_per_node,
        mcs_plugin,
        mcs_parameters: mcs_plugin_params,
        min_job_age: seconds(min_job_age),
        mpi_conf,
        mpi_default,
        mpi_parameters: mpi_params,
        message_timeout: seconds(msg_timeout),
        next_job_id,
        node_features_conf,
        node_features_plugins,
        node_prefix,
        over_time_limit: over_time_limit.map(|limit| limit.map(minutes)),
        plugin_dir: plugindir,
        plug_stack_config: plugstack,
        power_parameters,
        power_plugin,
        preempt_mode: PreemptMode::from_bits_retain(preempt_mode),
        preempt_parameters: preempt_params,
        preempt_type,
        preempt_exempt_time: preempt_exempt_time.map(|limit| limit.map(seconds)),
        prep_parameters: prep_params,
        prep_plugins,
        priority_decay_half_life: seconds(priority_decay_hl),
        priority_calc_period: seconds(priority_calc_period),
        priority_favor_small: priority_favor_small != 0,
        priority_flags,
        priority_max_age: seconds(priority_max_age),
        priority_parameters: priority_params,
        priority_usage_reset_period: priority_reset_period,
        priority_type,
        priority_weight_age,
        priority_weight_association: priority_weight_assoc,
        priority_weight_fair_share: priority_weight_fs,
        priority_weight_job_size: priority_weight_js,
        priority_weight_partition: priority_weight_part,
        priority_weight_qos,
        priority_weight_tres,
        private_data,
        proctrack_type,
        prolog,
        prolog_timeout: prolog_timeout.map(seconds),
        epilog_timeout: prolog_epilog_timeout.map(seconds),
        certmgr_parameters: certmgr_params,
        certmgr_type,
        cli_filter_parameters: cli_filter_params,
        data_parser_parameters,
        hash_plugin,
        http_parser_type,
        metrics_type,
        tls_parameters: tls_params,
        tls_type,
        url_parser_type,
        prolog_slurmctld,
        prolog_flags,
        propagate_prio_process,
        propagate_resource_limits: propagate_rlimits,
        propagate_resource_limits_except: propagate_rlimits_except,
        reboot_program,
        reconfig_flags,
        requeue_exit,
        requeue_exit_hold,
        resume_fail_program,
        resume_program,
        resume_rate,
        resume_timeout: seconds(resume_timeout),
        reservation_epilog: resv_epilog,
        reservation_over_run: resv_over_run.map(|limit| limit.map(minutes)),
        reservation_prolog: resv_prolog,
        return_to_service: ret2service,
        scheduler_parameters: sched_params,
        scheduler_log_file: sched_logfile,
        scheduler_log_level: sched_log_level,
        scheduler_time_slice: seconds(sched_time_slice),
        scheduler_type: schedtype,
        scron_parameters: scron_params,
        select_type,
        select_conf: select_conf_key_pairs,
        select_type_parameters: select_type_param,
        slurm_conf,
        slurm_user_id: Uid(slurm_user_id),
        slurm_user_name,
        slurmd_user_id: Uid(slurmd_user_id),
        slurmd_user_name,
        slurmctld_address: slurmctld_addr,
        slurmctld_debug,
        slurmctld_log_file: slurmctld_logfile,
        slurmctld_parameters: slurmctld_params,
        slurmctld_pid_file: slurmctld_pidfile,
        slurmctld_port,
        slurmctld_port_count,
        slurmctld_primary_off_program: slurmctld_primary_off_prog,
        slurmctld_primary_on_program: slurmctld_primary_on_prog,
        slurmctld_syslog_debug,
        slurmctld_timeout: seconds(slurmctld_timeout),
        slurmd_debug,
        slurmd_log_file: slurmd_logfile,
        slurmd_parameters: slurmd_params,
        slurmd_pid_file: slurmd_pidfile,
        slurmd_port,
        slurmd_spool_dir: slurmd_spooldir,
        slurmd_syslog_debug,
        slurmd_timeout: seconds(slurmd_timeout),
        srun_epilog,
        srun_port_range: (srun_port_range != (0, 0))
            .then_some(srun_port_range.0..=srun_port_range.1),
        srun_prolog,
        state_save_location,
        suspend_exclude_nodes: suspend_exc_nodes,
        suspend_exclude_partitions: suspend_exc_parts,
        suspend_exclude_states: suspend_exc_states,
        suspend_program,
        suspend_rate,
        suspend_time: suspend_time.map(|limit| limit.map(seconds)),
        suspend_timeout: seconds(suspend_timeout),
        switch_parameters: switch_param,
        switch_type,
        task_epilog,
        task_prolog,
        task_plugin,
        task_plugin_parameters: task_plugin_param,
        tcp_timeout: seconds(tcp_timeout),
        tmp_fs,
        topology_parameters: topology_param,
        topology_plugin,
        tree_width,
        unkillable_step_program: unkillable_program,
        unkillable_step_timeout: seconds(unkillable_timeout),
        version,
        vsize_factor,
        wait_time: seconds(wait_time),
        x11_parameters: x11_params,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const FIXTURE: &[u8] = include_bytes!("../../tests/fixtures/23.11/configuration.bin");
    const FIXTURE_25_11: &[u8] = include_bytes!("../../tests/fixtures/25.11/configuration.bin");

    #[test]
    fn decodes_the_private_clusters_configuration() {
        insta::assert_debug_snapshot!(decode(FIXTURE, Protocol::V23_11).unwrap());
        insta::assert_debug_snapshot!(
            "configuration_25_11",
            decode(FIXTURE_25_11, Protocol::V25_11).unwrap()
        );
    }

    #[test]
    fn a_cut_reply_fails_without_panicking() {
        for (fixture, protocol) in [
            (FIXTURE, Protocol::V23_11),
            (FIXTURE_25_11, Protocol::V25_11),
        ] {
            for len in 0..fixture.len() {
                assert!(decode(&fixture[..len], protocol).is_err(), "{len}");
            }
        }
    }
}
