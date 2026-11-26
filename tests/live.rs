//! Checks against the cluster this host belongs to. Each test but one decodes a live reply and
//! compares it, field by field, with what Slurm's own command prints as JSON. The other submits a
//! held job, changes it and cancels it.
//!
//! Run with `cargo test --test live -- --ignored`.

use std::process::Command;
use std::time::Duration;

use serde_json::Value;
use slurm_client::{
    Association, AssociationFlags, BatchJob, Client, Config, ExitCode, Hostlist, Job, JobBaseState,
    JobId, JobQuery, JobRecord, JobRecordFlags, JobUpdate, Limit, Memory, NodeBaseState, NodeState,
    Oversubscribe, Partition, PartitionFlags, PartitionState, Priority, Protocol, RawShares,
    StateReason, Step, StepRecord, Tres, Uid,
};

/// A client that speaks the version of the cluster's own commands. Asking the controller which
/// version it accepts would log an error on a production cluster for each one it rejects.
async fn slurm() -> Client {
    let output = Command::new("scontrol").arg("--version").output().unwrap();
    let version = String::from_utf8(output.stdout).unwrap();
    // The name before the release differs between builds, as in `slurm-wlm 23.11.4`.
    let release = version.split_whitespace().last().unwrap();
    let mut numbers = release.split('.').map(|part| part.parse::<u32>().unwrap());
    let release = (numbers.next().unwrap(), numbers.next().unwrap());
    let mut config = Config::discover().unwrap();
    config.protocol = Some(if release >= (25, 11) {
        Protocol::V25_11
    } else {
        Protocol::V23_11
    });
    Client::connect(config).await.unwrap()
}

/// The JSON a Slurm command prints.
fn json(command: &str, args: &[&str]) -> Value {
    let output = Command::new(command).args(args).output().unwrap();
    assert!(output.status.success(), "{command} failed");
    serde_json::from_slice(&output.stdout).unwrap()
}

/// Slurm's `{set, infinite, number}` triple as a limit.
fn limit(value: &Value) -> Option<Limit<u64>> {
    if value["infinite"] == true {
        Some(Limit::Unlimited)
    } else if value["set"] == true {
        Some(Limit::Finite(value["number"].as_u64().unwrap()))
    } else {
        None
    }
}

fn minutes(limit: Option<Limit<Duration>>) -> Option<Limit<u64>> {
    limit.map(|limit| limit.map(|time| time.as_secs() / 60))
}

fn csv(list: &[String]) -> String {
    list.join(",")
}

fn text<T: ToString>(value: Option<&T>) -> String {
    value.map_or_else(String::new, T::to_string)
}

fn assert_matches_scontrol(partition: &Partition, shown: &Value) {
    let name = &partition.name;
    assert_eq!(
        partition.nodes.as_str(),
        shown["nodes"]["configured"],
        "{name}"
    );
    assert_eq!(partition.total_nodes, shown["nodes"]["total"], "{name}");
    assert_eq!(partition.total_cpus, shown["cpus"]["total"], "{name}");
    assert_eq!(partition.cpu_bind, shown["cpus"]["task_binding"], "{name}");
    assert_eq!(
        partition.grace_time.as_secs(),
        shown["grace_time"],
        "{name}"
    );
    assert_eq!(partition.min_nodes, shown["minimums"]["nodes"], "{name}");
    assert_eq!(
        partition.priority_job_factor, shown["priority"]["job_factor"],
        "{name}"
    );
    assert_eq!(partition.priority_tier, shown["priority"]["tier"], "{name}");
    assert_eq!(
        csv(&partition.allow_accounts),
        shown["accounts"]["allowed"],
        "{name}"
    );
    assert_eq!(
        csv(&partition.deny_accounts),
        shown["accounts"]["deny"],
        "{name}"
    );
    assert_eq!(
        csv(&partition.allow_groups),
        shown["groups"]["allowed"],
        "{name}"
    );
    assert_eq!(csv(&partition.allow_qos), shown["qos"]["allowed"], "{name}");
    assert_eq!(csv(&partition.deny_qos), shown["qos"]["deny"], "{name}");
    assert_eq!(
        text(partition.qos.as_ref()),
        shown["qos"]["assigned"],
        "{name}"
    );
    assert_eq!(
        text(partition.alternate.as_ref()),
        shown["alternate"],
        "{name}"
    );
    assert_eq!(csv(&partition.nodesets), shown["node_sets"], "{name}");
    assert_eq!(
        csv(&partition.allow_alloc_nodes),
        shown["nodes"]["allowed_allocation"],
        "{name}"
    );
    assert_eq!(
        text(partition.tres.as_ref()),
        shown["tres"]["configured"],
        "{name}"
    );
    assert_eq!(
        text(partition.billing_weights.as_ref()),
        shown["tres"]["billing_weights"],
        "{name}"
    );
    assert_limits_match_scontrol(partition, shown);
}

fn assert_limits_match_scontrol(partition: &Partition, shown: &Value) {
    let name = &partition.name;
    let maximums = &shown["maximums"];
    assert_eq!(
        minutes(partition.max_time),
        limit(&maximums["time"]),
        "{name}"
    );
    assert_eq!(
        minutes(partition.default_time),
        limit(&shown["defaults"]["time"]),
        "{name}"
    );
    assert_eq!(
        partition.max_nodes.map(|max| max.map(u64::from)),
        limit(&maximums["nodes"]),
        "{name}"
    );
    assert_eq!(
        partition.max_cpus_per_node.map(|max| max.map(u64::from)),
        limit(&maximums["cpus_per_node"]),
        "{name}"
    );
    assert_eq!(
        partition.max_cpus_per_socket.map(|max| max.map(u64::from)),
        limit(&maximums["cpus_per_socket"]),
        "{name}"
    );
    // scontrol prints the wire value, where the top bit marks a per-CPU amount.
    let wire = |memory: Option<Memory>| match memory {
        None => 0,
        Some(Memory::PerNode(megabytes)) => megabytes.cast_signed(),
        Some(Memory::PerCpu(megabytes)) => megabytes.cast_signed() | i64::MIN,
    };
    assert_eq!(
        wire(partition.default_memory),
        shown["defaults"]["memory_per_cpu"],
        "{name}"
    );
    assert_eq!(
        wire(partition.max_memory),
        maximums["memory_per_cpu"],
        "{name}"
    );
    let jobs = match partition.oversubscribe {
        Oversubscribe::Exclusive => 0,
        Oversubscribe::No => 1,
        Oversubscribe::Yes(jobs) | Oversubscribe::Force(jobs) => jobs,
    };
    assert_eq!(jobs, maximums["oversubscribe"]["jobs"], "{name}");

    let state = match partition.state {
        PartitionState::Up => "UP",
        PartitionState::Down => "DOWN",
        PartitionState::Drain => "DRAIN",
        PartitionState::Inactive => "INACTIVE",
        other => panic!("{name} is in state {other:?}"),
    };
    assert_eq!(shown["partition"]["state"][0], state, "{name}");
    assert_eq!(
        partition.flags & !PartitionFlags::all(),
        PartitionFlags::empty(),
        "{name} has flags this crate does not name"
    );
}

#[tokio::test]
#[ignore = "needs a live slurmctld"]
async fn partitions_match_scontrol() {
    let slurm = slurm().await;
    let partitions = slurm.partitions().await.unwrap().records;
    let shown = json("scontrol", &["show", "partition", "--all", "--json"]);
    let shown = shown["partitions"].as_array().unwrap();
    assert_eq!(partitions.len(), shown.len());
    for partition in &partitions {
        let shown = shown
            .iter()
            .find(|shown| shown["name"] == partition.name.as_str())
            .unwrap_or_else(|| panic!("scontrol shows no partition {}", partition.name));
        assert_matches_scontrol(partition, shown);
        let nodes = partition.nodes.expand().unwrap();
        assert_eq!(
            nodes.len(),
            partition.total_nodes as usize,
            "{}",
            partition.name
        );
        assert_eq!(
            nodes.len(),
            partition.node_indices.len(),
            "{}",
            partition.name
        );
    }
}

fn seconds(time: Option<std::time::SystemTime>) -> u64 {
    time.map_or(0, |time| {
        time.duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
    })
}

fn node_state_names(state: NodeState) -> Vec<String> {
    let base = match state.base {
        NodeBaseState::Unknown => "UNKNOWN",
        NodeBaseState::Down => "DOWN",
        NodeBaseState::Idle => "IDLE",
        NodeBaseState::Allocated => "ALLOCATED",
        NodeBaseState::Error => "ERROR",
        NodeBaseState::Mixed => "MIXED",
        NodeBaseState::Future => "FUTURE",
        other => panic!("unknown base state {other:?}"),
    };
    let mut names = vec![base.to_owned()];
    names.extend(state.flags.iter_names().map(|(name, _)| match name {
        "INVALID_REGISTRATION" => "INVALID_REG".to_owned(),
        "DYNAMIC_NORMAL" => "DYNAMIC_NORM".to_owned(),
        name => name.to_owned(),
    }));
    names.sort();
    names
}

#[tokio::test]
#[ignore = "needs a live slurmctld"]
async fn nodes_match_scontrol() {
    let slurm = slurm().await;
    let nodes = slurm.nodes().await.unwrap().records;
    let shown = json("scontrol", &["show", "node", "--all", "--json"]);
    let shown = shown["nodes"].as_array().unwrap();
    assert_eq!(nodes.len(), shown.len());
    for node in &nodes {
        let name = &node.name;
        let shown = shown
            .iter()
            .find(|shown| shown["name"] == name.as_str())
            .unwrap_or_else(|| panic!("scontrol shows no node {name}"));
        assert_eq!(text(node.hostname.as_ref()), shown["hostname"], "{name}");
        assert_eq!(text(node.address.as_ref()), shown["address"], "{name}");
        assert_eq!(text(node.version.as_ref()), shown["version"], "{name}");
        assert_eq!(
            text(node.architecture.as_ref()),
            shown["architecture"],
            "{name}"
        );
        assert_eq!(
            text(node.operating_system.as_ref()),
            shown["operating_system"],
            "{name}"
        );
        assert_eq!(text(node.gres.as_ref()), shown["gres"], "{name}");
        assert_eq!(text(node.gres_used.as_ref()), shown["gres_used"], "{name}");
        assert_eq!(text(node.tres.as_ref()), shown["tres"], "{name}");
        for gres in [&node.gres, &node.gres_drain, &node.gres_used]
            .into_iter()
            .flatten()
        {
            gres.entries()
                .unwrap_or_else(|error| panic!("{name}: {error}"));
        }
        if let Some(tres) = &node.tres {
            assert_eq!(
                tres.count_of("cpu").unwrap(),
                Some(u64::from(node.cpus)),
                "{name}"
            );
            assert_eq!(
                tres.count_of("mem").unwrap(),
                Some(node.real_memory),
                "{name}"
            );
        }
        if let Some(tres) = &node.alloc_tres {
            tres.counts()
                .unwrap_or_else(|error| panic!("{name}: {error}"));
        }
        assert_eq!(text(node.reason.as_ref()), shown["reason"], "{name}");
        assert_eq!(text(node.comment.as_ref()), shown["comment"], "{name}");
        assert_eq!(
            text(node.reservation.as_ref()),
            shown["reservation"],
            "{name}"
        );
        assert_eq!(text(node.mcs_label.as_ref()), shown["mcs_label"], "{name}");
        assert_eq!(
            text(node.specialized_cpus.as_ref()),
            shown["specialized_cpus"],
            "{name}"
        );
        assert_eq!(node.port, shown["port"], "{name}");
        assert_eq!(node.cpus, shown["cpus"], "{name}");
        assert_eq!(node.boards, shown["boards"], "{name}");
        assert_eq!(node.sockets, shown["sockets"], "{name}");
        assert_eq!(node.cores_per_socket, shown["cores"], "{name}");
        assert_eq!(node.threads_per_core, shown["threads"], "{name}");
        assert_eq!(node.effective_cpus, shown["effective_cpus"], "{name}");
        assert_eq!(node.specialized_cores, shown["specialized_cores"], "{name}");
        assert_eq!(
            node.specialized_memory, shown["specialized_memory"],
            "{name}"
        );
        assert_eq!(node.real_memory, shown["real_memory"], "{name}");
        assert_eq!(node.tmp_disk, shown["temporary_disk"], "{name}");
        assert_eq!(node.weight, shown["weight"], "{name}");
        assert_eq!(node.cpu_bind, shown["cpu_binding"], "{name}");
        assert_eq!(csv(&node.features), csv_of(&shown["features"]), "{name}");
        assert_eq!(
            csv(&node.active_features),
            csv_of(&shown["active_features"]),
            "{name}"
        );
        assert_eq!(
            seconds(node.boot_time),
            shown["boot_time"]["number"],
            "{name}"
        );
        assert_eq!(
            seconds(node.slurmd_start_time),
            shown["slurmd_start_time"]["number"],
            "{name}"
        );
        assert_eq!(
            seconds(node.reason_time),
            shown["reason_changed_at"]["number"],
            "{name}"
        );
        assert_eq!(
            seconds(node.resume_after),
            shown["resume_after"]["number"],
            "{name}"
        );
        assert_eq!(
            node.energy.average_watts, shown["energy"]["average_watts"],
            "{name}"
        );

        let mut states: Vec<String> = shown["state"]
            .as_array()
            .unwrap()
            .iter()
            .map(|state| state.as_str().unwrap().to_owned())
            .collect();
        states.sort();
        assert_eq!(node_state_names(node.state), states, "{name}");
    }
}

fn csv_of(list: &Value) -> String {
    let items: Vec<&str> = list
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item.as_str().unwrap())
        .collect();
    items.join(",")
}

fn job_state_name(state: JobBaseState) -> &'static str {
    match state {
        JobBaseState::Pending => "PENDING",
        JobBaseState::Running => "RUNNING",
        JobBaseState::Suspended => "SUSPENDED",
        JobBaseState::Completed => "COMPLETED",
        JobBaseState::Cancelled => "CANCELLED",
        JobBaseState::Failed => "FAILED",
        JobBaseState::Timeout => "TIMEOUT",
        JobBaseState::NodeFail => "NODE_FAIL",
        JobBaseState::Preempted => "PREEMPTED",
        JobBaseState::BootFail => "BOOT_FAIL",
        JobBaseState::Deadline => "DEADLINE",
        JobBaseState::OutOfMemory => "OUT_OF_MEMORY",
        other => panic!("unknown job state {other:?}"),
    }
}

/// A value Slurm prints as a `{set, infinite, number}` triple, where unset reads as zero.
fn number(value: &Value) -> u64 {
    value["number"].as_u64().unwrap()
}

fn assert_job_matches_squeue(job: &Job, shown: &Value) {
    let id = job.id;
    assert_eq!(text(job.name.as_ref()), shown["name"], "{id}");
    assert_eq!(job.user_id.0, shown["user_id"], "{id}");
    assert_eq!(job.group_id.0, shown["group_id"], "{id}");
    assert_eq!(text(job.account.as_ref()), shown["account"], "{id}");
    assert_eq!(text(job.partition.as_ref()), shown["partition"], "{id}");
    assert_eq!(text(job.qos.as_ref()), shown["qos"], "{id}");
    assert_eq!(text(job.cluster.as_ref()), shown["cluster"], "{id}");
    assert_eq!(job.nodes.as_str(), shown["nodes"], "{id}");
    assert_eq!(text(job.batch_host.as_ref()), shown["batch_host"], "{id}");
    assert_eq!(
        text(job.alloc_node.as_ref()),
        shown["allocating_node"],
        "{id}"
    );
    assert_eq!(text(job.command.as_ref()), shown["command"], "{id}");
    assert_eq!(
        text(job.work_dir.as_ref()),
        shown["current_working_directory"],
        "{id}"
    );
    // Slurm's commands fill in the default paths and expand patterns such as `%j` themselves.
    for (path, shown) in [
        (&job.std_out, &shown["standard_output"]),
        (&job.std_err, &shown["standard_error"]),
        (&job.std_in, &shown["standard_input"]),
    ] {
        if let Some(path) = path.as_ref().filter(|path| !path.contains('%')) {
            assert_eq!(path, shown, "{id}");
        }
    }
    assert_eq!(text(job.tres_req.as_ref()), shown["tres_req_str"], "{id}");
    assert_eq!(
        text(job.tres_alloc.as_ref()),
        shown["tres_alloc_str"],
        "{id}"
    );
    assert_eq!(
        text(job.tres_per_task.as_ref()),
        shown["tres_per_task"],
        "{id}"
    );
    assert_eq!(
        text(job.tres_per_node.as_ref()),
        shown["tres_per_node"],
        "{id}"
    );
    assert_eq!(
        text(job.tres_per_job.as_ref()),
        shown["tres_per_job"],
        "{id}"
    );
    assert_eq!(
        text(job.cpus_per_tres.as_ref()),
        shown["cpus_per_tres"],
        "{id}"
    );
    assert_eq!(
        text(job.mem_per_tres.as_ref()),
        shown["memory_per_tres"],
        "{id}"
    );
    assert_eq!(text(job.features.as_ref()), shown["features"], "{id}");
    assert_eq!(text(job.dependency.as_ref()), shown["dependency"], "{id}");
    assert_eq!(text(job.licenses.as_ref()), shown["licenses"], "{id}");
    assert_eq!(text(job.comment.as_ref()), shown["comment"], "{id}");
    assert_eq!(text(job.mail_user.as_ref()), shown["mail_user"], "{id}");
    assert_eq!(text(job.reservation.as_ref()), shown["resv_name"], "{id}");
    assert_eq!(
        text(job.required_nodes.as_ref()),
        shown["required_nodes"],
        "{id}"
    );
    assert_eq!(
        text(job.excluded_nodes.as_ref()),
        shown["excluded_nodes"],
        "{id}"
    );
    assert_eq!(
        text(job.state_description.as_ref()),
        shown["state_description"],
        "{id}"
    );
    assert_eq!(job.state_reason.to_string(), shown["state_reason"], "{id}");
    assert_eq!(job.batch, shown["batch_flag"], "{id}");
    assert_eq!(job.requeue, shown["requeue"], "{id}");
    assert_eq!(job.reboot, shown["reboot"], "{id}");
    assert_eq!(job.contiguous, shown["contiguous"], "{id}");
    assert_eq!(job.restart_count, shown["restart_cnt"], "{id}");
    assert_eq!(job.nice, shown["nice"], "{id}");
    assert_eq!(job.association_id, shown["association_id"], "{id}");
    assert_eq!(u64::from(job.cpus), number(&shown["cpus"]), "{id}");
    assert_eq!(
        u64::from(job.node_count),
        number(&shown["node_count"]),
        "{id}"
    );
    assert_eq!(
        u64::from(job.min_cpus_per_node),
        number(&shown["minimum_cpus_per_node"]),
        "{id}"
    );
    assert_eq!(
        u64::from(job.array_job_id.map_or(0, |array| array.0)),
        number(&shown["array_job_id"]),
        "{id}"
    );
    assert_eq!(
        job.array_task_id.map(u64::from),
        limit(&shown["array_task_id"]).and_then(Limit::finite),
        "{id}"
    );
    assert_eq!(minutes(job.time_limit), limit(&shown["time_limit"]), "{id}");
    assert_eq!(
        seconds(job.submit_time),
        number(&shown["submit_time"]),
        "{id}"
    );
    assert_eq!(
        seconds(job.eligible_time),
        number(&shown["eligible_time"]),
        "{id}"
    );
    assert_eq!(
        seconds(job.accrue_time),
        number(&shown["accrue_time"]),
        "{id}"
    );
    assert_eq!(seconds(job.deadline), number(&shown["deadline"]), "{id}");
    assert_eq!(
        job.billable_tres,
        shown["billable_tres"]["number"]
            .as_f64()
            .filter(|_| shown["billable_tres"]["set"] == true),
        "{id}"
    );
    let memory = match job.min_memory {
        Some(Memory::PerCpu(megabytes)) => (megabytes, 0),
        Some(Memory::PerNode(megabytes)) => (0, megabytes),
        None => (0, 0),
    };
    assert_eq!(
        memory,
        (
            number(&shown["memory_per_cpu"]),
            number(&shown["memory_per_node"])
        ),
        "{id}"
    );
    assert_eq!(
        job.cpus_per_task.map(u64::from),
        limit(&shown["cpus_per_task"]).and_then(Limit::finite),
        "{id}"
    );
    let exit = match job.exit_code {
        ExitCode::Exited(status) => (u64::from(status), 0),
        ExitCode::Signaled(signal) => (0, u64::from(signal)),
    };
    let shown_exit = &shown["exit_code"];
    assert_eq!(
        exit,
        (
            number(&shown_exit["return_code"]),
            number(&shown_exit["signal"]["id"])
        ),
        "{id}"
    );
    assert_eq!(
        job.gres_detail.len(),
        shown["gres_detail"].as_array().unwrap().len(),
        "{id}"
    );
    for gres in job.gres_total.iter().chain(&job.gres_detail) {
        gres.entries()
            .unwrap_or_else(|error| panic!("{id}: {error}"));
    }
    for tres in [
        &job.tres_req,
        &job.tres_alloc,
        &job.cpus_per_tres,
        &job.mem_per_tres,
        &job.tres_per_job,
        &job.tres_per_node,
        &job.tres_per_socket,
        &job.tres_per_task,
    ]
    .into_iter()
    .flatten()
    {
        tres.counts()
            .unwrap_or_else(|error| panic!("{id}: {error}"));
    }
}

#[tokio::test]
#[ignore = "needs a live slurmctld"]
async fn jobs_match_squeue() {
    let slurm = slurm().await;
    // The test of a held job renames its job while this one runs.
    let renamed = |name: &String| name.starts_with("slurm-client-");
    let mut jobs = slurm.jobs().await.unwrap().records;
    jobs.retain(|job| !job.name.as_ref().is_some_and(renamed));
    let shown = json("squeue", &["--all", "--states=all", "--json"]);
    let shown = shown["jobs"].as_array().unwrap();
    let mut compared = 0;
    for job in &jobs {
        // The two snapshots are moments apart, so a job may be in one only or have moved on.
        let Some(shown) = shown.iter().find(|shown| shown["job_id"] == job.id.0) else {
            continue;
        };
        if shown["job_state"][0] != job_state_name(job.state.base)
            || number(&shown["start_time"]) != seconds(job.start_time)
        {
            continue;
        }
        assert_job_matches_squeue(job, shown);
        compared += 1;
    }
    assert!(
        compared * 10 >= jobs.len() * 9,
        "compared {compared} of {}",
        jobs.len()
    );

    let mine = slurm.jobs_of(Uid(u32::MAX - 7)).await.unwrap();
    assert!(mine.records.is_empty(), "no such user");
    if let Some(job) = jobs.first() {
        let records = slurm.job(job.id).await.unwrap();
        assert!(records.iter().any(|record| record.id == job.id));
        let owned = slurm.jobs_of(job.user_id).await.unwrap().records;
        assert!(owned.iter().all(|owned| owned.user_id == job.user_id));
        assert!(owned.iter().any(|owned| owned.id == job.id));
    }
    assert_eq!(slurm.job(JobId(u32::MAX - 7)).await.unwrap(), []);
}

#[tokio::test]
#[ignore = "needs a live slurmctld"]
async fn licenses_match_scontrol() {
    let slurm = slurm().await;
    let licenses = slurm.licenses().await.unwrap().records;
    let shown = json("scontrol", &["show", "licenses", "--json"]);
    let shown = shown["licenses"].as_array().unwrap();
    assert_eq!(licenses.len(), shown.len());
    for (license, shown) in licenses.iter().zip(shown) {
        let name = &license.name;
        assert_eq!(name.as_str(), shown["LicenseName"]);
        assert_eq!(license.total, shown["Total"], "{name}");
        assert_eq!(license.in_use, shown["Used"], "{name}");
        assert_eq!(license.available, shown["Free"], "{name}");
        assert_eq!(license.reserved, shown["Reserved"], "{name}");
        assert_eq!(license.remote, shown["Remote"], "{name}");
        assert_eq!(license.last_consumed, shown["LastConsumed"], "{name}");
        assert_eq!(license.last_deficit, shown["LastDeficit"], "{name}");
        assert_eq!(seconds(license.last_update), shown["LastUpdate"], "{name}");
    }
}

#[tokio::test]
#[ignore = "needs a live slurmctld"]
async fn reservations_match_scontrol() {
    let slurm = slurm().await;
    let reservations = slurm.reservations().await.unwrap().records;
    let shown = json("scontrol", &["show", "reservation", "--json"]);
    let shown = shown["reservations"].as_array().unwrap();
    assert_eq!(reservations.len(), shown.len());
    for (reservation, shown) in reservations.iter().zip(shown) {
        let name = &reservation.name;
        assert_eq!(name.as_str(), shown["name"]);
        assert_eq!(csv(&reservation.accounts), shown["accounts"], "{name}");
        assert_eq!(csv(&reservation.users), shown["users"], "{name}");
        assert_eq!(csv(&reservation.groups), shown["groups"], "{name}");
        assert_eq!(
            text(reservation.burst_buffer.as_ref()),
            shown["burst_buffer"],
            "{name}"
        );
        assert_eq!(reservation.core_count, shown["core_count"], "{name}");
        assert_eq!(
            reservation.cores.len(),
            shown["core_specializations"].as_array().unwrap().len(),
            "{name}"
        );
        assert_eq!(
            seconds(reservation.start_time),
            shown["start_time"]["number"],
            "{name}"
        );
        assert_eq!(
            seconds(reservation.end_time),
            shown["end_time"]["number"],
            "{name}"
        );
        assert_eq!(
            text(reservation.features.as_ref()),
            shown["features"],
            "{name}"
        );
        assert_eq!(
            reservation.flags.iter().count(),
            shown["flags"].as_array().unwrap().len(),
            "{name}"
        );
        assert_eq!(
            text(reservation.licenses.as_ref()),
            shown["licenses"],
            "{name}"
        );
        assert_eq!(
            reservation
                .max_start_delay
                .map_or(0, |delay| delay.as_secs()),
            shown["max_start_delay"],
            "{name}"
        );
        assert_eq!(reservation.node_count, shown["node_count"], "{name}");
        assert_eq!(reservation.nodes.as_str(), shown["node_list"], "{name}");
        assert_eq!(
            reservation.nodes.expand().unwrap().len(),
            reservation.node_indices.len(),
            "{name}"
        );
        assert_eq!(
            text(reservation.partition.as_ref()),
            shown["partition"],
            "{name}"
        );
        assert_eq!(
            reservation.purge_after.map_or(0, |idle| idle.as_secs()),
            shown["purge_completed"]["time"]["number"],
            "{name}"
        );
        assert_eq!(
            reservation.watts.map(|watts| watts.map(u64::from)),
            limit(&shown["watts"]).filter(|&watts| watts != Limit::Finite(0)),
            "{name}"
        );
        assert_eq!(text(reservation.tres.as_ref()), shown["tres"], "{name}");
        if let Some(tres) = &reservation.tres {
            tres.counts()
                .unwrap_or_else(|error| panic!("{name}: {error}"));
        }
    }
}

#[tokio::test]
#[ignore = "needs a live slurmctld"]
async fn steps_match_scontrol() {
    let slurm = slurm().await;
    let steps = slurm.steps().await.unwrap().records;
    let shown = json("scontrol", &["show", "steps", "--json"]);
    let shown = shown["steps"].as_array().unwrap();
    let mut compared = 0;
    for step in &steps {
        let id = match step.het_component {
            Some(component) => format!("{}.{}+{component}", step.job_id, step.id),
            None => format!("{}.{}", step.job_id, step.id),
        };
        // The two snapshots are moments apart, so a step may be in one only.
        let Some(shown) = shown.iter().find(|shown| shown["id"] == id.as_str()) else {
            continue;
        };
        assert_step_matches_scontrol(step, shown, &id);
        compared += 1;
    }
    assert!(
        compared * 10 >= steps.len() * 9,
        "compared {compared} of {}",
        steps.len()
    );
}

fn assert_step_matches_scontrol(step: &Step, shown: &Value, id: &str) {
    assert_eq!(
        step.array_job_id.map_or(0, |job| job.0),
        shown["array"]["job_id"],
        "{id}"
    );
    assert_eq!(
        step.array_task_id.unwrap_or(u32::MAX - 1),
        shown["array"]["task_id"],
        "{id}"
    );
    assert_eq!(text(step.cluster.as_ref()), shown["cluster"], "{id}");
    assert_eq!(text(step.container.as_ref()), shown["container"], "{id}");
    assert_eq!(
        text(step.container_id.as_ref()),
        shown["container_id"],
        "{id}"
    );
    for (frequency, name) in [
        (step.cpu_frequency_min, "min"),
        (step.cpu_frequency_max, "max"),
        (step.cpu_frequency_governor, "governor"),
    ] {
        assert_eq!(
            frequency.unwrap_or(0),
            shown["cpu"]["frequency"][name]["number"],
            "{id} {name}"
        );
    }
    let per = &shown["tres"]["per"];
    assert_eq!(text(step.cpus_per_tres.as_ref()), per["cpu"], "{id}");
    assert_eq!(text(step.mem_per_tres.as_ref()), per["memory"], "{id}");
    assert_eq!(text(step.tres_per_step.as_ref()), per["step"], "{id}");
    assert_eq!(text(step.tres_per_node.as_ref()), per["node"], "{id}");
    assert_eq!(text(step.tres_per_socket.as_ref()), per["socket"], "{id}");
    assert_eq!(text(step.tres_per_task.as_ref()), per["task"], "{id}");
    assert_eq!(
        text(step.tres_alloc.as_ref()),
        shown["tres"]["allocation"],
        "{id}"
    );
    assert_eq!(
        text(step.tres_bind.as_ref()),
        shown["tres"]["binding"],
        "{id}"
    );
    assert_eq!(
        text(step.tres_freq.as_ref()),
        shown["tres"]["frequency"],
        "{id}"
    );
    for tres in [
        &step.tres_alloc,
        &step.cpus_per_tres,
        &step.mem_per_tres,
        &step.tres_per_step,
        &step.tres_per_node,
        &step.tres_per_socket,
        &step.tres_per_task,
    ]
    .into_iter()
    .flatten()
    {
        tres.counts()
            .unwrap_or_else(|error| panic!("{id}: {error}"));
    }
    assert_eq!(text(step.name.as_ref()), shown["name"], "{id}");
    assert_eq!(text(step.network.as_ref()), shown["network"], "{id}");
    assert_eq!(step.nodes.as_str(), shown["nodes"], "{id}");
    assert_eq!(
        step.nodes.expand().unwrap().len(),
        step.node_indices.len(),
        "{id}"
    );
    assert_eq!(step.cpus, shown["number_cpus"], "{id}");
    assert_eq!(step.tasks, shown["number_tasks"], "{id}");
    assert_eq!(text(step.partition.as_ref()), shown["partition"], "{id}");
    assert_eq!(
        text(step.reserved_ports.as_ref()),
        shown["reserved_ports"],
        "{id}"
    );
    assert_eq!(
        seconds(step.start_time),
        shown["time"]["start"]["number"],
        "{id}"
    );
    assert_eq!(
        minutes(step.time_limit),
        limit(&shown["time"]["limit"]),
        "{id}"
    );
    assert_eq!(text(step.srun_host.as_ref()), shown["srun"]["host"], "{id}");
    assert_eq!(step.srun_pid, shown["srun"]["pid"], "{id}");
    assert_eq!(job_state_name(step.state.base), shown["state"][0], "{id}");
    assert_eq!(
        text(step.submit_line.as_ref()),
        shown["submit_line"],
        "{id}"
    );
}

#[tokio::test]
#[ignore = "needs a live slurmctld"]
async fn priorities_match_sprio() {
    let slurm = slurm().await;
    let priorities = slurm.priorities().await.unwrap();
    let format = "%i|%r|%A|%B|%F|%J|%P|%Q|%N|%S";
    let output = Command::new("sprio")
        .args(["--noheader", "--format", format])
        .output()
        .unwrap();
    assert!(output.status.success(), "sprio failed");
    let shown = String::from_utf8(output.stdout).unwrap();
    let shown: Vec<Vec<&str>> = shown
        .lines()
        .map(|line| line.split('|').map(str::trim).collect())
        .collect();
    let mut compared = 0;
    for job in &priorities {
        let id = job.job_id.to_string();
        let partition = text(job.partition.as_ref());
        // The two snapshots are moments apart, so a job may be in one only.
        let Some(shown) = shown
            .iter()
            .find(|shown| shown[0] == id && shown[1] == partition)
        else {
            continue;
        };
        compared += 1;
        let Priority::Weighed(factors) = &job.priority else {
            continue;
        };
        // The age factor grows between the two snapshots, so it is not compared.
        for (factor, column) in [
            (factors.association, 3),
            (factors.fair_share, 4),
            (factors.job_size, 5),
            (factors.partition, 6),
            (factors.qos, 7),
        ] {
            assert_eq!(
                format!("{factor:.0}"),
                shown[column],
                "{id} column {column}"
            );
        }
        assert_eq!(factors.nice.to_string(), shown[8], "{id}");
        assert_eq!(factors.site.to_string(), shown[9], "{id}");
    }
    assert!(
        compared * 10 >= priorities.len() * 9,
        "compared {compared} of {}",
        priorities.len()
    );
}

#[tokio::test]
#[ignore = "needs a live slurmctld"]
async fn shares_match_sshare() {
    let slurm = slurm().await;
    let shares = slurm.shares().await.unwrap();
    // sshare prints an infinite level as a bare `Infinity`, which is not JSON.
    let output = Command::new("sshare")
        .args(["--all", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success(), "sshare failed");
    let output = String::from_utf8(output.stdout)
        .unwrap()
        .replace(": Infinity", ": \"Infinity\"");
    let shown: Value = serde_json::from_str(&output).unwrap();
    let shown = &shown["shares"];
    assert_eq!(shares.total_shares, shown["total_shares"]);
    let shown = shown["shares"].as_array().unwrap();
    assert_eq!(shares.associations.len(), shown.len());
    for (association, shown) in shares.associations.iter().zip(shown) {
        let name = &association.name;
        assert_eq!(association.id, shown["id"], "{name}");
        assert_eq!(name.as_str(), shown["name"]);
        assert_eq!(
            text(association.cluster.as_ref()),
            shown["cluster"],
            "{name}"
        );
        assert_eq!(text(association.parent.as_ref()), shown["parent"], "{name}");
        assert_eq!(
            text(association.partition.as_ref()),
            shown["partition"],
            "{name}"
        );
        let kind = if association.is_user {
            "USER"
        } else {
            "ASSOCIATION"
        };
        assert_eq!(kind, shown["type"][0], "{name}");
        let raw_shares = match association.raw_shares {
            None => None,
            Some(RawShares::Parent) => Some(0x7fff_ffff),
            Some(RawShares::Count(count)) => Some(count),
        };
        assert_eq!(
            raw_shares.map(|shares| Limit::Finite(u64::from(shares))),
            limit(&shown["shares"]),
            "{name}"
        );
        // Slurm's JSON prints an unset fraction as its sentinel.
        let fraction = |value: Option<f64>| match value {
            None => Value::from(f64::from(u32::MAX - 1)),
            Some(f64::INFINITY) => Value::from("Infinity"),
            Some(value) => Value::from(value),
        };
        // 25.11 prints each fraction as a `{set, infinite, number}` triple.
        let shown_fraction = |value: &Value| {
            if !value.is_object() {
                value.clone()
            } else if value["infinite"] == true {
                Value::from("Infinity")
            } else if value["set"] == true {
                value["number"].clone()
            } else {
                Value::from(f64::from(u32::MAX - 1))
            }
        };
        assert_eq!(
            fraction(association.normalized_shares),
            shown["shares_normalized"]["number"],
            "{name}"
        );
        assert_eq!(
            association.normalized_usage.unwrap_or(0.0),
            shown["usage_normalized"]["number"],
            "{name}"
        );
        assert_eq!(
            association.normalized_usage.is_some(),
            shown["usage_normalized"]["set"],
            "{name}"
        );
        assert_eq!(
            fraction(association.effective_usage),
            shown_fraction(&shown["effective_usage"]),
            "{name}"
        );
        assert_eq!(association.raw_usage, shown["usage"], "{name}");
        assert_eq!(
            fraction(association.fair_share),
            shown_fraction(&shown["fairshare"]["factor"]),
            "{name}"
        );
        assert_eq!(
            fraction(association.level_fair_share),
            shown_fraction(&shown["fairshare"]["level"]),
            "{name}"
        );
        let shown = &shown["tres"];
        assert_eq!(
            association.tres.len(),
            shown["usage"].as_array().unwrap().len(),
            "{name}"
        );
        for (index, tres) in association.tres.iter().enumerate() {
            let resource = &tres.name;
            let run = &shown["run_seconds"][index];
            assert_eq!(resource.as_str(), run["name"], "{name}");
            assert_eq!(
                tres.running_seconds, run["value"]["number"],
                "{name} {resource}"
            );
            assert_eq!(
                tres.group_minutes,
                limit(&shown["group_minutes"][index]["value"]),
                "{name} {resource}"
            );
            assert_eq!(
                tres.raw_usage, shown["usage"][index]["value"],
                "{name} {resource}"
            );
        }
    }
}

#[tokio::test]
#[ignore = "needs a live slurmctld"]
async fn statistics_match_sdiag() {
    let slurm = slurm().await;
    let statistics = slurm.statistics().await.unwrap();
    let shown = json("sdiag", &["--json"]);
    let shown = &shown["statistics"];
    // A plain number, or the number of a `{set, infinite, number}` triple.
    let count = |value: &Value| {
        let value = if value.is_object() {
            &value["number"]
        } else {
            value
        };
        value.as_u64().unwrap()
    };
    assert_eq!(seconds(statistics.since), shown["req_time_start"]["number"]);
    assert_eq!(
        statistics.gettimeofday_latency.as_micros(),
        u128::from(count(&shown["gettimeofday_latency"]))
    );
    // sdiag ran a moment later, so each counter it shows is at least the one decoded.
    let scheduler = &statistics.scheduler;
    let backfill = &statistics.backfill;
    for (counted, name) in [
        (seconds(statistics.taken), "req_time"),
        (u64::from(statistics.jobs_submitted), "jobs_submitted"),
        (u64::from(statistics.jobs_started), "jobs_started"),
        (u64::from(statistics.jobs_completed), "jobs_completed"),
        (u64::from(statistics.jobs_canceled), "jobs_canceled"),
        (u64::from(statistics.jobs_failed), "jobs_failed"),
        (seconds(statistics.job_states_time), "job_states_ts"),
        (u64::from(scheduler.cycles), "schedule_cycle_total"),
        (
            u64::try_from(scheduler.cycle_max.as_micros()).unwrap(),
            "schedule_cycle_max",
        ),
        (u64::from(backfill.backfilled_jobs), "bf_backfilled_jobs"),
        (u64::from(backfill.cycles), "bf_cycle_counter"),
        (
            u64::try_from(backfill.cycle_sum.as_micros()).unwrap(),
            "bf_cycle_sum",
        ),
        (seconds(backfill.last_cycle), "bf_when_last_cycle"),
        (u64::from(backfill.depth_sum), "bf_depth_sum"),
    ] {
        let later = count(&shown[name]);
        assert!(counted <= later, "{name}: {counted} then {later}");
        assert!(
            counted + 1000 > later || counted * 2 > later,
            "{name}: {counted} then {later}"
        );
    }
    let exits = &shown["schedule_exit"];
    assert!(u64::from(scheduler.exits.end_of_queue) <= count(&exits["end_job_queue"]));
    assert!(u64::from(scheduler.exits.licenses) <= count(&exits["licenses"]));
    let exits = &shown["bf_exit"];
    assert!(u64::from(backfill.exits.end_of_queue) <= count(&exits["end_job_queue"]));
    assert!(u64::from(backfill.exits.state_changed) <= count(&exits["state_changed"]));

    let by_type = shown["rpcs_by_message_type"].as_array().unwrap();
    for rpc in &statistics.rpcs_by_type {
        let shown = by_type
            .iter()
            .find(|shown| shown["type_id"] == rpc.message.0)
            .unwrap_or_else(|| panic!("sdiag shows no {}", rpc.message));
        assert!(
            u64::from(rpc.count) <= count(&shown["count"]),
            "{}",
            rpc.message
        );
    }
    let by_user = shown["rpcs_by_user"].as_array().unwrap();
    for caller in &statistics.rpcs_by_user {
        let shown = by_user
            .iter()
            .find(|shown| shown["user_id"] == caller.user.0)
            .unwrap_or_else(|| panic!("sdiag shows no user {}", caller.user));
        assert!(
            u64::from(caller.count) <= count(&shown["count"]),
            "{}",
            caller.user
        );
    }
}

#[tokio::test]
#[ignore = "needs a live slurmctld"]
async fn the_configuration_matches_scontrol() {
    let slurm = slurm().await;
    let configuration = slurm.configuration().await.unwrap();
    let newer = slurm.protocol() >= Protocol::V25_11;
    let output = Command::new("scontrol")
        .args(["show", "config"])
        .output()
        .unwrap();
    assert!(output.status.success(), "scontrol failed");
    let output = String::from_utf8(output.stdout).unwrap();
    let shown = |key: &str| {
        output
            .lines()
            .filter_map(|line| line.split_once(" = "))
            .find(|(name, _)| name.trim() == key)
            .map_or_else(
                || panic!("scontrol shows no {key}"),
                |(_, value)| value.trim(),
            )
    };

    let c = &configuration;
    for (value, key) in [
        (
            &c.accounting_storage_backup_host,
            "AccountingStorageBackupHost",
        ),
        (&c.accounting_storage_host, "AccountingStorageHost"),
        (
            &c.accounting_storage_parameters,
            "AccountingStorageParameters",
        ),
        (&c.accounting_storage_tres, "AccountingStorageTRES"),
        (&c.accounting_storage_type, "AccountingStorageType"),
        (&c.acct_gather_energy_type, "AcctGatherEnergyType"),
        (&c.acct_gather_profile_type, "AcctGatherProfileType"),
        (&c.auth_alt_types, "AuthAltTypes"),
        (&c.auth_info, "AuthInfo"),
        (&c.auth_type, "AuthType"),
        (&c.burst_buffer_type, "BurstBufferType"),
        (&c.cli_filter_plugins, "CliFilterPlugins"),
        (&c.cluster_name, "ClusterName"),
        (&c.communication_parameters, "CommunicationParameters"),
        (&c.cred_type, "CredType"),
        (&c.dependency_parameters, "DependencyParameters"),
        (&c.federation_parameters, "FederationParameters"),
        (&c.gres_types, "GresTypes"),
        (&c.health_check_program, "HealthCheckProgram"),
        (&c.interactive_step_options, "InteractiveStepOptions"),
        (&c.job_acct_gather_type, "JobAcctGatherType"),
        (&c.job_comp_type, "JobCompType"),
        (
            &c.job_container_type,
            if newer {
                "NamespaceType"
            } else {
                "JobContainerType"
            },
        ),
        (&c.job_submit_plugins, "JobSubmitPlugins"),
        (&c.launch_parameters, "LaunchParameters"),
        (&c.licenses, "Licenses"),
        (&c.mail_program, "MailProg"),
        (&c.mpi_default, "MpiDefault"),
        (&c.plugin_dir, "PluginDir"),
        (&c.preempt_type, "PreemptType"),
        (&c.priority_type, "PriorityType"),
        (&c.priority_weight_tres, "PriorityWeightTRES"),
        (&c.proctrack_type, "ProctrackType"),
        (&c.propagate_resource_limits, "PropagateResourceLimits"),
        (&c.reboot_program, "RebootProgram"),
        (&c.resume_program, "ResumeProgram"),
        (&c.scheduler_parameters, "SchedulerParameters"),
        (&c.scheduler_type, "SchedulerType"),
        (&c.select_type, "SelectType"),
        (&c.slurm_conf, "SLURM_CONF"),
        (&c.version, "SLURM_VERSION"),
        (&c.slurmctld_log_file, "SlurmctldLogFile"),
        (&c.slurmctld_parameters, "SlurmctldParameters"),
        (&c.slurmctld_pid_file, "SlurmctldPidFile"),
        (&c.slurmd_log_file, "SlurmdLogFile"),
        (&c.slurmd_parameters, "SlurmdParameters"),
        (&c.slurmd_pid_file, "SlurmdPidFile"),
        (&c.slurmd_spool_dir, "SlurmdSpoolDir"),
        (&c.state_save_location, "StateSaveLocation"),
        (&c.suspend_program, "SuspendProgram"),
        (&c.switch_type, "SwitchType"),
        (&c.task_plugin, "TaskPlugin"),
        (&c.tmp_fs, "TmpFS"),
        (&c.topology_plugin, "TopologyPlugin"),
        (&c.unkillable_step_program, "UnkillableStepProgram"),
        (&c.x11_parameters, "X11Parameters"),
    ] {
        assert_eq!(value.as_deref().unwrap_or("(null)"), shown(key), "{key}");
    }

    // 25.11 lists each program under its own index and prints nothing for none.
    for (programs, key) in [
        (&c.epilog, "Epilog"),
        (&c.epilog_slurmctld, "EpilogSlurmctld"),
        (&c.prolog, "Prolog"),
        (&c.prolog_slurmctld, "PrologSlurmctld"),
    ] {
        if newer {
            for (index, program) in programs.iter().enumerate() {
                assert_eq!(program, shown(&format!("{key}[{index}]")), "{key}");
            }
        } else {
            let program = programs.first().map_or("(null)", String::as_str);
            assert_eq!(program, shown(key), "{key}");
        }
    }

    for (value, key) in [
        (
            u64::from(c.accounting_storage_port),
            "AccountingStoragePort",
        ),
        (u64::from(c.first_job_id), "FirstJobId"),
        (u64::from(c.max_array_size), "MaxArraySize"),
        (u64::from(c.max_batch_requeue), "MaxBatchRequeue"),
        (u64::from(c.max_dbd_messages), "MaxDBDMsgs"),
        (u64::from(c.max_job_count), "MaxJobCount"),
        (u64::from(c.max_job_id), "MaxJobId"),
        (u64::from(c.max_node_count), "MaxNodeCount"),
        (u64::from(c.max_step_count), "MaxStepCount"),
        (u64::from(c.max_tasks_per_node), "MaxTasksPerNode"),
        (u64::from(c.priority_weight_age), "PriorityWeightAge"),
        (
            u64::from(c.priority_weight_association),
            "PriorityWeightAssoc",
        ),
        (
            u64::from(c.priority_weight_fair_share),
            "PriorityWeightFairShare",
        ),
        (
            u64::from(c.priority_weight_job_size),
            "PriorityWeightJobSize",
        ),
        (
            u64::from(c.priority_weight_partition),
            "PriorityWeightPartition",
        ),
        (u64::from(c.priority_weight_qos), "PriorityWeightQOS"),
        (u64::from(c.resume_rate), "ResumeRate"),
        (u64::from(c.return_to_service), "ReturnToService"),
        (u64::from(c.slurmd_port), "SlurmdPort"),
        (u64::from(c.suspend_rate), "SuspendRate"),
        (u64::from(c.tree_width), "TreeWidth"),
        (c.batch_start_timeout.as_secs(), "BatchStartTimeout"),
        (c.complete_wait.as_secs(), "CompleteWait"),
        (c.eio_timeout.as_secs(), "EioTimeout"),
        (c.get_env_timeout.as_secs(), "GetEnvTimeout"),
        (c.group_update_time.as_secs(), "GroupUpdateTime"),
        (c.health_check_interval.as_secs(), "HealthCheckInterval"),
        (c.inactive_limit.as_secs(), "InactiveLimit"),
        (c.kill_wait.as_secs(), "KillWait"),
        (c.message_timeout.as_secs(), "MessageTimeout"),
        (c.min_job_age.as_secs(), "MinJobAge"),
        (c.resume_timeout.as_secs(), "ResumeTimeout"),
        (c.scheduler_time_slice.as_secs(), "SchedulerTimeSlice"),
        (c.slurmctld_timeout.as_secs(), "SlurmctldTimeout"),
        (c.slurmd_timeout.as_secs(), "SlurmdTimeout"),
        (c.suspend_timeout.as_secs(), "SuspendTimeout"),
        (c.tcp_timeout.as_secs(), "TCPTimeout"),
        (c.unkillable_step_timeout.as_secs(), "UnkillableStepTimeout"),
        (c.wait_time.as_secs(), "WaitTime"),
        (
            u64::try_from(c.epilog_message_time.as_micros()).unwrap(),
            "EpilogMsgTime",
        ),
    ] {
        if newer && key == "GetEnvTimeout" {
            continue;
        }
        let digits = shown(key).split(' ').next().unwrap();
        assert_eq!(value.to_string(), digits, "{key}");
    }

    for (value, key) in [
        (c.group_update_force, "GroupUpdateForce"),
        (c.job_requeue, "JobRequeue"),
        (c.kill_on_bad_exit, "KillOnBadExit"),
    ] {
        assert_eq!(u8::from(value).to_string(), shown(key), "{key}");
    }
    let slurm_user = format!(
        "{}({})",
        c.slurm_user_name.as_deref().unwrap(),
        c.slurm_user_id
    );
    assert_eq!(slurm_user, shown("SlurmUser"));
    // scontrol leaves the address out when it is the host name.
    let (host, address) = (&c.controller_hosts[0], &c.controller_addresses[0]);
    let controller = if host == address {
        host.clone()
    } else {
        format!("{host}({address})")
    };
    assert_eq!(controller, shown("SlurmctldHost[0]"));
    assert_eq!(c.controller_hosts.len(), c.controller_addresses.len());
    assert_eq!(seconds(c.boot_time).to_string().len(), 10);
    let suspend_time = match c.suspend_time {
        Some(Limit::Finite(time)) => format!("{} sec", time.as_secs()),
        Some(Limit::Unlimited) => "INFINITE".to_owned(),
        None => "NONE".to_owned(),
    };
    assert_eq!(suspend_time, shown("SuspendTime"));
}

#[tokio::test]
#[ignore = "needs a live slurmctld"]
async fn accounting_tres_match_sacctmgr() {
    let slurm = slurm().await;
    let resources = slurm.accounting().await.unwrap().tres().await.unwrap();
    let output = Command::new("sacctmgr")
        .args([
            "--noheader",
            "--parsable2",
            "show",
            "tres",
            "format=id,type,name",
        ])
        .output()
        .unwrap();
    assert!(output.status.success(), "sacctmgr failed");
    let shown = String::from_utf8(output.stdout).unwrap();
    // sacctmgr leaves out deleted resources, so each one it shows must be among those decoded.
    for line in shown.lines() {
        let found = resources.iter().any(|resource| {
            let name = resource.name.as_deref().unwrap_or_default();
            format!("{}|{}|{name}", resource.id, resource.kind) == line
        });
        assert!(found, "{line} is not among {resources:?}");
    }
    assert!(resources.len() >= shown.lines().count());
}

/// An exit code as sacct's return code and signal number.
fn exit_pair(code: ExitCode) -> (u64, u64) {
    match code {
        ExitCode::Exited(status) => (u64::from(status), 0),
        ExitCode::Signaled(signal) => (0, u64::from(signal)),
    }
}

fn shown_exit_pair(shown: &Value) -> (u64, u64) {
    (
        number(&shown["return_code"]),
        number(&shown["signal"]["id"]),
    )
}

/// A CPU time as sacct's seconds and microseconds.
fn cpu_time(time: Duration) -> (u64, u64) {
    (time.as_secs(), u64::from(time.subsec_micros()))
}

/// sacct sums the microseconds of a job's steps without carrying them into the seconds.
fn shown_cpu_time(shown: &Value) -> (u64, u64) {
    let microseconds = shown["microseconds"].as_u64().unwrap();
    (
        shown["seconds"].as_u64().unwrap() + microseconds / 1_000_000,
        microseconds % 1_000_000,
    )
}

/// A TRES list by resource number, as the `(id, count)` pairs sacct lists.
fn tres_pairs(tres: Option<&Tres>) -> Vec<(u64, u64)> {
    let Some(tres) = tres else {
        return Vec::new();
    };
    tres.counts()
        .unwrap()
        .into_iter()
        .map(|entry| (entry.resource.parse().unwrap(), entry.count))
        .collect()
}

/// sacct prints a count that was not measured as -2, and [`Tres::counts`] leaves it out.
fn shown_tres_pairs(shown: &Value) -> Vec<(u64, u64)> {
    shown
        .as_array()
        .unwrap()
        .iter()
        .filter(|entry| entry["count"] != -2)
        .map(|entry| {
            (
                entry["id"].as_u64().unwrap(),
                entry["count"].as_u64().unwrap(),
            )
        })
        .collect()
}

#[tokio::test]
#[ignore = "needs a live slurmdbd"]
async fn accounting_jobs_match_sacct() {
    let slurm = slurm().await;
    // sacct shows the caller's own jobs.
    let recent = json("sacct", &["--json", "--starttime", "now-2days"]);
    let recent = recent["jobs"].as_array().unwrap().iter().take(20);
    let ids: Vec<u64> = recent.map(|job| job["job_id"].as_u64().unwrap()).collect();
    assert!(!ids.is_empty(), "sacct shows no job of the last two days");
    // A time window leaves out the steps that ended before it, and a query by job does not.
    let listed: Vec<String> = ids.iter().map(ToString::to_string).collect();
    let shown = json("sacct", &["--json", "--jobs", &listed.join(",")]);
    let shown: Vec<&Value> = shown["jobs"].as_array().unwrap().iter().collect();
    let ids = ids.into_iter().map(|id| JobId(u32::try_from(id).unwrap()));
    let mut accounting = slurm.accounting().await.unwrap();
    let jobs = accounting.jobs(&JobQuery::by_id(ids)).await.unwrap();
    let kinds = accounting.tres().await.unwrap();
    let mut compared = 0;
    for shown in &shown {
        // The two readings are moments apart, so only a job that has ended is sure to agree.
        let found = jobs.iter().find(|job| {
            shown["job_id"] == job.id.0
                && shown["time"]["submission"] == seconds(job.submit_time)
                && shown["time"]["end"] == seconds(job.end_time)
                && job.end_time.is_some()
        });
        let Some(job) = found else {
            continue;
        };
        assert_job_matches_sacct(job, shown);
        let held = job.tres_alloc.as_ref().map(|held| held.named(&kinds));
        let names: Vec<String> = held
            .iter()
            .flat_map(|held| held.counts().unwrap())
            .map(|entry| entry.resource.to_owned())
            .collect();
        let shown_names: Vec<String> = shown["tres"]["allocated"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|entry| entry["count"] != -2)
            .map(|entry| match entry["name"].as_str().unwrap() {
                "" => entry["type"].as_str().unwrap().to_owned(),
                name => format!("{}/{name}", entry["type"].as_str().unwrap()),
            })
            .collect();
        assert_eq!(names, shown_names, "{}", job.id);
        compared += 1;
    }
    let ended = shown.iter().filter(|job| job["time"]["end"] != 0).count();
    assert!(
        compared > 0 && compared == ended,
        "compared {compared} of {ended}"
    );
}

fn assert_job_matches_sacct(job: &JobRecord, shown: &Value) {
    let id = job.id;
    assert_eq!(text(job.account.as_ref()), shown["account"], "{id}");
    let comment = &shown["comment"];
    assert_eq!(text(job.comment.as_ref()), comment["job"], "{id}");
    assert_eq!(
        text(job.admin_comment.as_ref()),
        comment["administrator"],
        "{id}"
    );
    assert_eq!(text(job.system_comment.as_ref()), comment["system"], "{id}");
    assert_eq!(job.allocated_nodes, shown["allocation_nodes"], "{id}");
    let array = &shown["array"];
    assert_eq!(
        job.array_job_id.map_or(0, |job| job.0),
        array["job_id"],
        "{id}"
    );
    assert_eq!(
        job.array_task_id.map(|task| Limit::Finite(u64::from(task))),
        limit(&array["task_id"]),
        "{id}"
    );
    assert_eq!(
        job.array_max_tasks.unwrap_or(0),
        array["limits"]["max"]["running"]["tasks"],
        "{id}"
    );
    assert_eq!(text(job.block_id.as_ref()), shown["block"], "{id}");
    assert_eq!(text(job.cluster.as_ref()), shown["cluster"], "{id}");
    assert_eq!(text(job.constraints.as_ref()), shown["constraints"], "{id}");
    assert_eq!(text(job.container.as_ref()), shown["container"], "{id}");
    assert_eq!(
        exit_pair(job.exit_code),
        shown_exit_pair(&shown["exit_code"]),
        "{id}"
    );
    assert_eq!(
        exit_pair(job.derived_exit_code),
        shown_exit_pair(&shown["derived_exit_code"]),
        "{id}"
    );
    let time = &shown["time"];
    assert_eq!(job.elapsed.as_secs(), time["elapsed"], "{id}");
    assert_eq!(seconds(job.eligible_time), time["eligible"], "{id}");
    // 25.11's sacct prints the sentinel of a job that never started.
    if time["start"] != u32::MAX - 1 {
        assert_eq!(seconds(job.start_time), time["start"], "{id}");
    }
    assert_eq!(job.suspended.as_secs(), time["suspended"], "{id}");
    assert_eq!(minutes(job.time_limit), limit(&time["limit"]), "{id}");
    assert_eq!(
        cpu_time(job.user_cpu),
        shown_cpu_time(&time["user"]),
        "{id} user"
    );
    assert_eq!(
        cpu_time(job.system_cpu),
        shown_cpu_time(&time["system"]),
        "{id} system"
    );
    assert_eq!(
        cpu_time(job.total_cpu),
        shown_cpu_time(&time["total"]),
        "{id} total"
    );
    assert_eq!(text(job.extra.as_ref()), shown["extra"], "{id}");
    assert_eq!(text(job.failed_node.as_ref()), shown["failed_node"], "{id}");
    let flag_names = [
        (JobRecordFlags::NOT_SET, "NOT_SET"),
        (JobRecordFlags::STARTED_ON_SUBMIT, "STARTED_ON_SUBMIT"),
        (
            JobRecordFlags::STARTED_BY_MAIN_SCHEDULER,
            "STARTED_ON_SCHEDULE",
        ),
        (JobRecordFlags::STARTED_BY_BACKFILL, "STARTED_ON_BACKFILL"),
        (JobRecordFlags::START_RECEIVED, "START_RECEIVED"),
    ];
    let flags: Vec<&str> = flag_names
        .iter()
        .filter(|(flag, _)| job.flags.contains(*flag))
        .map(|&(_, name)| name)
        .collect();
    assert_eq!(flags.join(","), csv_of(&shown["flags"]), "{id}");
    assert_eq!(
        job.het_job_id.map_or(0, |job| job.0),
        shown["het"]["job_id"],
        "{id}"
    );
    assert_eq!(
        job.het_job_offset
            .map(|offset| Limit::Finite(u64::from(offset))),
        limit(&shown["het"]["job_offset"]),
        "{id}"
    );
    assert_eq!(text(job.name.as_ref()), shown["name"], "{id}");
    assert_eq!(text(job.licenses.as_ref()), shown["licenses"], "{id}");
    assert_eq!(text(job.mcs_label.as_ref()), shown["mcs"]["label"], "{id}");
    assert_eq!(job.nodes.as_str(), shown["nodes"], "{id}");
    assert_eq!(text(job.partition.as_ref()), shown["partition"], "{id}");
    assert_eq!(u64::from(job.priority), number(&shown["priority"]), "{id}");
    let required = &shown["required"];
    assert_eq!(job.required_cpus, required["CPUs"], "{id}");
    let (per_cpu, per_node) = match job.required_memory {
        Some(Memory::PerCpu(megabytes)) => (megabytes, 0),
        Some(Memory::PerNode(megabytes)) => (0, megabytes),
        None => (0, 0),
    };
    assert_eq!(per_cpu, number(&required["memory_per_cpu"]), "{id}");
    assert_eq!(per_node, number(&required["memory_per_node"]), "{id}");
    assert_eq!(
        job.cancelled_by.is_some(),
        shown["kill_request_user"] != "",
        "{id}"
    );
    assert_eq!(job.reservation_id, shown["reservation"]["id"], "{id}");
    assert_eq!(
        text(job.reservation.as_ref()),
        shown["reservation"]["name"],
        "{id}"
    );
    assert_eq!(text(job.script.as_ref()), shown["script"], "{id}");
    assert_eq!(
        job_state_name(job.state.base),
        shown["state"]["current"][0],
        "{id}"
    );
    assert_eq!(text(job.submit_line.as_ref()), shown["submit_line"], "{id}");
    // sacct looks the name up itself when slurmdbd has no association for the user.
    if let Some(user) = &job.user_name {
        assert_eq!(user.as_str(), shown["user"], "{id}");
    }
    assert_eq!(text(job.wckey.as_ref()), shown["wckey"]["wckey"], "{id}");
    assert_eq!(
        text(job.work_dir.as_ref()),
        shown["working_directory"],
        "{id}"
    );
    assert_eq!(
        tres_pairs(job.tres_alloc.as_ref()),
        shown_tres_pairs(&shown["tres"]["allocated"]),
        "{id}"
    );
    assert_eq!(
        tres_pairs(job.tres_req.as_ref()),
        shown_tres_pairs(&shown["tres"]["requested"]),
        "{id}"
    );
    let shown_steps = shown["steps"].as_array().unwrap();
    assert_eq!(job.steps.len(), shown_steps.len(), "{id}");
    for (step, shown) in job.steps.iter().zip(shown_steps) {
        assert_step_matches_sacct(step, shown);
    }
}

fn assert_step_matches_sacct(step: &StepRecord, shown: &Value) {
    let id = format!("{}.{}", step.job_id, step.id);
    assert_eq!(id.as_str(), shown["step"]["id"]);
    assert_eq!(text(step.name.as_ref()), shown["step"]["name"], "{id}");
    assert_eq!(job_state_name(step.state.base), shown["state"][0], "{id}");
    assert_eq!(
        exit_pair(step.exit_code),
        shown_exit_pair(&shown["exit_code"]),
        "{id}"
    );
    let time = &shown["time"];
    assert_eq!(step.elapsed.as_secs(), time["elapsed"], "{id}");
    assert_eq!(seconds(step.start_time), number(&time["start"]), "{id}");
    assert_eq!(seconds(step.end_time), number(&time["end"]), "{id}");
    assert_eq!(step.suspended.as_secs(), time["suspended"], "{id}");
    assert_eq!(
        cpu_time(step.user_cpu),
        shown_cpu_time(&time["user"]),
        "{id} user"
    );
    assert_eq!(
        cpu_time(step.system_cpu),
        shown_cpu_time(&time["system"]),
        "{id} system"
    );
    assert_eq!(
        cpu_time(step.total_cpu),
        shown_cpu_time(&time["total"]),
        "{id} total"
    );
    assert_eq!(step.node_count, shown["nodes"]["count"], "{id}");
    assert_eq!(step.nodes.as_str(), shown["nodes"]["range"], "{id}");
    assert_eq!(step.tasks, shown["tasks"]["count"], "{id}");
    let frequency = &shown["CPU"]["requested_frequency"];
    assert_eq!(
        u64::from(step.cpu_frequency_min.unwrap_or(0)),
        number(&frequency["min"]),
        "{id}"
    );
    assert_eq!(
        u64::from(step.cpu_frequency_max.unwrap_or(0)),
        number(&frequency["max"]),
        "{id}"
    );
    assert_eq!(
        step.cancelled_by.is_some(),
        shown["kill_request_user"] != "",
        "{id}"
    );
    assert_eq!(
        step.usage.consumed_energy.unwrap_or(0),
        number(&shown["statistics"]["energy"]["consumed"]),
        "{id}"
    );
    assert_eq!(
        tres_pairs(step.tres_alloc.as_ref()),
        shown_tres_pairs(&shown["tres"]["allocated"]),
        "{id}"
    );
    let requested = &shown["tres"]["requested"];
    let read = &step.usage.tres_in;
    for (ours, key) in [
        (&read.average, "average"),
        (&read.max, "max"),
        (&read.min, "min"),
        (&read.total, "total"),
    ] {
        assert_eq!(
            tres_pairs(ours.as_ref()),
            shown_tres_pairs(&requested[key]),
            "{id} {key}"
        );
    }
}

#[tokio::test]
#[ignore = "needs a live slurmdbd"]
async fn associations_match_sacctmgr() {
    let slurm = slurm().await;
    let mut accounting = slurm.accounting().await.unwrap();
    let associations = accounting.associations().await.unwrap();
    let shown = json("sacctmgr", &["--json", "show", "associations"]);
    let shown = shown["associations"].as_array().unwrap();
    assert_eq!(associations.len(), shown.len());
    for shown in shown {
        let association = associations
            .iter()
            .find(|association| {
                // 25.11 prints the number alone.
                shown["id"] == association.id || shown["id"]["id"] == association.id
            })
            .unwrap_or_else(|| panic!("no association {}", shown["id"]));
        assert_matches_sacctmgr(association, shown);
    }
}

fn assert_matches_sacctmgr(association: &Association, shown: &Value) {
    let id = association.id;
    assert_eq!(text(association.account.as_ref()), shown["account"], "{id}");
    assert_eq!(text(association.cluster.as_ref()), shown["cluster"], "{id}");
    assert_eq!(text(association.comment.as_ref()), shown["comment"], "{id}");
    assert_eq!(text(association.user.as_ref()), shown["user"], "{id}");
    assert_eq!(
        text(association.partition.as_ref()),
        shown["partition"],
        "{id}"
    );
    assert_eq!(
        text(association.parent_account.as_ref()),
        shown["parent_account"],
        "{id}"
    );
    assert_eq!(text(association.lineage.as_ref()), shown["lineage"], "{id}");
    // For an account the field is unset, which sacctmgr prints as true.
    if association.user.is_some() {
        assert_eq!(association.is_default, shown["is_default"], "{id}");
    }
    assert_eq!(
        // sacctmgr has no name for the flag slurmdbd sets on the root user it creates with a cluster.
        (association.flags - AssociationFlags::BLOCK_ADD)
            .iter()
            .count(),
        shown["flags"].as_array().unwrap().len(),
        "{id}"
    );
    assert_eq!(
        association.default_qos_id.is_some(),
        shown["default"]["qos"] != "",
        "{id}"
    );
    assert_eq!(
        association.qos_ids.len(),
        shown["qos"].as_array().unwrap().len(),
        "{id}"
    );
    let shares = match association.raw_shares {
        Some(RawShares::Count(count)) => count,
        Some(RawShares::Parent) => 0x7fff_ffff,
        None => panic!("association {id} has no shares"),
    };
    assert_eq!(shares, shown["shares_raw"], "{id}");
    assert_eq!(
        association.priority.map(u64::from),
        limit(&shown["priority"]).and_then(Limit::finite),
        "{id}"
    );

    let max = &shown["max"];
    let jobs = &max["jobs"];
    let count = |limit: Option<Limit<u32>>| limit.map(|limit| limit.map(u64::from));
    for (ours, shown, what) in [
        (association.group_jobs, &jobs["per"]["count"], "GrpJobs"),
        (
            association.group_jobs_accruing,
            &jobs["per"]["accruing"],
            "GrpJobsAccrue",
        ),
        (
            association.group_submitted_jobs,
            &jobs["per"]["submitted"],
            "GrpSubmitJobs",
        ),
        (association.max_jobs, &jobs["active"], "MaxJobs"),
        (
            association.max_jobs_accruing,
            &jobs["accruing"],
            "MaxJobsAccrue",
        ),
        (
            association.max_submitted_jobs,
            &jobs["total"],
            "MaxSubmitJobs",
        ),
        (
            association.min_priority_threshold,
            &shown["min"]["priority_threshold"],
            "MinPrioThreshold",
        ),
    ] {
        assert_eq!(count(ours), limit(shown), "{id} {what}");
    }
    assert_eq!(
        minutes(association.group_wall),
        limit(&max["per"]["account"]["wall_clock"]),
        "{id}"
    );
    assert_eq!(
        minutes(association.max_wall_per_job),
        limit(&jobs["per"]["wall_clock"]),
        "{id}"
    );

    let tres = &max["tres"];
    for (ours, shown, what) in [
        (&association.group_tres, &tres["total"], "GrpTRES"),
        (
            &association.group_tres_minutes,
            &tres["group"]["minutes"],
            "GrpTRESMins",
        ),
        (
            &association.group_tres_running_minutes,
            &tres["group"]["active"],
            "GrpTRESRunMins",
        ),
        (
            &association.max_tres_per_job,
            &tres["per"]["job"],
            "MaxTRESPerJob",
        ),
        (
            &association.max_tres_per_node,
            &tres["per"]["node"],
            "MaxTRESPerNode",
        ),
        (
            &association.max_tres_minutes_per_job,
            &tres["minutes"]["per"]["job"],
            "MaxTRESMinsPerJob",
        ),
        (
            &association.max_tres_running_minutes,
            &tres["minutes"]["total"],
            "MaxTRESRunMins",
        ),
    ] {
        assert_eq!(
            tres_pairs(ours.as_ref()),
            shown_tres_pairs(shown),
            "{id} {what}"
        );
    }
}

#[tokio::test]
#[ignore = "needs a live slurmctld"]
async fn a_held_job_is_submitted_changed_and_cancelled() {
    let slurm = slurm().await;
    let job = BatchJob::new("#!/bin/sh\ntrue\n")
        .name("slurm-client-live")
        .output("/dev/null")
        .time_limit(Limit::Finite(Duration::from_secs(60)))
        .held();
    let submitted = slurm.submit(&job).await.unwrap();

    let held = &slurm.job(submitted).await.unwrap()[0];
    assert_eq!(held.state.base, JobBaseState::Pending);
    assert_eq!(held.state_reason, StateReason::WAIT_HELD_USER);
    let shown = json("squeue", &["--json", "--jobs", &submitted.to_string()]);
    assert_eq!(shown["jobs"][0]["name"], "slurm-client-live");
    assert_eq!(shown["jobs"][0]["user_id"], held.user_id.0);

    let renamed = JobUpdate::default().name("slurm-client-renamed");
    slurm.update(submitted, &renamed).await.unwrap();
    let changed = &slurm.job(submitted).await.unwrap()[0];
    assert_eq!(changed.name.as_deref(), Some("slurm-client-renamed"));

    slurm.cancel(submitted).await.unwrap();
    let cancelled = &slurm.job(submitted).await.unwrap()[0];
    assert_eq!(cancelled.state.base, JobBaseState::Cancelled);
}

#[test]
#[ignore = "needs scontrol"]
fn hostlists_expand_as_scontrol_expands_them() {
    use proptest::prelude::*;

    let range = "[0-9]{1,2}(-[0-9]{1,2})?";
    let bracket = format!("\\[{range}(,{range})?\\]");
    let lists = format!("([ab]{{1,2}}|[0-9]{{1,3}}|[,\\[\\]-]|{bracket}){{1,5}}");
    proptest!(ProptestConfig::with_cases(2000), |(list in lists.as_str())| {
        // scontrol would read a leading dash as an option.
        prop_assume!(!list.starts_with('-'));
        let output = Command::new("scontrol")
            .args(["show", "hostnames", &list])
            .output()
            .unwrap();
        let complaint = String::from_utf8(output.stderr).unwrap();
        let ours = Hostlist::from(list.as_str()).expand();
        if complaint.contains("Invalid hostlist") {
            prop_assert!(ours.is_err(), "{ours:?}");
        } else {
            // Slurm logs a bad range in a bracket before the last two and then expands the
            // rest. This crate refuses such a list.
            prop_assume!(complaint.is_empty());
            let shown = String::from_utf8(output.stdout).unwrap();
            let shown: Vec<&str> = shown.lines().collect();
            prop_assert_eq!(ours.unwrap(), shown);
        }
    });
}
