//! Read-only checks against the cluster this host belongs to. Each test decodes a live reply and
//! compares it, field by field, with what Slurm's own command prints as JSON.
//!
//! Run with `cargo test --test live -- --ignored`.

use std::process::Command;
use std::time::Duration;

use serde_json::Value;
use slurm_client::{
    Client, Config, Limit, Memory, NodeBaseState, NodeState, Oversubscribe, Partition,
    PartitionFlags, PartitionState,
};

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

fn text(value: Option<&String>) -> &str {
    value.map_or("", String::as_str)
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
    let megabytes = |memory: Option<Memory>| memory.map_or(0, Memory::megabytes);
    assert_eq!(
        megabytes(partition.default_memory),
        shown["defaults"]["memory_per_cpu"],
        "{name}"
    );
    assert_eq!(
        megabytes(partition.max_memory),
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
    let slurm = Client::connect(Config::discover().unwrap()).await.unwrap();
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
    let slurm = Client::connect(Config::discover().unwrap()).await.unwrap();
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
