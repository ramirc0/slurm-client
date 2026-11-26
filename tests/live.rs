//! Read-only checks against the cluster this host belongs to. Each test decodes a live reply and
//! compares it, field by field, with what Slurm's own command prints as JSON.
//!
//! Run with `cargo test --test live -- --ignored`.

use std::process::Command;
use std::time::Duration;

use serde_json::Value;
use slurm_client::{
    Client, Config, Limit, Memory, Oversubscribe, Partition, PartitionFlags, PartitionState,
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
