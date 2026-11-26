//! Checks against the private cluster in `tests/cluster/`, where the test binary runs as the user
//! `alice`. The cluster refuses messages without a real hash, so every call here proves the hash.
//!
//! Run with `just cluster-check`.

use slurm_client::{
    Auth, Client, Config, Error, JobBaseState, JobId, Limit, MailFlags, Memory, NodeBaseState,
    Oversubscribe, PartitionFlags, PartitionState, StateReason, Uid,
};

async fn slurm() -> Client {
    Client::connect(Config::discover().unwrap()).await.unwrap()
}

#[test]
#[ignore = "needs the private cluster"]
fn the_configuration_comes_from_slurm_conf() {
    let config = Config::discover().unwrap();
    assert_eq!(config.controllers, ["cluster:6817"]);
    assert!(matches!(config.auth, Auth::Munge { .. }));
}

#[tokio::test]
#[ignore = "needs the private cluster"]
async fn the_controller_answers_a_ping() {
    slurm().await.ping().await.unwrap();
}

#[tokio::test]
#[ignore = "needs the private cluster"]
async fn partitions_are_as_configured() {
    let partitions = slurm().await.partitions().await.unwrap().records;
    let [debug, long, tuned] = partitions.as_slice() else {
        panic!("expected three partitions, got {partitions:?}");
    };
    assert_eq!(debug.name, "debug");
    assert_eq!(debug.flags, PartitionFlags::DEFAULT);
    assert_eq!(debug.state, PartitionState::Up);
    assert_eq!(debug.nodes.expand().unwrap(), ["cluster"]);
    assert_eq!(debug.node_indices, [0]);
    assert_eq!(debug.total_cpus, 4);
    assert_eq!(
        debug
            .max_time
            .and_then(Limit::finite)
            .map(|time| time.as_secs()),
        Some(30 * 60)
    );
    assert_eq!(long.name, "long");
    assert_eq!(long.max_time, Some(Limit::Unlimited));
    assert!(long.flags.is_empty());
    assert_eq!(tuned.flags, PartitionFlags::HIDDEN);
    assert_eq!(tuned.state, PartitionState::Drain);
    assert_eq!(tuned.oversubscribe, Oversubscribe::Force(2));
    assert_eq!(tuned.default_memory, Some(Memory::PerCpu(100)));
    assert_eq!(tuned.allow_accounts, ["lab"]);
}

#[tokio::test]
#[ignore = "needs the private cluster"]
async fn a_dead_controller_is_unreachable() {
    let mut config = Config::discover().unwrap();
    config.controllers = vec!["127.0.0.1:1".into()];
    let error = Client::connect(config).await.unwrap_err();
    assert!(matches!(error, Error::Unreachable(_)), "{error}");
}

#[tokio::test]
#[ignore = "needs the private cluster"]
async fn the_node_is_as_configured() {
    let nodes = slurm().await.nodes().await.unwrap().records;
    let [node] = nodes.as_slice() else {
        panic!("expected one node, got {nodes:?}");
    };
    assert_eq!(node.name, "cluster");
    assert_eq!((node.cpus, node.real_memory), (4, 4000));
    assert_eq!(node.version.as_deref(), Some("23.11.4"));
    assert!(matches!(
        node.state.base,
        NodeBaseState::Idle | NodeBaseState::Mixed | NodeBaseState::Allocated
    ));
    assert!(node.boot_time.is_some());
}

#[tokio::test]
#[ignore = "needs the private cluster"]
async fn jobs_are_as_submitted() {
    let slurm = slurm().await;
    let jobs = slurm.jobs().await.unwrap().records;
    let named = |name: &str| {
        jobs.iter()
            .find(|job| job.name.as_deref() == Some(name))
            .unwrap_or_else(|| panic!("no job named {name} among {jobs:?}"))
    };

    let running = named("running");
    assert_eq!(running.state.base, JobBaseState::Running);
    assert_eq!(running.user_id, Uid(1001), "alice");
    assert_eq!(running.nodes.expand().unwrap(), ["cluster"]);
    assert_eq!(running.cpus_per_task, Some(2));
    assert_eq!(running.min_memory, Some(Memory::PerNode(100)));
    assert_eq!(running.mail_type, MailFlags::END | MailFlags::FAIL);
    assert_eq!(
        running
            .time_limit
            .and_then(Limit::finite)
            .map(|time| time.as_secs()),
        Some(20 * 60)
    );
    let held = running.resources.as_ref().unwrap();
    assert_eq!((held.cpu_count, held.cores.len()), (2, 2));
    assert_eq!(held.memory_allocated, [100]);

    let array = named("array");
    assert_eq!(array.state.base, JobBaseState::Pending);
    assert_eq!(array.array_tasks, vec![0..=9]);
    assert_eq!(array.array_max_tasks, Some(2));
    assert_eq!(array.priority, 0, "held");
    assert_eq!(array.nice, 5);
    assert_eq!(array.state_reason, StateReason::WAIT_HELD_USER);
    assert_eq!(array.partition.as_deref(), Some("debug,long"));
    assert!(array.resources.is_none());

    let other = named("held");
    assert_eq!(other.user_id, Uid(1002), "bob");
    assert_eq!(other.min_memory, Some(Memory::PerCpu(50)));
    assert_eq!(other.features.as_deref(), Some("fast"));

    let mine = slurm.jobs_of(running.user_id).await.unwrap().records;
    assert!(mine.iter().all(|job| job.user_id == running.user_id));
    assert_eq!(mine.len(), jobs.len() - 1);
    assert_eq!(
        slurm.job(running.id).await.unwrap(),
        std::slice::from_ref(running)
    );
    assert_eq!(slurm.job(JobId(999_999)).await.unwrap(), []);
}
