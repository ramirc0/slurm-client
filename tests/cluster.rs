//! Checks against the private cluster in `tests/cluster/`, where the test binary runs as the user
//! `alice`. The cluster refuses messages without a real hash, so every call here proves the hash.
//!
//! Run with `just cluster-check`.

use slurm_client::{
    Auth, Client, Config, Error, Limit, Memory, NodeBaseState, Oversubscribe, PartitionFlags,
    PartitionState,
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
