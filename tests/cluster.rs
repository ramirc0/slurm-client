//! Checks against the private cluster in `tests/cluster/`, where the test binary runs as the user
//! `alice`. The cluster refuses messages without a real hash, so every call here proves the hash.
//!
//! Run with `just cluster-check`.

use std::time::{Duration, SystemTime};

use slurm_client::{
    Auth, Client, Config, Error, ExitCode, JobBaseState, JobId, JobQuery, JobRecordFlags, Limit,
    MailFlags, Memory, MessageType, NodeBaseState, Oversubscribe, PartitionFlags, PartitionState,
    Priority, Protocol, RawShares, ReservationFlags, StateReason, Statistics, StepId, Uid,
};

async fn slurm() -> Client {
    Client::connect(Config::discover().unwrap()).await.unwrap()
}

/// The release each anchor's cluster image is built from.
fn release(protocol: Protocol) -> &'static str {
    if protocol >= Protocol::V25_11 {
        "25.11.9"
    } else {
        "23.11.4"
    }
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
    // 25.11 also reports how the scheduler last fared in the partition.
    let scheduling = PartitionFlags::SCHEDULE_FAILED | PartitionFlags::SCHEDULE_CLEARED;
    assert_eq!(debug.flags - scheduling, PartitionFlags::DEFAULT);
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
    let slurm = slurm().await;
    let nodes = slurm.nodes().await.unwrap().records;
    let [node] = nodes.as_slice() else {
        panic!("expected one node, got {nodes:?}");
    };
    assert_eq!(node.name, "cluster");
    assert_eq!((node.cpus, node.real_memory), (4, 4000));
    assert_eq!(node.version.as_deref(), Some(release(slurm.protocol())));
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
    assert_eq!(running.licenses.as_deref(), Some("matlab:1"));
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

#[tokio::test]
#[ignore = "needs the private cluster"]
async fn the_license_is_held_by_the_running_job() {
    let licenses = slurm().await.licenses().await.unwrap().records;
    let [matlab] = licenses.as_slice() else {
        panic!("expected one license, got {licenses:?}");
    };
    assert_eq!(matlab.name, "matlab");
    assert_eq!((matlab.total, matlab.in_use, matlab.available), (4, 1, 3));
    assert!(!matlab.remote);
}

#[tokio::test]
#[ignore = "needs the private cluster"]
async fn the_reservation_is_as_created() {
    let reservations = slurm().await.reservations().await.unwrap().records;
    let [maint] = reservations.as_slice() else {
        panic!("expected one reservation, got {reservations:?}");
    };
    assert_eq!(maint.name, "maint");
    assert_eq!(maint.users, ["alice", "bob"]);
    assert_eq!(
        maint.flags,
        ReservationFlags::MAINT
            | ReservationFlags::IGNORE_JOBS
            | ReservationFlags::SPEC_NODES
            | ReservationFlags::PURGE_COMP
    );
    assert_eq!(maint.nodes.expand().unwrap(), ["cluster"]);
    assert_eq!(maint.node_indices, [0]);
    assert_eq!(maint.licenses.as_deref(), Some("matlab:2"));
    assert_eq!(maint.comment.as_deref(), Some("power work"));
    assert_eq!(maint.purge_after, Some(Duration::from_mins(10)));
    assert_eq!(
        maint.tres.as_ref().unwrap().count_of("cpu").unwrap(),
        Some(4)
    );
    let length = maint
        .end_time
        .unwrap()
        .duration_since(maint.start_time.unwrap())
        .unwrap();
    assert_eq!(length, Duration::from_hours(2));
}

#[tokio::test]
#[ignore = "needs the private cluster"]
async fn the_running_job_has_a_batch_step_and_an_srun_step() {
    let slurm = slurm().await;
    let steps = slurm.steps().await.unwrap().records;
    let [batch, nap] = steps.as_slice() else {
        panic!("expected two steps, got {steps:?}");
    };
    assert_eq!(batch.id, StepId::Batch);
    assert_eq!(batch.name.as_deref(), Some("batch"));
    assert_eq!(nap.id, StepId::Number(0));
    assert_eq!(nap.job_id, batch.job_id);
    assert_eq!(nap.name.as_deref(), Some("nap"));
    assert_eq!(nap.user_id, Uid(1001), "alice");
    assert_eq!((nap.cpus, nap.tasks), (2, 1));
    assert_eq!(nap.state.base, JobBaseState::Running);
    assert_eq!(nap.time_limit, Some(Limit::Unlimited));
    assert_eq!(nap.nodes.expand().unwrap(), ["cluster"]);
    assert_eq!(nap.srun_host.as_deref(), Some("cluster"));
    assert_eq!(
        nap.submit_line.as_deref(),
        Some("srun --job-name=nap sleep 3600")
    );
    assert_eq!(
        nap.tres_alloc.as_ref().unwrap().count_of("mem").unwrap(),
        Some(100)
    );
    assert_eq!(
        nap.tres_per_task.as_ref().unwrap().count_of("cpu").unwrap(),
        Some(2)
    );
}

#[tokio::test]
#[ignore = "needs the private cluster"]
async fn waiting_jobs_have_weighed_and_pinned_priorities() {
    let priorities = slurm().await.priorities().await.unwrap();
    let [waiting, pinned] = priorities.as_slice() else {
        panic!("expected two priorities, got {priorities:?}");
    };
    assert_eq!(waiting.user_id, Uid(1001), "alice");
    assert_eq!(waiting.account.as_deref(), Some("lab"));
    assert_eq!(waiting.partition.as_deref(), Some("debug"));
    let Priority::Weighed(factors) = &waiting.priority else {
        panic!("expected factors, got {waiting:?}");
    };
    assert_eq!(factors.nice, 3);
    assert!(factors.fair_share > 0.0 && factors.fair_share <= 10_000.0);
    assert!(factors.job_size > 0.0 && factors.job_size <= 100.0);
    let cpu = &factors.tres[0];
    assert_eq!((cpu.name.as_str(), cpu.weight), ("cpu", 50.0));
    assert_eq!(pinned.priority, Priority::Fixed(77.0));
}

#[tokio::test]
#[ignore = "needs the private cluster"]
async fn shares_follow_the_account_tree() {
    let shares = slurm().await.shares().await.unwrap();
    let names: Vec<(&str, bool)> = shares
        .associations
        .iter()
        .map(|association| (association.name.as_str(), association.is_user))
        .collect();
    assert_eq!(
        names,
        [
            ("root", false),
            ("root", true),
            ("lab", false),
            ("alice", true),
            ("bob", true)
        ]
    );
    let alice = &shares.associations[3];
    assert_eq!(alice.parent.as_deref(), Some("lab"));
    assert_eq!(alice.raw_shares, Some(RawShares::Count(1)));
    assert_eq!(alice.normalized_shares, Some(0.5));
    assert_eq!(alice.tres[0].name, "cpu");
    assert_eq!(alice.tres[0].group_minutes, Some(Limit::Unlimited));
    assert_eq!(shares.associations[0].raw_shares, None);
}

#[tokio::test]
#[ignore = "needs the private cluster"]
async fn statistics_count_the_jobs_and_this_call() {
    let slurm = slurm().await;
    let before = slurm.statistics().await.unwrap();
    let after = slurm.statistics().await.unwrap();
    assert!(before.jobs_submitted >= 5);
    assert!(before.jobs_started >= 1);
    assert!(before.scheduler.cycles >= 1);
    assert!(before.since.is_some() && before.since <= before.taken);
    let calls = |statistics: &Statistics| {
        statistics
            .rpcs_by_type
            .iter()
            .find(|rpc| rpc.message == MessageType::REQUEST_STATS_INFO)
            .map_or(0, |rpc| rpc.count)
    };
    assert_eq!(calls(&after), calls(&before) + 1);
    assert!(
        after
            .rpcs_by_user
            .iter()
            .any(|caller| caller.user == Uid(1001))
    );
}

#[tokio::test]
#[ignore = "needs the private cluster"]
async fn the_configuration_is_slurm_conf() {
    let slurm = slurm().await;
    let configuration = slurm.configuration().await.unwrap();
    assert_eq!(configuration.cluster_name.as_deref(), Some("test"));
    assert_eq!(
        configuration.version.as_deref(),
        Some(release(slurm.protocol()))
    );
    assert_eq!(configuration.controller_hosts, ["cluster"]);
    assert_eq!(configuration.slurmctld_port, 6817);
    assert_eq!(configuration.auth_type.as_deref(), Some("auth/munge"));
    assert_eq!(
        configuration.communication_parameters.as_deref(),
        Some("block_zero_hash")
    );
    assert_eq!(configuration.licenses.as_deref(), Some("matlab:4"));
    assert_eq!(configuration.priority_weight_fair_share, 10_000);
    assert_eq!(configuration.return_to_service, 2);
    assert_eq!(configuration.kill_wait, Duration::from_secs(30));
    assert_eq!(configuration.suspend_time, Some(Limit::Unlimited));
    assert_eq!(configuration.default_memory, None);
    assert_eq!(configuration.srun_port_range, None);
    assert!(configuration.boot_time.is_some());
    assert!(configuration.next_job_id >= 6);
}

#[tokio::test]
#[ignore = "needs the private cluster"]
async fn slurmdbd_lists_the_trackable_resources() {
    let slurm = slurm().await;
    let mut accounting = slurm.accounting().await.unwrap();
    let resources = accounting.tres().await.unwrap();
    let named: Vec<(u32, &str)> = resources
        .iter()
        .take(4)
        .map(|resource| (resource.id, resource.kind.as_str()))
        .collect();
    assert_eq!(named, [(1, "cpu"), (2, "mem"), (3, "energy"), (4, "node")]);
    let disk = resources.iter().find(|resource| resource.kind == "fs");
    assert_eq!(disk.unwrap().name.as_deref(), Some("disk"));
    // The connection serves a second request.
    assert_eq!(accounting.tres().await.unwrap(), resources);
}

#[tokio::test]
#[ignore = "needs the private cluster"]
async fn a_client_without_slurmdbd_addresses_has_no_accounting() {
    let mut config = Config::discover().unwrap();
    assert_eq!(config.accounting, ["cluster:6819"]);
    assert_eq!(config.cluster.as_deref(), Some("test"));
    config.accounting.clear();
    let slurm = Client::connect(config).await.unwrap();
    assert!(matches!(slurm.accounting().await, Err(Error::NoAccounting)));
}

#[tokio::test]
#[ignore = "needs the private cluster"]
async fn slurmdbd_holds_the_jobs_and_their_steps() {
    let slurm = slurm().await;
    let mut accounting = slurm.accounting().await.unwrap();
    let ever = JobQuery::since(SystemTime::UNIX_EPOCH);
    let jobs = accounting.jobs(&ever).await.unwrap();
    // The held jobs never became eligible, so no window holds them.
    let names: Vec<&str> = jobs.iter().filter_map(|job| job.name.as_deref()).collect();
    assert_eq!(
        names,
        ["running", "waiting", "pinned", "finished", "doomed"]
    );

    let finished = &jobs[3];
    assert_eq!(finished.state.base, JobBaseState::Completed);
    assert_eq!(finished.exit_code, ExitCode::Exited(0));
    assert_eq!(finished.user_id, Uid(1001), "alice");
    assert_eq!(finished.account.as_deref(), Some("lab"));
    assert_eq!(finished.cluster.as_deref(), Some("test"));
    assert_eq!(finished.nodes.expand().unwrap(), ["cluster"]);
    assert_eq!(finished.required_memory, Some(Memory::PerNode(50)));
    assert!(finished.flags.contains(JobRecordFlags::START_RECEIVED));
    assert!(finished.start_time.is_some() && finished.start_time <= finished.end_time);
    assert_eq!(finished.cancelled_by, None);
    let held = finished.tres_alloc.as_ref().unwrap();
    assert_eq!(held.count_of("1").unwrap(), Some(1), "CPUs");
    assert_eq!(held.count_of("2").unwrap(), Some(50), "memory");
    let kinds = accounting.tres().await.unwrap();
    let by_name = held.named(&kinds);
    assert_eq!(by_name.count_of("cpu").unwrap(), Some(1));
    assert_eq!(by_name.count_of("billing").unwrap(), Some(1));
    assert_eq!(by_name.count_of("energy").unwrap(), None, "not measured");
    let [batch, quick] = finished.steps.as_slice() else {
        panic!("expected two steps, got {:?}", finished.steps);
    };
    assert_eq!(
        (batch.id, batch.name.as_deref()),
        (StepId::Batch, Some("batch"))
    );
    assert_eq!(
        (quick.id, quick.name.as_deref()),
        (StepId::Number(0), Some("quick"))
    );
    assert_eq!(quick.job_id, finished.id);
    assert_eq!(quick.state.base, JobBaseState::Completed);
    assert_eq!(quick.exit_code, ExitCode::Exited(0));
    assert_eq!((quick.node_count, quick.tasks), (1, 1));
    assert_eq!(
        quick.submit_line.as_deref(),
        Some("srun --job-name=quick true")
    );

    let doomed = &jobs[4];
    assert_eq!(doomed.state.base, JobBaseState::Cancelled);
    assert_eq!(doomed.cancelled_by, Some(Uid(1001)), "alice");
    assert!(doomed.steps.is_empty() && doomed.tres_alloc.is_none());
    assert_eq!(jobs[0].steps.len(), 2, "the running job");
    assert_eq!(jobs[0].end_time, None);

    let bare = JobQuery::by_id([finished.id]).without_steps();
    let [alone] = accounting.jobs(&bare).await.unwrap().try_into().unwrap();
    assert_eq!((alone.id, alone.steps.len()), (finished.id, 0));

    // A query by number reaches a job that no window holds.
    let bobs = accounting.jobs(&JobQuery::by_id([JobId(3)])).await.unwrap();
    assert_eq!(bobs[0].name.as_deref(), Some("held"));
    assert_eq!(bobs[0].user_id, Uid(1002), "bob");
    let of_bob = accounting
        .jobs(&ever.clone().user(Uid(1002)))
        .await
        .unwrap();
    assert_eq!(of_bob, []);
    let elsewhere = ever.clone().account("lab").partition("long");
    assert_eq!(accounting.jobs(&elsewhere).await.unwrap(), []);
    let in_debug = ever.clone().account("lab").partition("debug");
    assert_eq!(accounting.jobs(&in_debug).await.unwrap().len(), 5);

    // The end of a window is exclusive.
    let before = ever.until(finished.eligible_time.unwrap());
    let earlier = accounting.jobs(&before).await.unwrap();
    assert!(earlier.iter().any(|job| job.id == jobs[0].id));
    assert!(earlier.iter().all(|job| job.id != finished.id));
}

#[tokio::test]
#[ignore = "needs the private cluster"]
async fn associations_follow_the_account_tree_with_their_limits() {
    let slurm = slurm().await;
    let associations = slurm
        .accounting()
        .await
        .unwrap()
        .associations()
        .await
        .unwrap();
    let named: Vec<(Option<&str>, Option<&str>)> = associations
        .iter()
        .map(|association| (association.account.as_deref(), association.user.as_deref()))
        .collect();
    assert_eq!(
        named,
        [
            (Some("root"), None),
            (Some("root"), Some("root")),
            (Some("lab"), None),
            (Some("lab"), Some("alice")),
            (Some("lab"), Some("bob")),
        ]
    );
    assert!(
        associations
            .iter()
            .all(|a| a.cluster.as_deref() == Some("test"))
    );

    let [root, _, lab, alice, bob] = associations.as_slice() else {
        unreachable!("five associations");
    };
    assert_eq!(lab.parent_account.as_deref(), Some("root"));
    assert_eq!(lab.parent_id, Some(root.id));
    assert_eq!(
        lab.group_tres.as_ref().unwrap().count_of("1").unwrap(),
        Some(8)
    );
    assert_eq!(lab.group_jobs, Some(Limit::Finite(6)));
    let a_day = Some(Limit::Finite(Duration::from_hours(24)));
    assert_eq!(lab.max_wall_per_job, a_day);
    assert_eq!(root.group_jobs, Some(Limit::Unlimited));
    assert_eq!(root.max_wall_per_job, Some(Limit::Unlimited));

    assert_eq!(alice.parent_id, Some(lab.id));
    assert_eq!(alice.lineage.as_deref(), Some("/lab/0-alice/"));
    assert!(alice.is_default && !lab.is_default);
    assert_eq!(alice.raw_shares, Some(RawShares::Count(1)));
    assert_eq!(alice.max_jobs, Some(Limit::Finite(4)));
    assert_eq!(
        alice
            .max_tres_per_job
            .as_ref()
            .unwrap()
            .count_of("1")
            .unwrap(),
        Some(4)
    );
    assert_eq!(alice.qos_ids, [1]);
    // A user inherits the account's per-job limits and not its group limits.
    assert_eq!(bob.max_wall_per_job, a_day);
    assert_eq!(bob.max_jobs, Some(Limit::Unlimited));
    assert_eq!(bob.group_jobs, Some(Limit::Unlimited));
    assert_eq!(bob.max_tres_per_job, None);
}
