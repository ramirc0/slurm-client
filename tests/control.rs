//! Job control against the private cluster in `tests/cluster/`, where the test binary runs as the
//! user `alice`. These tests change the cluster's jobs, so they run in a cluster of their own.
//!
//! Run with `just cluster-control-check`.

use std::time::Duration;

use slurm_client::{
    BatchJob, Client, Config, Error, Job, JobBaseState, JobUpdate, Limit, Memory, ReturnCode,
    StateReason,
};

const SIGCONT: u16 = 18;

async fn slurm() -> Client {
    Client::connect(Config::discover().unwrap()).await.unwrap()
}

/// The one record of the job named `name`, as the controller holds it now.
async fn named(slurm: &Client, name: &str) -> Job {
    let jobs = slurm.jobs().await.unwrap().records;
    jobs.into_iter()
        .find(|job| job.name.as_deref() == Some(name))
        .unwrap_or_else(|| panic!("no job named {name}"))
}

#[tokio::test]
#[ignore = "needs the private cluster"]
async fn alice_controls_her_own_jobs() {
    let slurm = slurm().await;

    let waiting = named(&slurm, "waiting").await;
    assert!(waiting.priority > 0);
    slurm.hold(waiting.id).await.unwrap();
    let held = named(&slurm, "waiting").await;
    assert_eq!(held.priority, 0);
    assert_eq!(held.state_reason, StateReason::WAIT_HELD_USER);
    slurm.release(waiting.id).await.unwrap();
    assert!(named(&slurm, "waiting").await.priority > 0);

    let changes = JobUpdate::default()
        .name("renamed")
        .nice(9)
        .time_limit(Limit::Finite(Duration::from_secs(600)))
        .comment("moved");
    slurm.update(waiting.id, &changes).await.unwrap();
    let renamed = named(&slurm, "renamed").await;
    assert_eq!(renamed.id, waiting.id);
    assert_eq!(renamed.nice, 9);
    assert_eq!(
        renamed.time_limit,
        Some(Limit::Finite(Duration::from_secs(600)))
    );
    assert_eq!(renamed.comment.as_deref(), Some("moved"));

    // An owner may shorten a job and may not raise its priority.
    let raised = JobUpdate::default().priority(1_000_000);
    assert!(matches!(
        slurm.update(waiting.id, &raised).await,
        Err(Error::Slurm(ReturnCode::ESLURM_ACCESS_DENIED))
    ));

    let array = named(&slurm, "array").await;
    slurm
        .update(array.id, &JobUpdate::default().nice(6))
        .await
        .unwrap();
    assert_eq!(named(&slurm, "array").await.nice, 6);

    let pinned = named(&slurm, "pinned").await;
    slurm.cancel(pinned.id).await.unwrap();
    assert_eq!(
        named(&slurm, "pinned").await.state.base,
        JobBaseState::Cancelled
    );

    let running = named(&slurm, "running").await;
    slurm.signal(running.id, SIGCONT).await.unwrap();
    assert!(matches!(
        slurm.suspend(running.id).await,
        Err(Error::Slurm(ReturnCode::ESLURM_ACCESS_DENIED))
    ));
    assert!(matches!(
        slurm.resume(running.id).await,
        Err(Error::Slurm(ReturnCode::ESLURM_ACCESS_DENIED))
    ));
    assert_eq!(running.restart_count, 0);
    slurm.requeue(running.id).await.unwrap();
    assert_eq!(named(&slurm, "running").await.restart_count, 1);
}

#[tokio::test]
#[ignore = "needs the private cluster"]
async fn the_controller_refuses_alice_bobs_job() {
    let slurm = slurm().await;
    let bobs = named(&slurm, "held").await;
    // The controller answers an update of another user's job with "Invalid user id".
    let denied = ReturnCode::ESLURM_ACCESS_DENIED;
    let not_the_owner = ReturnCode::ESLURM_USER_ID_MISSING;
    let renamed = JobUpdate::default().name("mine");
    let calls = [
        (slurm.cancel(bobs.id).await, denied),
        (slurm.requeue(bobs.id).await, denied),
        (slurm.release(bobs.id).await, not_the_owner),
        (slurm.update(bobs.id, &renamed).await, not_the_owner),
    ];
    for (answer, expected) in calls {
        assert!(
            matches!(answer, Err(Error::Slurm(code)) if code == expected),
            "{answer:?}, not {expected}"
        );
    }
    assert_eq!(named(&slurm, "held").await, bobs);
}

#[tokio::test]
#[ignore = "needs the private cluster"]
async fn a_submitted_job_runs_its_script_with_its_arguments() {
    let slurm = slurm().await;
    let job = BatchJob::new("#!/bin/sh\necho \"$@\" \"$GREETING\" \"$PWD\"\n")
        .arguments(["first", "second"])
        .environment([("PATH", "/usr/bin:/bin"), ("GREETING", "hello")])
        .work_dir("/tmp")
        .output("submitted-%j.out")
        .memory(Memory::PerNode(50))
        // A short job starts in the gap ahead of the jobs that wait for the whole node.
        .time_limit(Limit::Finite(Duration::from_secs(60)));
    let submitted = slurm.submit(&job).await.unwrap();

    let mut state = JobBaseState::Pending;
    for _ in 0..240 {
        state = slurm.job(submitted).await.unwrap()[0].state.base;
        if !matches!(state, JobBaseState::Pending | JobBaseState::Running) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert_eq!(state, JobBaseState::Completed);
    let output = std::fs::read_to_string(format!("/tmp/submitted-{submitted}.out")).unwrap();
    assert_eq!(output, "first second hello /tmp\n");
}

#[tokio::test]
#[ignore = "needs the private cluster"]
async fn the_controller_keeps_what_a_submission_asks_for() {
    let slurm = slurm().await;
    let job = BatchJob::new("#!/bin/sh\ntrue\n")
        .name("asked")
        .partition("long")
        .account("lab")
        .qos("normal")
        .tasks(2)
        .cpus(2)
        .nodes(1)
        .memory(Memory::PerCpu(100))
        .time_limit(Limit::Finite(Duration::from_secs(600)))
        .work_dir("/home/alice")
        .output("asked-%j.out")
        .error("/tmp/asked-%j.err")
        .held();
    let submitted = slurm.submit(&job).await.unwrap();

    let kept = &slurm.job(submitted).await.unwrap()[0];
    // The request names no user, and the controller takes alice from its credential.
    assert_eq!(kept.user_id, named(&slurm, "array").await.user_id);
    assert_eq!(kept.name.as_deref(), Some("asked"));
    assert_eq!(kept.partition.as_deref(), Some("long"));
    assert_eq!(kept.account.as_deref(), Some("lab"));
    assert_eq!(kept.qos.as_deref(), Some("normal"));
    assert_eq!(kept.tasks, Some(2));
    assert_eq!(kept.cpus_per_task, Some(2));
    assert_eq!(kept.cpus, 4);
    assert_eq!(kept.node_count, 1);
    assert_eq!(kept.min_memory, Some(Memory::PerCpu(100)));
    assert_eq!(
        kept.time_limit,
        Some(Limit::Finite(Duration::from_secs(600)))
    );
    assert_eq!(kept.work_dir.as_deref(), Some("/home/alice"));
    assert_eq!(kept.std_out.as_deref(), Some("/home/alice/asked-%j.out"));
    assert_eq!(kept.std_err.as_deref(), Some("/tmp/asked-%j.err"));
    assert_eq!(kept.state_reason, StateReason::WAIT_HELD_USER);
    slurm.cancel(submitted).await.unwrap();

    let nowhere = BatchJob::new("#!/bin/sh\ntrue\n").partition("nowhere");
    assert!(matches!(
        slurm.submit(&nowhere).await,
        Err(Error::Slurm(ReturnCode::ESLURM_INVALID_PARTITION_NAME))
    ));
}
