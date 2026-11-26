//! Job control against the private cluster in `tests/cluster/`, where the test binary runs as the
//! user `alice`. These tests change the cluster's jobs, so they run in a cluster of their own.
//!
//! Run with `just cluster-control-check`.

use std::time::Duration;

use slurm_client::{
    Client, Config, Error, Job, JobBaseState, JobUpdate, Limit, ReturnCode, StateReason,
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
