//! Job control against the private cluster in `tests/cluster/`, where the test binary runs as the
//! user `alice`. These tests change the cluster's jobs, so they run in a cluster of their own.
//!
//! Run with `just cluster-control-check`.

use std::time::{Duration, SystemTime};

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
    assert_eq!(kept.cpus, 4);
    assert_eq!(kept.node_count, 1);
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

/// One setting of a request, and what the controller's record of the job must then show.
struct Asked<Request> {
    request: Request,
    /// Whether the value is one the controller accepts, so a refusal fails the test.
    ordinary: bool,
    kept: Box<dyn Fn(&Job) -> bool>,
}

fn asked<Request, Value: PartialEq + 'static>(
    request: Request,
    ordinary: bool,
    field: fn(&Job) -> Value,
    value: Value,
) -> Asked<Request> {
    Asked {
        request,
        ordinary,
        kept: Box::new(move |job| field(job) == value),
    }
}

const NO_VAL: u32 = 0xffff_fffe;

fn minutes(count: u32) -> Limit<Duration> {
    Limit::Finite(Duration::from_secs(u64::from(count) * 60))
}

#[tokio::test]
#[ignore = "needs the private cluster"]
async fn the_controller_keeps_each_submitted_setting_or_the_call_fails() {
    let slurm = slurm().await;
    let job = || {
        BatchJob::new("#!/bin/sh\ntrue\n")
            .name("each-setting")
            .held()
    };
    let most = (1 << 63) - 3;
    let submissions = [
        asked(job().tasks(1), true, |job| job.tasks, Some(1)),
        asked(job().tasks(4), true, |job| job.tasks, Some(4)),
        asked(
            job().tasks(NO_VAL - 1),
            false,
            |job| job.tasks,
            Some(NO_VAL - 1),
        ),
        asked(job().tasks(NO_VAL), false, |job| job.tasks, Some(NO_VAL)),
        asked(
            job().tasks(u32::MAX),
            false,
            |job| job.tasks,
            Some(u32::MAX),
        ),
        asked(job().cpus(1), true, |job| job.cpus_per_task, Some(1)),
        asked(job().cpus(4), true, |job| job.cpus_per_task, Some(4)),
        asked(
            job().cpus(0xfffd),
            false,
            |job| job.cpus_per_task,
            Some(0xfffd),
        ),
        asked(
            job().cpus(0xfffe),
            false,
            |job| job.cpus_per_task,
            Some(0xfffe),
        ),
        asked(
            job().cpus(0xffff),
            false,
            |job| job.cpus_per_task,
            Some(0xffff),
        ),
        asked(job().nodes(1), true, |job| job.max_nodes, Some(1)),
        asked(
            job().nodes(NO_VAL - 1),
            false,
            |job| job.max_nodes,
            Some(NO_VAL - 1),
        ),
        asked(
            job().nodes(NO_VAL),
            false,
            |job| job.max_nodes,
            Some(NO_VAL),
        ),
    ];
    let memory = [
        (Memory::PerNode(100), true),
        (Memory::PerCpu(100), true),
        (Memory::PerNode(most), false),
        (Memory::PerCpu(most), false),
        (Memory::PerNode(most + 1), false),
        (Memory::PerCpu(most + 1), false),
        (Memory::PerNode(1 << 63), false),
        (Memory::PerCpu(u64::MAX), false),
    ]
    .map(|(amount, ordinary)| {
        asked(
            job().memory(amount),
            ordinary,
            |job| job.min_memory,
            Some(amount),
        )
    });
    let time_limits = [
        (minutes(1), true),
        (minutes(30), true),
        (Limit::Unlimited, false),
        (minutes(NO_VAL - 1), false),
        (minutes(NO_VAL), false),
        (minutes(u32::MAX), false),
    ]
    .map(|(limit, ordinary)| {
        asked(
            job().time_limit(limit),
            ordinary,
            |job| job.time_limit,
            Some(limit),
        )
    });
    let names = ["x", "a name, with: marks", "näme"].map(|name| {
        let named = Some(name.to_owned());
        asked(job().name(name), true, |job| job.name.clone(), named)
    });
    let every = submissions
        .into_iter()
        .chain(memory)
        .chain(time_limits)
        .chain(names);
    for Asked {
        request,
        ordinary,
        kept,
    } in every
    {
        match slurm.submit(&request).await {
            Ok(submitted) => {
                let job = &slurm.job(submitted).await.unwrap()[0];
                assert!(kept(job), "{request:?} became {job:?}");
                slurm.cancel(submitted).await.unwrap();
            }
            Err(refusal) => assert!(!ordinary, "{request:?}: {refusal}"),
        }
    }
}

#[tokio::test]
#[ignore = "needs the private cluster"]
async fn the_controller_keeps_each_changed_setting_or_the_call_fails() {
    let slurm = slurm().await;
    let job = BatchJob::new("#!/bin/sh\ntrue\n")
        .name("each-change")
        .time_limit(minutes(20))
        .held();
    let submitted = slurm.submit(&job).await.unwrap();
    let change = JobUpdate::default;
    let later = SystemTime::UNIX_EPOCH + Duration::from_secs(2_208_988_801);
    let changes = [
        asked(
            change().name("changed"),
            true,
            |job| job.name.clone(),
            Some("changed".to_owned()),
        ),
        asked(
            change().comment("a, b"),
            true,
            |job| job.comment.clone(),
            Some("a, b".to_owned()),
        ),
        asked(
            change().partition("long"),
            true,
            |job| job.partition.clone(),
            Some("long".to_owned()),
        ),
        asked(
            change().account("lab"),
            true,
            |job| job.account.clone(),
            Some("lab".to_owned()),
        ),
        asked(
            change().qos("normal"),
            true,
            |job| job.qos.clone(),
            Some("normal".to_owned()),
        ),
        asked(
            change().time_limit(minutes(5)),
            true,
            |job| job.time_limit,
            Some(minutes(5)),
        ),
        asked(
            change().time_limit(minutes(NO_VAL - 1)),
            false,
            |job| job.time_limit,
            Some(minutes(NO_VAL - 1)),
        ),
        asked(
            change().time_limit(minutes(NO_VAL)),
            false,
            |job| job.time_limit,
            Some(minutes(NO_VAL)),
        ),
        asked(
            change().begin(later),
            true,
            |job| job.start_time,
            Some(later),
        ),
        asked(
            change().begin(SystemTime::UNIX_EPOCH),
            false,
            |job| job.start_time,
            Some(SystemTime::UNIX_EPOCH),
        ),
        asked(change().nice(7), true, |job| job.nice, 7),
        asked(
            change().nice(i32::MAX - 2),
            false,
            |job| job.nice,
            i64::from(i32::MAX - 2),
        ),
        asked(
            change().nice(i32::MAX - 1),
            false,
            |job| job.nice,
            i64::from(i32::MAX - 1),
        ),
        asked(
            change().nice(i32::MAX),
            false,
            |job| job.nice,
            i64::from(i32::MAX),
        ),
        asked(
            change().nice(i32::MIN),
            false,
            |job| job.nice,
            i64::from(i32::MIN),
        ),
        asked(change().priority(0), true, |job| job.priority, 0),
        asked(
            change().priority(NO_VAL - 1),
            false,
            |job| job.priority,
            NO_VAL - 1,
        ),
        asked(change().priority(NO_VAL), false, |job| job.priority, NO_VAL),
        asked(
            change().priority(u32::MAX),
            false,
            |job| job.priority,
            u32::MAX,
        ),
    ];
    for Asked {
        request,
        ordinary,
        kept,
    } in changes
    {
        match slurm.update(submitted, &request).await {
            Ok(()) => {
                let job = &slurm.job(submitted).await.unwrap()[0];
                assert!(kept(job), "{request:?} became {job:?}");
            }
            Err(refusal) => assert!(!ordinary, "{request:?}: {refusal}"),
        }
    }
    slurm.cancel(submitted).await.unwrap();
}
