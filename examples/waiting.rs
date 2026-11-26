//! Explains why a pending job waits: its reason, priority, rank, expected start and fair share.

use std::error::Error;
use std::time::SystemTime;

use slurm_client::{Client, Config, Job, JobBaseState, JobId, Priority, PriorityFactors};

fn partitions(job: &Job) -> Vec<&str> {
    job.partition.as_deref().unwrap_or("").split(',').collect()
}

fn competes(other: &Job, job: &Job) -> bool {
    other.state.base == JobBaseState::Pending
        && other.priority > 0
        && partitions(other)
            .iter()
            .any(|name| partitions(job).contains(name))
}

fn print_factors(factors: &PriorityFactors) {
    println!("  age        {:>10.0}", factors.age);
    println!("  fair share {:>10.0}", factors.fair_share);
    println!("  job size   {:>10.0}", factors.job_size);
    println!("  partition  {:>10.0}", factors.partition);
    println!("  QOS        {:>10.0}", factors.qos);
    println!("  association{:>10.0}", factors.association);
    println!("  site       {:>10}", factors.site);
    println!("  nice       {:>10}", -factors.nice);
    for tres in factors.tres.iter().filter(|tres| tres.weight > 0.0) {
        println!("  {:<11}{:>10.0}", tres.name, tres.priority);
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let Some(argument) = std::env::args().nth(1) else {
        return Err("usage: waiting <job>".into());
    };
    let id = JobId(argument.parse()?);

    let slurm = Client::connect(Config::discover()?).await?;
    let Some(job) = slurm.job(id).await?.into_iter().next() else {
        println!("the controller no longer knows job {id}");
        return Ok(());
    };
    if job.state.base != JobBaseState::Pending {
        println!("job {id} does not wait: it is {:?}", job.state.base);
        return Ok(());
    }
    println!(
        "job {id} waits in {}: {}",
        job.partition.as_deref().unwrap_or("?"),
        job.state_reason,
    );

    if job.priority == 0 {
        println!("it is held, so it has no priority and no rank");
        return Ok(());
    }
    println!("priority {}", job.priority);
    for record in slurm.priorities().await? {
        if record.job_id != id {
            continue;
        }
        match record.priority {
            Priority::Fixed(_) => println!("  set by an administrator"),
            Priority::Weighed(factors) => {
                println!("  in {}:", record.partition.as_deref().unwrap_or("?"));
                print_factors(&factors);
            }
        }
    }

    let queue = slurm.jobs().await?.records;
    let rivals = queue.iter().filter(|other| competes(other, &job));
    let (ahead, total) = rivals.fold((0, 0), |(ahead, total), other| {
        (ahead + u32::from(other.priority > job.priority), total + 1)
    });
    println!("rank {} of {total} pending jobs there", ahead + 1);

    match job
        .start_time
        .map(|start| start.duration_since(SystemTime::now()))
    {
        Some(Ok(wait)) => println!("expected to start in {} min", wait.as_secs() / 60),
        _ => println!("the scheduler has planned no start for it"),
    }

    let shares = slurm.shares().await?;
    let standing = shares
        .associations
        .iter()
        .find(|association| association.id == job.association_id);
    if let Some(standing) = standing {
        println!(
            "fair share {:.3}, from {:.1}% of the usage against {:.1}% of the shares",
            standing.fair_share.unwrap_or(0.0),
            100.0 * standing.effective_usage.unwrap_or(0.0),
            100.0 * standing.normalized_shares.unwrap_or(0.0),
        );
    }
    Ok(())
}
