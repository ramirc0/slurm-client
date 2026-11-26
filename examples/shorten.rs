//! Lowers the time limit of the caller's pending jobs in one partition.

use std::error::Error;
use std::os::unix::fs::MetadataExt;
use std::time::Duration;

use slurm_client::{Client, Config, Job, JobBaseState, JobUpdate, Limit, Uid};

fn outlasts(job: &Job, limit: Duration) -> bool {
    match job.time_limit {
        Some(Limit::Finite(current)) => current > limit,
        Some(Limit::Unlimited) | None => true,
    }
}

fn shown(limit: Option<Limit<Duration>>) -> String {
    match limit {
        Some(Limit::Finite(limit)) => format!("{} min", limit.as_secs() / 60),
        Some(Limit::Unlimited) => "no limit".into(),
        None => "the partition's limit".into(),
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let mut arguments = std::env::args().skip(1);
    let (Some(minutes), Some(partition)) = (arguments.next(), arguments.next()) else {
        return Err("usage: shorten <minutes> <partition>".into());
    };
    let limit = Duration::from_secs(60 * minutes.parse::<u64>()?);
    let me = Uid(std::fs::metadata("/proc/self")?.uid());

    let slurm = Client::connect(Config::discover()?).await?;
    let shorter = JobUpdate::default().time_limit(Limit::Finite(limit));
    let mut refused = 0_u32;
    for job in slurm.jobs_of(me).await?.records {
        let waits_there = job.state.base == JobBaseState::Pending
            && job.partition.as_deref() == Some(partition.as_str());
        if !waits_there || !outlasts(&job, limit) {
            continue;
        }
        match slurm.update(job.id, &shorter).await {
            Ok(()) => println!("job {}: {} -> {minutes} min", job.id, shown(job.time_limit)),
            Err(slurm_client::Error::Slurm(code)) => {
                refused += 1;
                println!("job {}: refused: {code}", job.id);
            }
            Err(slurm_client::Error::Refused(refusals)) => {
                refused += 1;
                for refusal in refusals {
                    println!("{refusal}");
                }
            }
            Err(other) => return Err(other.into()),
        }
    }
    if refused > 0 {
        return Err(format!("the controller refused {refused} of the changes").into());
    }
    Ok(())
}
