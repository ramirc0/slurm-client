//! Submits a script as a batch job, waits for it to end and exits as the job did.

use std::error::Error;
use std::time::Duration;

use slurm_client::{
    BatchJob, Client, Config, ExitCode, JobBaseState, JobId, JobQuery, JobRecord, JobState,
    JobStateFlags, Limit, Memory,
};

const PACE: Duration = Duration::from_secs(5);
const SLURMDBD_TRIES: u32 = 24;

fn still_going(state: JobState) -> bool {
    let unfinished = matches!(
        state.base,
        JobBaseState::Pending | JobBaseState::Running | JobBaseState::Suspended
    );
    unfinished || state.flags.contains(JobStateFlags::COMPLETING)
}

async fn leave_the_queue(slurm: &Client, id: JobId) -> Result<(), slurm_client::Error> {
    let mut shown = None;
    loop {
        let Some(job) = slurm.job(id).await?.into_iter().next() else {
            return Ok(());
        };
        if !still_going(job.state) {
            return Ok(());
        }
        if shown != Some(job.state.base) {
            shown = Some(job.state.base);
            match job.state.base {
                JobBaseState::Pending => println!("job {id} waits: {}", job.state_reason),
                state => println!("job {id} is {state:?} on {}", job.nodes),
            }
        }
        tokio::time::sleep(PACE).await;
    }
}

async fn final_record(slurm: &Client, id: JobId) -> Result<JobRecord, Box<dyn Error>> {
    let mut accounting = slurm.accounting().await?;
    let query = JobQuery::by_id([id]).without_steps();
    for _ in 0..SLURMDBD_TRIES {
        let records = accounting.jobs(&query).await?;
        if let Some(ended) = records.into_iter().find(|job| job.end_time.is_some()) {
            return Ok(ended);
        }
        tokio::time::sleep(PACE).await;
    }
    Err(format!("slurmdbd has no end for job {id}").into())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<std::process::ExitCode, Box<dyn Error>> {
    let mut arguments = std::env::args().skip(1);
    let (Some(path), Some(minutes), Some(mebibytes)) =
        (arguments.next(), arguments.next(), arguments.next())
    else {
        return Err("usage: submit_and_wait <script> <minutes> <mebibytes>".into());
    };
    let script = std::fs::read_to_string(&path)?;
    let limit = Duration::from_secs(60 * minutes.parse::<u64>()?);

    let slurm = Client::connect(Config::discover()?).await?;
    let job = BatchJob::new(script)
        .name(path)
        .time_limit(Limit::Finite(limit))
        .memory(Memory::PerNode(mebibytes.parse()?));
    let id = slurm.submit(&job).await?;
    println!("job {id} submitted");

    leave_the_queue(&slurm, id).await?;
    let record = final_record(&slurm, id).await?;
    println!(
        "job {id} ended {:?} after {} s with {:?}",
        record.state.base,
        record.elapsed.as_secs(),
        record.exit_code,
    );

    Ok(match (record.state.base, record.exit_code) {
        (JobBaseState::Completed, _) => std::process::ExitCode::SUCCESS,
        (_, ExitCode::Exited(status)) if status != 0 => status.into(),
        _ => std::process::ExitCode::FAILURE,
    })
}
