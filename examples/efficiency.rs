//! Compares the CPU time and memory that finished jobs used with what they held.

use std::error::Error;

use slurm_client::{Client, Config, JobId, JobQuery, JobRecord, Tres, TresError, TresKind};

const MEBIBYTE: u64 = 1 << 20;

fn count(list: Option<&Tres>, kinds: &[TresKind], resource: &str) -> Result<u64, TresError> {
    match list {
        Some(list) => Ok(list.named(kinds).count_of(resource)?.unwrap_or(0)),
        None => Ok(0),
    }
}

fn peak_memory(job: &JobRecord, kinds: &[TresKind]) -> Result<u64, TresError> {
    let mut peak = 0;
    for step in &job.steps {
        peak = peak.max(count(step.usage.tres_in.total.as_ref(), kinds, "mem")?);
    }
    Ok(peak)
}

fn report(job: &JobRecord, kinds: &[TresKind]) -> Result<(), Box<dyn Error>> {
    println!(
        "job {} {} {:?}",
        job.id,
        job.name.as_deref().unwrap_or(""),
        job.state.base
    );
    if job.end_time.is_none() {
        println!("  has not ended");
        return Ok(());
    }

    let cores = u32::try_from(count(job.tres_alloc.as_ref(), kinds, "cpu")?)?;
    let held = job.elapsed * cores;
    println!("  cores   {cores} for {} s", job.elapsed.as_secs());
    if held.is_zero() {
        println!("  CPU     held no core time");
    } else {
        println!(
            "  CPU     {} s of {} core-seconds, {:.1}%",
            job.total_cpu.as_secs(),
            held.as_secs(),
            100.0 * job.total_cpu.div_duration_f64(held),
        );
    }

    let held = count(job.tres_alloc.as_ref(), kinds, "mem")?;
    let used = peak_memory(job, kinds)? / MEBIBYTE;
    if used == 0 || held == 0 {
        println!("  memory  held {held} MiB, and no usage is recorded");
    } else {
        println!("  memory  {used} MiB of {held} MiB, {}%", 100 * used / held);
    }
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let ids = std::env::args()
        .skip(1)
        .map(|argument| argument.parse().map(JobId))
        .collect::<Result<Vec<_>, _>>()?;
    if ids.is_empty() {
        return Err("usage: efficiency <job>...".into());
    }

    let slurm = Client::connect(Config::discover()?).await?;
    let mut accounting = slurm.accounting().await?;
    let kinds = accounting.tres().await?;
    for job in accounting.jobs(&JobQuery::by_id(ids)).await? {
        report(&job, &kinds)?;
    }
    Ok(())
}
