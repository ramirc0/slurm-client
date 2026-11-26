//! Writes queue and scheduler metrics to a file for Prometheus, again after every pause.

use std::collections::BTreeMap;
use std::error::Error;
use std::fmt::Write;
use std::path::Path;
use std::time::Duration;

use slurm_client::{Client, Config};

async fn sample(slurm: &Client) -> Result<String, Box<dyn Error>> {
    let mut text = String::from("slurm_up 1\n");

    let mut jobs_in = BTreeMap::<String, u32>::new();
    let mut cores_in = BTreeMap::<String, u32>::new();
    for job in slurm.jobs().await?.records {
        let state = format!("{:?}", job.state.base).to_lowercase();
        *jobs_in.entry(state.clone()).or_default() += 1;
        *cores_in.entry(state).or_default() += job.cpus;
    }
    for (state, jobs) in jobs_in {
        writeln!(text, "slurm_jobs{{state=\"{state}\"}} {jobs}")?;
    }
    for (state, cores) in cores_in {
        writeln!(text, "slurm_job_cores{{state=\"{state}\"}} {cores}")?;
    }

    let controller = slurm.statistics().await?;
    let scheduler = &controller.scheduler;
    let backfill = &controller.backfill;
    writeln!(text, "slurm_server_threads {}", controller.server_threads)?;
    writeln!(text, "slurm_agent_queue {}", controller.agent_queue_size)?;
    writeln!(
        text,
        "slurm_dbd_agent_queue {}",
        controller.dbd_agent_queue_size
    )?;
    writeln!(
        text,
        "slurm_jobs_submitted_total {}",
        controller.jobs_submitted
    )?;
    writeln!(text, "slurm_jobs_started_total {}", controller.jobs_started)?;
    writeln!(text, "slurm_jobs_failed_total {}", controller.jobs_failed)?;
    writeln!(text, "slurm_scheduler_cycles_total {}", scheduler.cycles)?;
    writeln!(
        text,
        "slurm_scheduler_last_cycle_seconds {}",
        scheduler.cycle_last.as_secs_f64()
    )?;
    writeln!(text, "slurm_scheduler_queue {}", scheduler.queue_length)?;
    writeln!(text, "slurm_backfill_cycles_total {}", backfill.cycles)?;
    writeln!(
        text,
        "slurm_backfill_last_cycle_seconds {}",
        backfill.cycle_last.as_secs_f64()
    )?;
    writeln!(
        text,
        "slurm_backfilled_jobs_total {}",
        backfill.backfilled_jobs
    )?;
    Ok(text)
}

fn publish(file: &Path, text: &str) -> std::io::Result<()> {
    let draft = file.with_extension("tmp");
    std::fs::write(&draft, text)?;
    std::fs::rename(draft, file)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let mut arguments = std::env::args().skip(1);
    let (Some(file), Some(seconds)) = (arguments.next(), arguments.next()) else {
        return Err("usage: exporter <file.prom> <seconds>".into());
    };
    let pause = Duration::from_secs(seconds.parse()?);

    let slurm = Client::connect(Config::discover()?).await?;
    loop {
        let text = match sample(&slurm).await {
            Ok(text) => text,
            Err(error) => {
                println!("no sample: {error}");
                "slurm_up 0\n".into()
            }
        };
        publish(Path::new(&file), &text)?;
        tokio::time::sleep(pause).await;
    }
}
