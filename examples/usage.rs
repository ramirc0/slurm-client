//! Sums the core-hours and GPU-hours each user held over the last days.

use std::collections::BTreeMap;
use std::error::Error;
use std::time::{Duration, SystemTime};

use slurm_client::{Client, Config, JobQuery, JobRecord, Tres, TresError, TresKind};

const DAY: Duration = Duration::from_hours(24);

#[derive(Default)]
struct Held {
    jobs: u32,
    cores: Duration,
    gpus: Duration,
}

fn time_inside(job: &JobRecord, from: SystemTime, to: SystemTime) -> Duration {
    let Some(start) = job.start_time else {
        return Duration::ZERO;
    };
    let end = job.end_time.unwrap_or(to).min(to);
    end.duration_since(start.max(from)).unwrap_or_default()
}

fn count(held: &Tres, kinds: &[TresKind], resource: &str) -> Result<u32, TresError> {
    let count = held.named(kinds).count_of(resource)?.unwrap_or(0);
    Ok(u32::try_from(count).unwrap_or(u32::MAX))
}

fn hours(time: Duration) -> f64 {
    time.as_secs_f64() / 3600.0
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let mut arguments = std::env::args().skip(1);
    let Some(days) = arguments.next() else {
        return Err("usage: usage <days> [account]".into());
    };
    let to = SystemTime::now();
    let from = to - DAY * days.parse()?;
    let mut query = JobQuery::since(from)
        .until(to)
        .every_attempt()
        .without_steps();
    if let Some(account) = arguments.next() {
        query = query.account(account);
    }

    let mut config = Config::discover()?;
    config.timeout = Duration::from_mins(5);
    let mut accounting = Client::connect(config).await?.accounting().await?;
    let kinds = accounting.tres().await?;

    let mut by_user = BTreeMap::<String, Held>::new();
    for job in accounting.jobs(&query).await? {
        let inside = time_inside(&job, from, to);
        let Some(held) = job.tres_alloc.as_ref().filter(|_| !inside.is_zero()) else {
            continue;
        };
        let user = job.user_name.unwrap_or_else(|| job.user_id.to_string());
        let total = by_user.entry(user).or_default();
        total.jobs += 1;
        total.cores += inside * count(held, &kinds, "cpu")?;
        total.gpus += inside * count(held, &kinds, "gres/gpu")?;
    }

    let mut rows: Vec<_> = by_user.into_iter().collect();
    rows.sort_by_key(|(_, held)| std::cmp::Reverse(held.cores));
    println!(
        "{:<12} {:>7} {:>12} {:>10}",
        "USER", "JOBS", "CORE-HOURS", "GPU-HOURS"
    );
    for (user, held) in rows {
        println!(
            "{user:<12} {:>7} {:>12.2} {:>10.2}",
            held.jobs,
            hours(held.cores),
            hours(held.gpus)
        );
    }
    Ok(())
}
