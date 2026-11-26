#!/usr/bin/env bash
# Fills a private cluster with one held job for each sbatch option that changes what a job record
# carries, for the comparisons in tests/live.rs to read. Runs as root inside the container.
set -euo pipefail

submit() {
	runuser -u alice -- sbatch --quiet --chdir=/tmp --hold "$@" --wrap true
}

# slurmdbd's time windows leave out a job that was never eligible, so a job that is to end there
# is not held.
submit_to_end() {
	runuser -u alice -- sbatch --quiet --chdir=/tmp "$@"
}

submit --job-name=array-step --array=0-20:5
submit_to_end --wrap true --job-name=array-list --array=1,3,7%2
submit --job-name=dependent --dependency=afterok:4
submit --job-name=either --dependency='afterany:4?afternotok:5'
submit --job-name=features --constraint='fast&avx'
submit --job-name=preferred --prefer=fast
submit_to_end --wrap true --job-name=licensed --licenses=matlab:2
submit_to_end --wrap true --job-name=mailed --mail-type=BEGIN,END,FAIL,REQUEUE --mail-user=alice@example.org
submit --job-name=begins --begin=2031-01-01T00:00:00
submit --job-name=due --deadline=2031-01-01T00:00:00
submit --job-name=nice --nice=100
submit --job-name=per-node --mem=1G
submit_to_end --wrap true --job-name=per-cpu --mem-per-cpu=200 --cpus-per-task=2
submit --job-name=on-node --nodelist=cluster
submit --job-name=requeued --requeue
submit --job-name=once --no-requeue
submit_to_end --wrap true --job-name=tasks --ntasks=2 --ntasks-per-node=2
submit --job-name=threads --cpus-per-task=2 --threads-per-core=1
submit --job-name=sockets --sockets-per-node=1 --cores-per-socket=1 --ntasks-per-core=1
submit --job-name=times --time=5 --time-min=2
submit --job-name=unlimited --partition=long --time=UNLIMITED
submit --job-name=either-partition --partition=debug,long
submit --job-name='a name with spaces' --comment='commas, "quotes" and ünïcode'
submit --job-name=alone --exclusive
submit --job-name=shared --oversubscribe
submit --job-name=reserved --reservation=maint
submit --job-name=warned --signal=B:USR1@60
submit --job-name=bare --export=NONE --open-mode=append
submit --job-name=paths --output='out-%A_%a-%j.txt' --error='err-%x.txt' --input=/dev/null
submit --job-name=disk --tmp=10 --mincpus=2
submit --job-name=overcommitted --overcommit --spread-job
submit --job-name=switched --switches=1@10
submit --job-name=bound --mem-bind=local --distribution=cyclic:block
submit --job-name=sampled --acctg-freq=task=30
submit --job-name=delayed --delay-boot=5
submit --job-name=contiguous --contiguous --nodes=1-1

cat >/tmp/het.sh <<'SCRIPT'
#!/bin/sh
#SBATCH --ntasks=1 --mem=10
#SBATCH hetjob
#SBATCH --ntasks=2 --mem=20
true
SCRIPT
submit_to_end --job-name=het /tmp/het.sh

# Ended jobs for slurmdbd to hold.
for name in array-list licensed mailed per-cpu tasks het; do
	runuser -u alice -- scancel --name="$name"
done
tries=0
until sacct -n -X --name=het -o State | grep -Eq 'CANCELLED|COMPLETED'; do
	tries=$((tries + 1))
	[ "$tries" -le 150 ]
	sleep 0.2
done
