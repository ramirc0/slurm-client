#!/usr/bin/env bash
# Starts MariaDB, munged, slurmdbd, slurmctld and slurmd, then marks the cluster ready.
set -euo pipefail

until_ok() {
	local tries=0
	until "$@" >/dev/null 2>&1; do
		tries=$((tries + 1))
		if [ "$tries" -gt 150 ]; then
			echo "gave up waiting for: $*" >&2
			exit 1
		fi
		sleep 0.2
	done
}

mkdir -p /run/mysqld
chown mysql /run/mysqld
mariadbd-safe --user=mysql >/var/log/mariadb.log 2>&1 &
until_ok mariadb -e 'SELECT 1'
mariadb -e "CREATE DATABASE IF NOT EXISTS slurm_acct_db;
	CREATE USER IF NOT EXISTS 'slurm'@'localhost' IDENTIFIED BY 'slurm';
	GRANT ALL ON slurm_acct_db.* TO 'slurm'@'localhost';"

runuser -u munge -- munged

slurmdbd
until_ok sacctmgr -n show cluster
sacctmgr -i add cluster test >/dev/null
sacctmgr -i add account lab >/dev/null
sacctmgr -i add user alice bob account=lab >/dev/null
sacctmgr -i modify account lab set GrpTRES=cpu=8 GrpJobs=6 MaxWall=1-00:00:00 >/dev/null
sacctmgr -i modify user alice set MaxJobs=4 MaxTRESPerJob=cpu=4 >/dev/null

slurmctld
slurmd
until_ok scontrol ping
until_ok sh -c "sinfo -h -o %T | grep -q idle"

# Jobs for the tests to find: one running a step with a license, a held array, and another user's held job.
submit() {
	local user=$1
	shift
	runuser -u "$user" -- sbatch --quiet --chdir=/tmp "$@"
}
submit alice --job-name=running --cpus-per-task=2 --mem=100 --time=20 --licenses=matlab:1 \
	--output=/tmp/running-%j.out --mail-type=END,FAIL --mail-user=alice \
	--wrap 'srun --job-name=nap sleep 3600'
submit alice --job-name=array --hold --array=0-9%2 --partition=debug,long --nice=5 \
	--comment='ten tasks' --wrap 'true'
submit bob --job-name=held --hold --ntasks=2 --mem-per-cpu=50 --constraint=fast --wrap 'true'
until_ok sh -c "squeue -h -n running -o %T | grep -q RUNNING"
until_ok sh -c "squeue -h -s -o %j | grep -q nap"

# Two jobs that wait for the running job's CPUs, so they have priorities. An administrator pins the second.
submit alice --job-name=waiting --ntasks=4 --nice=3 --wrap 'true'
submit alice --job-name=pinned --ntasks=4 --wrap 'true'
scontrol update JobName=pinned Priority=77

# A reservation for the tests to find. Its fixed start keeps recorded fixtures stable.
scontrol create reservation ReservationName=maint StartTime=2030-01-01T00:00:00 Duration=120 \
	Users=alice,bob Nodes=cluster Flags=MAINT,IGNORE_JOBS,PURGE_COMP=00:10:00 Licenses=matlab:2 \
	Comment='power work' >/dev/null

# Two ended jobs for slurmdbd to hold: one that ran a step, and one cancelled while it waited. Root
# submits the first for alice, because only an administrator's priority starts it ahead of the
# waiting jobs.
sbatch --quiet --chdir=/tmp --uid=alice --job-name=finished --priority=1000000 --mem=50 \
	--wrap 'srun --job-name=quick true'
until_ok sh -c "sacct -n -X --name=finished -o State | grep -q COMPLETED"
submit alice --job-name=doomed --ntasks=4 --wrap 'true'
runuser -u alice -- scancel --name=doomed
until_ok sh -c "sacct -n -X --name=doomed -o State | grep -q CANCELLED"

touch /run/cluster-ready
exec sleep infinity
