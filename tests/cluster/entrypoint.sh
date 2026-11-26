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

slurmctld
slurmd
until_ok scontrol ping
until_ok sh -c "sinfo -h -o %T | grep -q idle"

# Jobs for the tests to find: one running, a held array, and another user's held job.
submit() {
	local user=$1
	shift
	runuser -u "$user" -- sbatch --quiet --chdir=/tmp "$@"
}
submit alice --job-name=running --cpus-per-task=2 --mem=100 --time=20 \
	--output=/tmp/running-%j.out --mail-type=END,FAIL --mail-user=alice --wrap 'sleep 3600'
submit alice --job-name=array --hold --array=0-9%2 --partition=debug,long --nice=5 \
	--comment='ten tasks' --wrap 'true'
submit bob --job-name=held --hold --ntasks=2 --mem-per-cpu=50 --constraint=fast --wrap 'true'
until_ok sh -c "squeue -h -n running -o %T | grep -q RUNNING"

touch /run/cluster-ready
exec sleep infinity
