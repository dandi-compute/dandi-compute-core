#!/bin/bash
#SBATCH --job-name=dc-Plan-Eviction
#SBATCH --mem=4GB
#SBATCH --cpus-per-task 1
#SBATCH --partition=mit_preemptable
#SBATCH --requeue
#SBATCH --time=12:00:00
#SBATCH --open-mode=append
#SBATCH --output=/orcd/data/dandi/001/backup/logs/plan_eviction_%j.out
#SBATCH --error=/orcd/data/dandi/001/backup/logs/plan_eviction_%j.err

source /etc/profile.d/modules.sh  # When run via crontab, this is needed to load the modules
module load miniforge
conda activate /orcd/data/dandi/001/environments/name-dandi+compute_env

# Only plans: writes /orcd/data/dandi/001/backup/eviction_plan.tsv and prints each partition's totals. Deletes
# nothing. It lists the whole bucket (about 1000 requests) and walks both partitions' blob directories.
flock -n /orcd/data/dandi/001/backup/flocks/plan_eviction.lock dandicompute backup eviction-plan
