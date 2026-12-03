#!/bin/bash
#SBATCH --job-name=DANDI-Update-Backup-Dashboard
#SBATCH --mem=1GB
#SBATCH --cpus-per-task 1
#SBATCH --partition=mit_preemptable
#SBATCH --time=12:00:00

source /etc/profile.d/modules.sh  # When run via crontab, this is needed to load the modules
module load miniforge
conda activate /orcd/data/dandi/001/environments/name-dandi+compute_env

# Writes the dashboard to /orcd/data/dandi/001/backup/status/, which dandi-compute-runner publishes to the
# backup-status branch of its global logs (launcher/publish_checksum_mismatches.sh backup-status).
flock -n /orcd/data/dandi/001/backup/flocks/update_dashboard.lock dandicompute backup dashboard
