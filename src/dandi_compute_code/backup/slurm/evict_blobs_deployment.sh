#!/bin/bash
#SBATCH --job-name=dc-Evict-Blobs
#SBATCH --mem=4GB
#SBATCH --cpus-per-task 1
#SBATCH --partition=mit_preemptable
#SBATCH --requeue
#SBATCH --time=12:00:00
#SBATCH --open-mode=append
#SBATCH --output=/orcd/data/dandi/001/backup/logs/evict_blobs_%j.out
#SBATCH --error=/orcd/data/dandi/001/backup/logs/evict_blobs_%j.err

# Keeps each partition under 90% by evicting its largest, oldest, least used blobs (see `dandicompute backup evict --help`).
# It lists the whole bucket (about 1000 requests) and walks both partitions' blob directories, then writes
# /orcd/data/dandi/001/backup/eviction_plan.tsv, which the blob backup reads to keep those blobs off the
# mirror. On a partition over 92% it then deletes them, highest score first, until the partition is at 90%, and
# records each in /orcd/data/dandi/001/backup/evicted.tsv. A requeued run plans again from the start.

source /etc/profile.d/modules.sh  # When run via crontab, this is needed to load the modules
module load miniforge
conda activate /orcd/data/dandi/001/environments/name-dandi+compute_env

# Only after the setup above. See backup_blobs_batch_deployment.sh.
set -uo pipefail

echo "$(date --iso-8601=seconds) starting evict_blobs (job ${SLURM_JOB_ID:-?} on $(hostname))"

lock_file="/orcd/data/dandi/001/backup/flocks/evict_blobs.lock"
exec {lock_fd}>"${lock_file}"
if ! flock --nonblock "${lock_fd}"; then
    echo "$(date --iso-8601=seconds) ERROR: could not acquire lock ${lock_file}; another eviction is still active." >&2
    exit 1
fi

dandicompute backup evict
status=$?

if [ "${status}" -ne 0 ]; then
    echo "$(date --iso-8601=seconds) ERROR: 'dandicompute backup evict' exited with status ${status}" >&2
else
    echo "$(date --iso-8601=seconds) completed evict_blobs"
fi

exit "${status}"
