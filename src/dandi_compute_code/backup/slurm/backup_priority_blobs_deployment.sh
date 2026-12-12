#!/bin/bash
#SBATCH --job-name=dc-Backup-Priority-Blobs
#SBATCH --partition mit_preemptable
#SBATCH --requeue
#SBATCH --mem=1GB
#SBATCH --cpus-per-task 1
#SBATCH --time=12:00:00
#SBATCH --open-mode=append
#SBATCH --output=/orcd/data/dandi/001/backup/logs/backup_priority_blobs_%j.out
#SBATCH --error=/orcd/data/dandi/001/backup/logs/backup_priority_blobs_%j.err

# Copies the blobs of qualifying AIND assets that the mirror does not hold yet, so their job capsules need not
# wait for the daily blob array, which can take two days to reach them. It copies nothing the mirror holds,
# so it can run often and while the blob array runs. If both copy the same blob at once, each downloads it into
# its own temporary file and the second rename wins. The ledger of blob copies then shows the repeat, which its
# report explains as a `priority-race`.

source /etc/profile.d/modules.sh  # When run via crontab, this is needed to load the modules
module load miniforge
conda activate /orcd/data/dandi/001/environments/name-dandi+compute_env

# Only after the setup above. See backup_blobs_batch_deployment.sh.
set -uo pipefail

echo "$(date --iso-8601=seconds) starting backup_priority_blobs (job ${SLURM_JOB_ID:-?} on $(hostname))"

lock_file="/orcd/data/dandi/001/backup/flocks/backup_priority_blobs.lock"
exec {lock_fd}>"${lock_file}"
if ! flock --nonblock "${lock_fd}"; then
    echo "$(date --iso-8601=seconds) ERROR: could not acquire lock ${lock_file}; another priority run is still active." >&2
    exit 1
fi

dandicompute backup priority-blobs
status=$?

if [ "${status}" -ne 0 ]; then
    echo "$(date --iso-8601=seconds) ERROR: 'dandicompute backup priority-blobs' exited with status ${status}" >&2
else
    echo "$(date --iso-8601=seconds) completed backup_priority_blobs"
fi

exit "${status}"
