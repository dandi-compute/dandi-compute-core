#!/bin/bash
#SBATCH --partition mit_preemptable
#SBATCH --mem=1GB
#SBATCH --cpus-per-task 1
#SBATCH --time=12:00:00

source /etc/profile.d/modules.sh  # When run via crontab, this is needed to load the modules
module load miniforge
conda activate /orcd/data/dandi/001/environments/name-dandi+compute_env

# 1GB, as for the other backup jobs. The dandicompute CLI imports dandi, dandischema and linkml, about
# 110MB resident before s5cmd starts, and s5cmd's 256 workers took another 260MB listing dandisets/.
# The 100MB that simple-s3-backup's small CLI fit in was OOM killed after a minute on 2026-12-05.

flock -n /orcd/data/dandi/001/backup/flocks/backup_nonblobs_batch.lock dandicompute backup nonblobs $SLURM_ARRAY_TASK_ID
