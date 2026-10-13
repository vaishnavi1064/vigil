#!/bin/bash
#SBATCH --job-name=vigil-pifa-score
#SBATCH --cpus-per-task=2
#SBATCH --mem=8G
#SBATCH --time=01:00:00
#SBATCH --output=/scratch/%u/vigil-pifa/scores/_logs/%x-%A_%a.out
# One Stage-2 task: `run_matrix.py score <config> --task $SLURM_ARRAY_TASK_ID`, resumable per
# (run, series, detector, mitigation), so a task killed at its wall time loses only the series
# it was on. Submitted as arrays by submit_score.sh, which sets the partition, resources, wall
# time and log path per detector; the header above is only the fallback.
#
#   score.sbatch <config> <cpu|cuda>
module load anaconda3/2024.06
source "$(conda info --base)/etc/profile.d/conda.sh"
set -euo pipefail

config=${1:?usage: score.sbatch <config> <cpu|cuda>}
device=${2:?usage: score.sbatch <config> <cpu|cuda>}
: "${SLURM_ARRAY_TASK_ID:?an array job; submit it with slurm/submit_score.sh}"
code=$HOME/vigil-pifa-code
data=/scratch/$USER/vigil-pifa
set +u; conda activate "$HOME/vigilbench"; set -u
# Weights were fetched by setup_env.sbatch; seven tasks downloading at once would be the
# alternative. Threads match the allocation, not the node.
export HF_HOME=$data/hf HF_HUB_OFFLINE=1
export OMP_NUM_THREADS=$SLURM_CPUS_PER_TASK MKL_NUM_THREADS=$SLURM_CPUS_PER_TASK
cd "$code"
echo "commit $(cat COMMIT), task $SLURM_ARRAY_TASK_ID, device $device, on $(hostname)"
python experiments/pifa/run_matrix.py score "$config" --root "$data" \
    --task "$SLURM_ARRAY_TASK_ID" --device "$device"
