#!/bin/bash
#SBATCH --job-name=vigil-pifa-fp16
#SBATCH --partition=gpu-short
#SBATCH --gres=gpu:v100-sxm2:1
#SBATCH --cpus-per-task=4
#SBATCH --mem=16G
#SBATCH --time=01:00:00
#SBATCH --output=/scratch/%u/vigil-pifa/scores/_logs/%x-%j.out
# Score the same exported windows in fp16 on a V100 and in fp32 on the CPU, and fail unless they
# agree (check_fp16.py). A GPU run of the full matrix depends on this; the pilot does not, its
# foundation-model scores being CPU fp32 (ADR-078). Needs ~/vigilbench (setup_env.sbatch).
#
#   sbatch ~/vigil-pifa-code/experiments/pifa/slurm/check_fp16.sbatch experiments/pifa/configs/pilot.yaml
module load anaconda3/2024.06
source "$(conda info --base)/etc/profile.d/conda.sh"
set -euo pipefail

config=${1:?usage: sbatch check_fp16.sbatch <config>}
code=$HOME/vigil-pifa-code
data=/scratch/$USER/vigil-pifa
set +u; conda activate "$HOME/vigilbench"; set -u
export HF_HOME=$data/hf HF_HUB_OFFLINE=1 OMP_NUM_THREADS=$SLURM_CPUS_PER_TASK
cd "$code"
matrix=$(python -c 'import sys; from pathlib import Path; from vigil.pifa.matrix import load_matrix; print(load_matrix(Path(sys.argv[1])).name)' "$config")
reference=$(find "$data/runs/$matrix" -maxdepth 1 -type d -name 'reference-*-r0' | sort | head -n 1)
[ -n "$reference" ] || { echo "no repeat-0 reference under $data/runs/$matrix" >&2; exit 2; }
mkdir -p "$data/scores/_logs/$matrix"
echo "commit $(cat COMMIT) on $(hostname), $reference"
python experiments/pifa/check_fp16.py "$reference" \
    --report "$data/scores/_logs/$matrix/fp16-check-$SLURM_JOB_ID.json"
