#!/bin/bash
#SBATCH --job-name=vigil-pifa-setup
#SBATCH --cpus-per-task=4
#SBATCH --mem=16G
#SBATCH --time=02:00:00
#SBATCH --output=/scratch/%u/vigil-pifa/scores/_logs/%x-%j.out
# Build ~/vigilbench, the Stage-2 environment (requirements-bench.txt, ADR-067), on a CPU node,
# and check it: pinned versions, then every sequence-level model loaded and scored on the CPU,
# which also puts the weights in HF_HOME for the offline scoring jobs (ADR-078). The V100 fp16
# check is check_fp16.sbatch, separate so that this never waits on the GPU queue.
#
# After sync_to_explorer.sh push, on the login node:
#   source ~/vigil-pifa-code/explorer.env
#   sbatch --partition="$EXPLORER_CPU_PARTITION" ~/vigil-pifa-code/experiments/pifa/slurm/setup_env.sbatch
#
# Re-running is safe: an existing ~/vigilbench is reused and the pins re-applied. ~/vigilrun,
# the QLoRA environment, is never touched.
module load anaconda3/2024.06
source "$(conda info --base)/etc/profile.d/conda.sh"
set -euo pipefail

code=$HOME/vigil-pifa-code
data=/scratch/$USER/vigil-pifa
env_dir=$HOME/vigilbench
[ -f "$code/COMMIT" ] || { echo "no pushed tree at $code; run sync_to_explorer.sh push first" >&2; exit 2; }
source "$code/explorer.env"
if [ "${SLURM_JOB_PARTITION:-}" != "$EXPLORER_CPU_PARTITION" ]; then
    echo "submit with --partition=$EXPLORER_CPU_PARTITION, not ${SLURM_JOB_PARTITION:-none}" >&2
    exit 2
fi
export HF_HOME=$data/hf PIP_CACHE_DIR=$data/pip-cache
echo "commit $(cat "$code/COMMIT") on $(hostname)"

[ -d "$env_dir" ] || conda create -y -p "$env_dir" python=3.12
set +u; conda activate "$env_dir"; set -u
python -c 'import sys; assert sys.version_info[:2] == (3, 12), sys.version'

# torch first, from the CUDA 12.1 index (the build the QLoRA run proved on Explorer's V100s),
# and held there while the rest installs; momentfm last without its stale pins.
pins=$(mktemp)
trap 'rm -f "$pins"' EXIT
echo "torch==2.5.1" > "$pins"
pip install torch==2.5.1 --index-url https://download.pytorch.org/whl/cu121
pip install -r "$code/experiments/pifa/requirements-bench.txt" -c "$pins"
pip install momentfm==0.1.4 --no-deps
pip install -e "$code" --no-deps

export OMP_NUM_THREADS=$SLURM_CPUS_PER_TASK
python "$code/experiments/pifa/check_bench_env.py"
echo "===== ~/vigilbench ready ====="
