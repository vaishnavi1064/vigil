#!/usr/bin/env bash
# Submit Stage 2 for one matrix on Explorer (ADR-078): one SLURM array per detector, from the
# task list `run_matrix.py tasks` prints, which refuses while any Stage-1 run is missing.
#
#   bash ~/vigil-pifa-code/experiments/pifa/slurm/submit_score.sh <config> [--gpu]
#
# Every detector runs on the CPU partition from explorer.env (EXPLORER_CPU_PARTITION, written
# by sync_to_explorer.sh push) in fp32 -- the pilot's setting, decided while the GPU nodes were
# fully allocated. --gpu sends the sequence-level detectors to `gpu` on a V100 in fp16 instead,
# for the full matrix, and should follow a passing check_fp16.sbatch. Wall times are explicit
# per kind of task; a task killed at its limit resumes where it stopped when resubmitted.
module load anaconda3/2024.06
source "$(conda info --base)/etc/profile.d/conda.sh"
set -euo pipefail

usage() {
    echo "usage: $0 <config> [--gpu]" >&2
    exit 2
}
[ $# -ge 1 ] || usage
config=$1
shift
gpu=0
for arg in "$@"; do
    case $arg in
        --gpu) gpu=1 ;;
        *) usage ;;
    esac
done

code=$HOME/vigil-pifa-code
data=/scratch/$USER/vigil-pifa
[ -f "$code/explorer.env" ] || { echo "no $code/explorer.env; run sync_to_explorer.sh push" >&2; exit 2; }
source "$code/explorer.env"
: "${EXPLORER_CPU_PARTITION:?EXPLORER_CPU_PARTITION is blank in $code/explorer.env}"
set +u; conda activate "$HOME/vigilbench"; set -u
cd "$code"
[ -f "$config" ] || { echo "no such config in the pushed tree: $config" >&2; exit 2; }

plan=$(python experiments/pifa/run_matrix.py tasks "$config" --root "$data" | tr -d '\r')
matrix=$(awk '$1 == "matrix" { print $2 }' <<< "$plan")
logs=$data/scores/_logs/$matrix
mkdir -p "$logs"
echo "commit $(cat COMMIT), matrix $matrix"

while read -r kind detector level array; do
    [ "$kind" = task ] || continue
    if [ "$level" = sequence ] && [ "$gpu" = 1 ]; then
        device=cuda
        resources=(--partition=gpu --gres=gpu:v100-sxm2:1 --cpus-per-task=4 --mem=32G --time=02:00:00)
    elif [ "$level" = sequence ]; then
        # About an hour per task on CPU for Chronos-Bolt-tiny over the pilot; three allowed.
        device=cpu
        resources=(--partition="$EXPLORER_CPU_PARTITION" --cpus-per-task=8 --mem=16G --time=03:00:00)
    else
        device=cpu
        resources=(--partition="$EXPLORER_CPU_PARTITION" --cpus-per-task=2 --mem=8G --time=01:00:00)
    fi
    job=$(sbatch --parsable --job-name="vigil-pifa-score-$detector" --array="$array" \
        "${resources[@]}" --output="$logs/%x-%A_%a.out" \
        experiments/pifa/slurm/score.sbatch "$config" "$device")
    echo "$detector ($level, $device): job $job, tasks $array"
done <<< "$plan"
echo "logs in $logs; when every task has finished: sync_to_explorer.sh pull $config"
