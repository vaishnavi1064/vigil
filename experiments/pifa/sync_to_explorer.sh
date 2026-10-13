#!/usr/bin/env bash
# Move a matrix between this machine and Explorer for Stage 2 (ADR-078).
#
#   experiments/pifa/sync_to_explorer.sh push <config> [--allow-dirty]
#   experiments/pifa/sync_to_explorer.sh pull <config>
#
# Each step is ONE ssh session: Explorer may ask for authentication on every connection, and
# Windows OpenSSH cannot multiplex one.
#
# push sends a single stream: the committed tree at HEAD (git archive, so exactly what is
# committed and nothing else, with a COMMIT file naming it because an archive has no .git and
# an explorer.env carrying EXPLORER_CPU_PARTITION for slurm/submit_score.sh), followed by the
# matrix's Stage-1 runs. On Explorer, ~/vigil-pifa-code is replaced by the pushed tree (the
# one before is kept as ~/vigil-pifa-code.prev), each pushed run replaces the remote copy of
# that run under /scratch/$USER/vigil-pifa/runs/<matrix>/, and nothing else is touched -- not
# scores, not other runs, not ~/vigilrun. It refuses while vigil-pifa jobs are queued or
# running, since they read the tree being replaced, and refuses a tree with uncommitted
# changes to tracked files unless --allow-dirty (HEAD is what ships either way).
#
# pull brings /scratch/$USER/vigil-pifa/scores/<matrix>/ and its SLURM logs back under
# experiments/pifa/scores/, which is git-ignored.
#
# EXPLORER_HOST, EXPLORER_USER and EXPLORER_CPU_PARTITION come from the environment or else
# .env, and a blank one stops the script. EXPLORER_SSH, optional, replaces the ssh command.
set -euo pipefail

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
pifa=$repo/experiments/pifa
python=$repo/.venv/Scripts/python.exe
[ -x "$python" ] || python=$repo/.venv/bin/python
[ -x "$python" ] || python=$(command -v python3 || command -v python)

usage() {
    echo "usage: $0 push <config> [--allow-dirty] | pull <config>" >&2
    exit 2
}

# KEY from the environment when it is set there (even to nothing), else the last KEY= line of
# .env, without quotes or CR.
setting() {
    local key=$1 value=""
    if [ -n "${!1+set}" ]; then
        value=${!1}
    elif [ -f "$repo/.env" ]; then
        value=$(grep -E "^$key=" "$repo/.env" | tail -n 1 || true)
        value=${value#*=}
        value=${value%$'\r'}
        value=${value%\"}
        value=${value#\"}
    fi
    printf '%s' "$value"
}

require() {
    local value
    value=$(setting "$1")
    if [ -z "$value" ]; then
        echo "$1 is not set (environment or .env)" >&2
        exit 2
    fi
    printf '%s' "$value"
}

[ $# -ge 2 ] || usage
step=$1
config=$2
shift 2
allow_dirty=0
for arg in "$@"; do
    case $arg in
        --allow-dirty) [ "$step" = push ] || usage; allow_dirty=1 ;;
        *) usage ;;
    esac
done
case $step in push | pull) ;; *) usage ;; esac
[ -f "$config" ] || { echo "no such config: $config" >&2; exit 2; }

host=$(require EXPLORER_HOST)
user=$(require EXPLORER_USER)
partition=$(require EXPLORER_CPU_PARTITION)
read -r -a ssh_cmd <<< "$(setting EXPLORER_SSH)"
[ ${#ssh_cmd[@]} -gt 0 ] || ssh_cmd=(ssh)

matrix=$("$python" -c 'import sys; from pathlib import Path; from vigil.pifa.matrix import load_matrix; print(load_matrix(Path(sys.argv[1])).name)' "$config")
case $matrix in *[!A-Za-z0-9._-]* | "") echo "unusable matrix name: $matrix" >&2; exit 2 ;; esac
# The repo-relative config path is what the remote side passes to run_matrix.py.
config_rel=$(cd "$(dirname "$config")" && pwd)/$(basename "$config")
config_rel=${config_rel#"$repo"/}

if [ "$step" = pull ]; then
    mkdir -p "$pifa/scores"
    "${ssh_cmd[@]}" "$user@$host" "set -euo pipefail
        cd /scratch/\$USER/vigil-pifa
        tar -cf - scores/$matrix scores/_logs/$matrix" | tar -xf - -C "$pifa"
    echo "pulled scores/$matrix and scores/_logs/$matrix into $pifa/scores/"
    exit 0
fi

# Assigned rather than tested inline, so a git that refuses to run stops the script instead of
# reading as a clean tree.
changes=$(git -C "$repo" status --porcelain --untracked-files=no)
if [ "$allow_dirty" = 0 ] && [ -n "$changes" ]; then
    echo "tracked files have uncommitted changes; commit first or --allow-dirty" >&2
    exit 1
fi
commit=$(git -C "$repo" rev-parse HEAD)
if ! git -C "$repo" cat-file -e "HEAD:$config_rel" 2>/dev/null; then
    echo "note: $config is not committed, so the pushed tree does not contain it" >&2
fi
runs=experiments/pifa/runs/$matrix
[ -n "$(ls -A "$repo/$runs" 2>/dev/null)" ] || { echo "no runs in $runs" >&2; exit 1; }

# Two tar archives back to back; the remote reads past the first one's end with -i.
{
    git -C "$repo" archive --format=tar --prefix=code/ \
        --add-virtual-file="code/COMMIT:$commit" \
        --add-virtual-file="code/explorer.env:EXPLORER_CPU_PARTITION=$partition" HEAD
    tar -cf - -C "$pifa" "runs/$matrix"
} | "${ssh_cmd[@]}" "$user@$host" "set -euo pipefail
    matrix=$matrix
    data=/scratch/\$USER/vigil-pifa
    code=\$HOME/vigil-pifa-code
    if command -v squeue >/dev/null && [ -n \"\$(squeue -h -u \"\$USER\" -o %j | grep '^vigil-pifa' || true)\" ]; then
        echo 'vigil-pifa jobs are queued or running and read the tree a push replaces; wait or cancel them' >&2
        exit 1
    fi
    mkdir -p \"\$data/runs/\$matrix\" \"\$data/scores/\$matrix\" \"\$data/scores/_logs/\$matrix\" \"\$data/hf\"
    stage=\$(mktemp -d \"\$data/.push.XXXXXX\")
    trap 'rm -rf \"\$stage\"' EXIT
    tar -x -i -f - -C \"\$stage\"
    [ -f \"\$stage/code/COMMIT\" ] || { echo 'the pushed stream held no code' >&2; exit 1; }
    rm -rf \"\$code.prev\"
    if [ -d \"\$code\" ]; then mv \"\$code\" \"\$code.prev\"; fi
    mv \"\$stage/code\" \"\$code\"
    count=0
    for run in \"\$stage/runs/\$matrix\"/*/; do
        name=\$(basename \"\$run\")
        rm -rf \"\$data/runs/\$matrix/\$name\"
        mv \"\$run\" \"\$data/runs/\$matrix/\$name\"
        count=\$((count + 1))
    done
    echo \"pushed \$(cat \"\$code/COMMIT\") to \$code and \$count runs to \$data/runs/\$matrix\""
echo "next, on Explorer: bash ~/vigil-pifa-code/experiments/pifa/slurm/submit_score.sh $config_rel"
