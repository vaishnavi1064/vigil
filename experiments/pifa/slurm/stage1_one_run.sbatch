#!/bin/bash
# One Eva Stage-1 run at 1x real time, on one Explorer node, under Apptainer (ADR-085).
#
# DRAFT. This has never been submitted. It is the one-node, one-run shape that the 32-run
# array is meant to be built from once the architect has verified the cluster facts listed in
# docs/EXPLORER_STAGE1.md -- partition name, wall limit, node-local scratch, and whether
# compute nodes can reach the network.
#
# Why one broker and one Flink pair per job rather than a shared cluster: a run's measured
# timing is the result. Sharing a broker or a TaskManager would make every run's numbers
# depend on what else happened to be running, which is the confound the move to Explorer
# exists to remove.
#
#     sbatch --export=ALL,RUN_CONFIG=experiments/pifa/configs/<one-condition>.yaml \
#            experiments/pifa/slurm/stage1_one_run.sbatch
#
#SBATCH --job-name=vigil-pifa-stage1
#SBATCH --partition=REPLACE_WITH_EXPLORER_CPU_PARTITION
#SBATCH --nodes=1
#SBATCH --exclusive
#SBATCH --cpus-per-task=8
#SBATCH --mem=16G
#SBATCH --time=03:00:00
#SBATCH --output=%x-%j.out

set -euo pipefail

# --- what this run is -------------------------------------------------------------------

: "${RUN_CONFIG:?RUN_CONFIG must name a one-condition YAML, relative to the code tree}"
CODE="${VIGIL_CODE:-$HOME/vigil-pifa-code}"
SIF_DIR="${VIGIL_SIF_DIR:-/scratch/$USER/vigil-pifa/sif}"
RUNS_OUT="${VIGIL_RUNS_OUT:-/scratch/$USER/vigil-pifa/runs/full}"

# Node-local scratch for anything written hot: Kafka's log segments and Flink's RocksDB
# checkpoints are latency-sensitive, and a shared parallel filesystem would put the network
# inside the measurement. $TMPDIR is per-job on most Slurm sites and is cleaned up for us.
WORK="${TMPDIR:-/tmp}/vigil-$SLURM_JOB_ID"

# --- ports ------------------------------------------------------------------------------

# Apptainer instances share the node's network namespace, so these are the node's own ports,
# not container-private ones. --exclusive means one job per node and no contention, but the
# ports are still derived from the job id so that a site which packs jobs onto shared nodes
# does not silently give two runs the same broker.
PORT_BASE=$(( 20000 + (SLURM_JOB_ID % 2000) * 10 ))
KAFKA_PORT=$(( PORT_BASE + 0 ))
KAFKA_CONTROLLER_PORT=$(( PORT_BASE + 1 ))
FLINK_REST_PORT=$(( PORT_BASE + 2 ))
FLINK_RPC_PORT=$(( PORT_BASE + 3 ))

KAFKA_INSTANCE="vigil-kafka-$SLURM_JOB_ID"
JM_INSTANCE="vigil-flink-jm-$SLURM_JOB_ID"
TM_INSTANCE="vigil-flink-tm-$SLURM_JOB_ID"

mkdir -p "$WORK"/{kafka-data,flink-checkpoints,flink-savepoints} "$RUNS_OUT"

echo "node=$SLURMD_NODENAME job=$SLURM_JOB_ID partition=$SLURM_JOB_PARTITION"
echo "kafka=$KAFKA_PORT flink_rest=$FLINK_REST_PORT work=$WORK"
grep -m1 'model name' /proc/cpuinfo || true

cleanup() {
    # Instances outlive the script if it dies, and a leaked broker holds the node's ports.
    for instance in "$TM_INSTANCE" "$JM_INSTANCE" "$KAFKA_INSTANCE"; do
        apptainer instance stop "$instance" 2>/dev/null || true
    done
}
trap cleanup EXIT

# --- Kafka ---------------------------------------------------------------------------------

# Every setting that docker-compose.yml gives the broker, with the compose service names
# replaced by localhost: there is no container DNS here. CLUSTER_ID is required and comes
# from the environment, never from the image (secrets and per-cluster identity via .env).
: "${KAFKA_CLUSTER_ID:?KAFKA_CLUSTER_ID must be exported, as .env sets it on the laptop}"

apptainer instance start \
    --bind "$WORK/kafka-data:/var/lib/kafka/data" \
    --env KAFKA_NODE_ID=1 \
    --env KAFKA_PROCESS_ROLES=broker,controller \
    --env KAFKA_LISTENERS="PLAINTEXT://:$KAFKA_PORT,CONTROLLER://:$KAFKA_CONTROLLER_PORT" \
    --env KAFKA_ADVERTISED_LISTENERS="PLAINTEXT://localhost:$KAFKA_PORT" \
    --env KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
    --env KAFKA_CONTROLLER_QUORUM_VOTERS="1@localhost:$KAFKA_CONTROLLER_PORT" \
    --env KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    --env KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT \
    --env CLUSTER_ID="$KAFKA_CLUSTER_ID" \
    --env KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
    --env KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
    --env KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
    --env KAFKA_DEFAULT_REPLICATION_FACTOR=1 \
    --env KAFKA_MIN_INSYNC_REPLICAS=1 \
    --env KAFKA_AUTO_CREATE_TOPICS_ENABLE=false \
    --env KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
    --env KAFKA_LOG_RETENTION_HOURS=6 \
    --env KAFKA_LOG_RETENTION_BYTES=2147483648 \
    --env KAFKA_LOG_SEGMENT_BYTES=268435456 \
    --env KAFKA_NUM_NETWORK_THREADS=3 \
    --env KAFKA_NUM_IO_THREADS=8 \
    --env KAFKA_LOG_DIRS=/var/lib/kafka/data \
    --env KAFKA_HEAP_OPTS="-Xmx1200m -Xms1200m" \
    "$SIF_DIR/kafka.sif" "$KAFKA_INSTANCE"

# The compose healthcheck is a broker API call; here the equivalent is asking the broker for
# its own cluster id until it answers.
for _ in $(seq 1 60); do
    if apptainer exec "instance://$KAFKA_INSTANCE" \
        /opt/kafka/bin/kafka-broker-api-versions.sh \
        --bootstrap-server "localhost:$KAFKA_PORT" >/dev/null 2>&1; then
        echo "kafka ready"
        break
    fi
    sleep 5
done

# --- Flink ----------------------------------------------------------------------------------

# Identical properties to docker-compose.yml except the RPC address, which cannot be a
# compose service name. The checkpoint directories are node-local for the same reason as
# Kafka's logs.
JM_PROPERTIES="jobmanager.rpc.address: localhost
jobmanager.rpc.port: $FLINK_RPC_PORT
rest.port: $FLINK_REST_PORT
jobmanager.memory.process.size: 1024m
state.backend.type: rocksdb
state.backend.incremental: true
execution.checkpointing.dir: file:///flink-checkpoints
execution.checkpointing.savepoint-dir: file:///flink-savepoints"

TM_PROPERTIES="jobmanager.rpc.address: localhost
jobmanager.rpc.port: $FLINK_RPC_PORT
taskmanager.memory.process.size: 2048m
taskmanager.numberOfTaskSlots: ${FLINK_TASK_SLOTS:-4}
state.backend.type: rocksdb
state.backend.incremental: true
execution.checkpointing.dir: file:///flink-checkpoints
execution.checkpointing.savepoint-dir: file:///flink-savepoints"

flink_binds=(
    --bind "$CODE/flink:/opt/vigil:ro"
    --bind "$WORK/flink-checkpoints:/flink-checkpoints"
    --bind "$WORK/flink-savepoints:/flink-savepoints"
)

apptainer instance start "${flink_binds[@]}" \
    --env FLINK_ROLE=jobmanager \
    --env FLINK_PROPERTIES="$JM_PROPERTIES" \
    --env KAFKA_BOOTSTRAP_INTERNAL="localhost:$KAFKA_PORT" \
    --env READINGS_TOPIC="${READINGS_TOPIC:?READINGS_TOPIC must be exported}" \
    --env SCORES_TOPIC="${SCORES_TOPIC:?SCORES_TOPIC must be exported}" \
    "$SIF_DIR/flink.sif" "$JM_INSTANCE"

for _ in $(seq 1 60); do
    if curl -fsS "http://localhost:$FLINK_REST_PORT/overview" >/dev/null 2>&1; then
        echo "jobmanager ready"
        break
    fi
    sleep 5
done

# flink_cluster.fresh_taskmanager replaces the TaskManager between runs, because PyFlink's
# Beam runner leaks direct memory in it with every cancelled job. An Apptainer instance
# cannot be restarted from its name the way a container can -- `instance start` needs the
# SIF, the binds and the environment again -- so the exact start line is written once here,
# used for the first start, and named in VIGIL_FLINK_TM_START for every recycle after it.
# It is one long line because a backslash continuation inside an expanding heredoc is eaten
# by the heredoc rather than written to the script.
TM_START="$WORK/start-tm.sh"
cat > "$TM_START" <<SCRIPT
#!/bin/bash
set -euo pipefail
exec apptainer instance start --bind "$CODE/flink:/opt/vigil:ro" --bind "$WORK/flink-checkpoints:/flink-checkpoints" --bind "$WORK/flink-savepoints:/flink-savepoints" --env FLINK_ROLE=taskmanager --env KAFKA_BOOTSTRAP_INTERNAL="localhost:$KAFKA_PORT" --env FLINK_PROPERTIES="$TM_PROPERTIES" "$SIF_DIR/flink.sif" "$TM_INSTANCE"
SCRIPT
chmod +x "$TM_START"

"$TM_START"

# --- the run ----------------------------------------------------------------------------------

module load anaconda3/2024.06
# shellcheck disable=SC1091
source "$(conda info --base)/etc/profile.d/conda.sh"
conda activate "${VIGIL_BENCH_ENV:-$HOME/vigilbench}"

cd "$CODE"

# These tell the runner where the cluster is and how to reach it. vigil.pifa.flink_cluster
# reads every one of them: the REST port because one JobManager per job cannot all be 8081,
# and the runtime because Explorer has no Docker daemon to exec into. The apptainer arm
# refuses to start unless all three instance variables are set rather than falling back.
export KAFKA_BOOTSTRAP="localhost:$KAFKA_PORT"
export FLINK_JOBMANAGER_URL="http://localhost:$FLINK_REST_PORT"
export VIGIL_CONTAINER_RUNTIME=apptainer
export VIGIL_FLINK_JM_INSTANCE="$JM_INSTANCE"
export VIGIL_FLINK_TM_INSTANCE="$TM_INSTANCE"
export VIGIL_FLINK_TM_START="$TM_START"

python experiments/pifa/run_stage1.py "$RUN_CONFIG" --out "$RUNS_OUT"

echo "run finished on $SLURMD_NODENAME"
