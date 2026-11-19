# Eva Stage 1 on Explorer: one run on one node

**Status: DRAFT plan. Nothing here has been executed, pushed or ssh'd.** It is the one-node,
one-run shape that ADR-085's 32-run array must be built from, written so the architect can
check the cluster facts it assumes before any of it is built.

Why this exists: B-12 showed that accelerated replay perturbs the pipeline-state signals this
paper is about, and the laptop cannot run Eva at 1x -- a run is 100 minutes of real time, and
32 of them is 53 hours on a host that could not hold a 2 GB memory floor with one job running.
On Explorer, one run per node makes the same work about 2 hours of wall clock. ADR-085 has the
decision and what it rejects.

## What is drafted

| File | What it is |
|---|---|
| `experiments/pifa/slurm/apptainer/kafka.def` | `apache/kafka:3.9.1` converted; the broker image compose already runs |
| `experiments/pifa/slurm/apptainer/flink.def` | `flink:1.20.1-scala_2.12-java17` plus PyFlink 1.20.1 and the Kafka SQL connector, reproducing `flink/Dockerfile` |
| `experiments/pifa/slurm/stage1_one_run.sbatch` | one run on one node: both instances, the ports, the binds, the run |

## Layout

**Code** is pushed as ADR-078 already pushes it, `git archive HEAD` over one ssh session, to
`~/vigil-pifa-code`. Nothing new is needed for the code path.

**Images** live in `/scratch/$USER/vigil-pifa/sif/{kafka,flink}.sif`. They are built once on a
login node, not per job, and not on a compute node: compute nodes may have no outbound network
and both builds pull from the internet.

**Per-run state** goes on node-local scratch, `$TMPDIR/vigil-$SLURM_JOB_ID/`, holding
`kafka-data/`, `flink-checkpoints/` and `flink-savepoints/`. This is deliberate: Kafka's log
segments and RocksDB's checkpoints are latency-sensitive, and putting them on a shared parallel
filesystem would put the network inside the measurement. It is also why a run cannot be resumed
on another node.

**Run output** goes to `/scratch/$USER/vigil-pifa/runs/full/`, the same tree ADR-078's `pull`
already understands.

**Ports** are the node's own, because Apptainer instances share its network namespace. They are
derived from the job id (`20000 + (job % 2000) * 10`, then +0 Kafka, +1 controller, +2 Flink
REST, +3 Flink RPC) so that two runs cannot collide even on a site that packs jobs onto shared
nodes. The sbatch asks for `--exclusive` anyway, because a co-tenant job would contend for the
node's memory and page cache and so change the run's timing.

**Addressing** is `localhost` throughout. There is no container DNS on Explorer, so
`jobmanager.rpc.address` is `localhost` rather than compose's `flink-jobmanager`, and the
broker advertises `localhost:$KAFKA_PORT` rather than `kafka:9092`. Every other Kafka and Flink
setting is copied from `docker-compose.yml` unchanged, so the cluster the job meets is the
cluster it meets on the laptop.

**Node identity** is recorded per run, which ADR-085 requires and which does not exist yet.
`vigil.pifa.run_meta` should extend its `hardware` block with `slurm_job_id`,
`slurm_array_task_id`, `node` (`SLURMD_NODENAME`), `partition` (`SLURM_JOB_PARTITION`) and
`cpu_model` (the first `model name` in `/proc/cpuinfo`), all absent on the laptop and present
on Explorer. It belongs in `hardware` beside the existing platform and CPU fields, and outside
the condition hash, so that recording it cannot invalidate a run's resume identity.

## The one real code change this needs

`vigil.pifa.flink_cluster` drives the cluster through two surfaces: the JobManager's REST API,
which works anywhere, and **Docker**, which Explorer does not have.

- `submit_job()` runs `docker exec vigil-flink-jm flink run -d -py ...`
- `fresh_taskmanager()` runs `docker stop -t 30` then `docker start` on the TaskManager

The second cannot be dropped. It exists because PyFlink's Beam runner leaks direct memory in
the TaskManager with every cancelled job; measured on the pilot, the eighth consecutive job
could not start its Python harness at all. Every run needs a new JVM.

The draft assumes a runtime adapter selected by `VIGIL_CONTAINER_RUNTIME`, with the Apptainer
arm being `apptainer exec instance://$VIGIL_FLINK_JM_INSTANCE flink run -d -py ...` and
`apptainer instance stop` / `apptainer instance start` for the recycle. **It is not written.**
It is a change to frozen-path code, so it has to land, with tests, before ADR-083's freeze, not
after.

`FLINK_JOBMANAGER_URL` is likewise assumed: `flink_cluster` currently hard-codes
`http://localhost:8081`, and the per-job REST port makes that wrong here.

## What the architect must do by hand

None of this can be done from here: it needs Explorer credentials, an interactive session, and
decisions about the cluster.

1. **Confirm the partition and its limits.** `EXPLORER_CPU_PARTITION` in `.env` is what Stage 2
   scoring uses; Stage 1 needs a partition where a **100-minute run fits inside the wall limit
   with room to spare** (the sbatch asks for 3 h) and where **32 jobs may run at once**. If
   neither holds, the array has to be split into waves, and that changes ADR-085's 2-hour
   estimate rather than its decision. Replace `REPLACE_WITH_EXPLORER_CPU_PARTITION` in the
   sbatch with the real name, and record which partition and node type Eva used.
2. **Confirm node-local scratch.** Whether `$TMPDIR` is per-job, how large it is, and whether it
   is cleaned between jobs. A run writes Kafka segments and RocksDB state for 100 minutes; if
   `$TMPDIR` is small or shared, the sbatch needs a different path.
3. **Confirm the node type is uniform** inside that partition, or constrain it (`--constraint`)
   so every Eva run lands on the same hardware. This is the point of recording node IDs.
4. **Build the two SIFs on a login node** and check they carry what they should:
   `apptainer build kafka.sif kafka.def`, `apptainer build flink.sif flink.def`, then
   `apptainer inspect --runscript kafka.sif` to confirm the broker's entrypoint path the
   `%startscript` names, and `apptainer test flink.sif` for the connector JAR and PyFlink.
5. **Check whether compute nodes have outbound network.** If they do not, the SIFs and the
   conda environment must be staged in advance, as ADR-078 already assumes for model files.
6. **Decide the two things ADR-085 left open:** whether `gate60.yaml`, written as a laptop gate
   at 20x, is re-run on Explorer at 1x or replaced by the environment check; and whether the
   last five 5x B-12 runs are finished, which decides whether P-7's verdict is the
   pre-registered one or a partial one.
7. **Export the run's secrets and topic names** in the submitting shell: `KAFKA_CLUSTER_ID`,
   `READINGS_TOPIC`, `SCORES_TOPIC`. The sbatch fails loudly if any is unset and none is baked
   into an image.

## What is still missing before Eva can run

- the runtime adapter and the REST-port setting above, with tests;
- node identity in `run_meta`;
- `full.yaml` at `speedup: 1` and frozen;
- the environment check of ADR-085 (4): the pilot series at 1x on Explorer against the laptop's
  own 1x runs, alerts identical and watermark lag inside the B-12 margins, with its config
  committed before it runs;
- the 32-run array built from this one-run shape, once 1 to 5 above are answered.
