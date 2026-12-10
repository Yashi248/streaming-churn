# streaming-churn: laptop runbook (tonight)

Run the **real** stack (Kafka, Spark Structured Streaming, FastAPI,
Kubernetes) on your laptop. Nothing here was executed in the build
environment (no Docker, Spark, or Kubernetes there). These scripts are
written and syntax/validation-checked, but **first execution is tonight,
on your laptop**. If something fails, the failure is real information:
note the exact error and fix it there, don't paper over it.

## 0. Prerequisites (install first, ~15 min)

- **Docker Desktop** (Windows) with **at least 6 GB RAM allocated**
  (8 GB recommended. Kafka 1G + Spark worker 2G + Spark job 2G + the
  rest). Docker Desktop > Settings > Resources > Memory. If Docker
  only has 2 GB (the default on some installs), the Spark worker will
  be killed and the job will never start.
- **kind, kubectl, helm**, in PowerShell:
  ```powershell
  winget install Docker.DockerDesktop
  winget install Kubernetes.kind
  winget install Kubernetes.kubectl
  winget install Helm.Helm
  ```
  Then close and reopen your terminal so the new tools are on PATH.
- **Git Bash** (comes with Git for Windows). Run all commands below
  in Git Bash, from the project folder (the folder with `README.md`).
  `curl`, `bash`, and `docker` all work there.
- **Internet**, the first run downloads the Spark image, the Kafka
  image, and (at submit time) the Spark Kafka connector from Maven
  Central. No internet = the Spark job cannot start (see failure #3).
- **Free ports:** 9092 (Kafka), 8000 (API), 8001 (worker metrics),
  8080 (Spark master UI), 8081 (Spark worker UI), 9090 (Prometheus),
  30080/30092 (kind NodePorts). Check for conflicts first:
  ```powershell
  netstat -ano | findstr ":9092 :8000 :8080 :9090"
  ```
  If something already listens on one of those ports, stop it or the
  stack will fail to bind (see failure #2).

## 1. Path A: docker-compose (do this first, ~10 min)

This is the path that proves the **Spark** streaming job. Do it before
kind: it is faster to debug, and the Spark job does not run in kind
(the kind path runs the Python worker instead).

```bash
cd <project folder>          # the folder with README.md
docker compose -f laptop/docker-compose.full.yml up -d --build
```

Watch it come up (Kafka takes ~30s, Spark ~1 min):

```bash
docker compose -f laptop/docker-compose.full.yml ps
docker compose -f laptop/docker-compose.full.yml logs -f spark-job   # Ctrl-C to stop watching
```

Then verify the whole path end to end:

```bash
bash laptop/verify.sh
```

**What success looks like:** `ALL CHECKS PASSED`: Kafka topics exist,
the Spark master UI answers on http://localhost:8080, five test events
for `verify-customer-001` are produced, and a churn score for that
customer appears at
`curl http://localhost:8000/scores/verify-customer-001`. Also try
`curl http://localhost:8000/scores?limit=5` for the top-risk customers,
and http://localhost:9090 for Prometheus.

**If the Spark job fails** and you need the demo to work tonight, fall
back to the Python worker (same features and scoring, plain
kafka-python. It is the path the tests and the in-memory demo used):

```bash
docker compose -f laptop/docker-compose.full.yml stop spark-job
docker compose -f laptop/docker-compose.full.yml --profile python-worker up -d worker
bash laptop/verify.sh
```

`verify.sh` still passes: scores flow through the same topics either
way. Note which path you ran. For the resume, the Spark path is the
one that proves Spark Structured Streaming; the Python path proves
Kafka + the scoring logic, not Spark.

## 2. Path B: kind + Helm (after Path A works, ~10 min)

```bash
bash laptop/deploy-kind.sh
```

This creates (or reuses) a kind cluster called `streaming-churn`,
builds the app image, loads it into kind, installs the Helm chart,
waits for the pods, and exposes the API on NodePort 30080. Then:

```bash
MODE=kind bash laptop/verify.sh
```

**What success looks like:** all pods ready, topics exist, test
events produced, score visible at `curl http://localhost:30080/health`
and `curl http://localhost:30080/scores?limit=5`. If the NodePort
doesn't answer, `verify.sh` falls back to
`kubectl port-forward svc/churn-api 8000:80` automatically.

**Notes on the kind path:**
- It runs the **Python worker**, not the Spark job. The Spark job is
  a `spark-submit` workload; running it on Kubernetes needs a Spark
  operator or a manual `spark-submit --master k8s://...`, which is a
  separate step. Path A is where Spark is proven.
- Kafka topics are auto-created by the broker on first use
  (default `auto.create.topics.enable=true`).
- The API's HPA needs a metrics server, which kind does not install
  by default. The HPA will sit at "unknown" metrics. That is
  expected and does not block the pods.

## 3. The three most likely failures

**1. Docker Desktop memory (most likely).**
Symptom: Spark worker or Kafka container keeps restarting, or
`docker compose ps` shows `OOMKilled` / `Exit 137`.
Fix: Docker Desktop > Settings > Resources > Memory to 8 GB, Apply &
Restart, then `docker compose -f laptop/docker-compose.full.yml up -d`
again. (Exit 137 = the kernel killed the container for memory.)

**2. Port already in use.**
Symptom: `Bind for 0.0.0.0:9092 failed: port is already allocated`, or
a service fails its healthcheck.
Fix: find it with `netstat -ano | findstr :9092` (PowerShell) and stop
that process. Common culprits are an old Kafka, another Docker stack,
or a previous run of this same stack. Then `docker compose down` and
`up` again. For kind, `kind delete cluster --name streaming-churn`
resets it fully.

**3. Spark Kafka package download (needs internet).**
Symptom: `spark-job` logs show `Could not resolve dependencies` /
`Failed to fetch org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1`
or a Maven Central timeout.
Fix: check internet access from Docker (the container must reach
repo1.maven.org). Retry once. Maven Central is occasionally slow.
If it persists, the package version is the guess to check: it must
match Spark 3.5.1 / Scala 2.12. Do **not** switch to a different
Spark version without also changing the package version and the
`apache/spark` image tag together (all three must be 3.5.1).

**4. pip cannot find a package version (stale package index).**
Symptom: `Could not find a version that satisfies the requirement
lightgbm==...` or `pandas==...`, with the version list ending below
the pinned version, even though the version exists on PyPI. Hit twice
on Dec 9, 2026 (lightgbm 4.7.0, then pandas 2.1.4).
Fix: the Dockerfiles and requirements.txt now use version ranges
instead of exact pins, so pip installs the newest version the index
it reaches actually offers. Just `git pull` and rebuild. If it still
fails on a different package, paste the error: the ranges should
absorb it, but a new pin may need loosening the same way.

**5. Kafka container errors / never becomes healthy.**
Symptom: `dependency failed to start: container churn-kafka is
unhealthy`, kafka-init/spark-job/producer/api never start.
Two different causes, check `docker logs churn-kafka` first:
(a) Kafka never starts / container exits: the KRaft `CLUSTER_ID` in
`laptop/docker-compose.full.yml` must be exactly 22 characters of
base64url (a UUID encoded without padding). A readable name like
`churn-cluster-01` makes Kafka refuse to start. The file now has a
valid generated ID; keep it stable across restarts.
(b) Kafka DID start (`Kafka Server started` in the logs, container
running, exit 0) but is still marked unhealthy: the healthcheck was
`kafka-topics.sh`, a JVM process that takes longer to start than the
5s timeout, so every check timed out. Fixed by checking a TCP
connect to port 9092 instead, the same pattern as the Spark
services. Listing topics is verify.sh's job, not the healthcheck's.
(c) kafka-init exits 127: the bare `kafka-topics.sh` name is not on
PATH in apache/kafka:3.8.0 (verified against the image config: PATH
has no kafka directory), so the shell reports command not found. All
kafka script calls now use the full path `/opt/kafka/bin/kafka-
topics.sh` (and `kafka-console-producer.sh` in verify.sh), in the
compose files, verify.sh, and the k8s/Helm manifests. The k8s
readiness probe is a TCP socket check for the same reason. The same
invalid `churn-cluster-01` ID was also in docker-compose.yml and the
k8s/Helm manifests; all now use the valid generated ID.
Also fixed Dec 9: verify.sh had a misplaced quote that broke the
whole script (`bash -n` failed); it parses clean now.
Also note the advertised listener is `kafka:9092` (the compose
service name), not `localhost:9092`: after bootstrap, every client
reconnects to the advertised listener, and `localhost` from another
container means that container itself.

**6. Spark job dies: LightGBM "Model format error, expect a tree here."**
Symptom: `spark-job` logs are full of `[LightGBM] [Fatal] Model
format error, expect a tree here. met ...` followed by
`terminate called after throwing an instance of 'std::runtime_error'`,
and the container exits (restart on-failure gives up after 3 tries).
Cause: the model file `models/churn_model.txt` has CRLF line endings.
LightGBM's C++ parser cannot parse CRLF model files. A Windows
checkout (git autocrlf) produces CRLF. Reproduced Dec 9, 2026: the
LF file loads fine (39 trees), the CRLF copy fails with byte-identical
errors to the laptop run.
Fix: `.gitattributes` now forces LF for `*.txt` and all other text in
the repo. After pulling, re-checkout the model file so it is LF on
disk (`git checkout -- models/churn_model.txt`), then rebuild the
images (`docker compose ... up -d --build`): the model is baked into
the spark-job, api, producer and worker images, so a plain restart
keeps the bad copy. Belt and braces: `model.load_model` now
normalizes CRLF to LF before loading, so even a CRLF file loads
(covered by a regression test in `tests/test_model.py`).

**7. Spark job dies at startup: "Join between two streaming
DataFrames/Datasets is not supported in Update output mode"**
Symptom: `spark-job` logs show a Python traceback ending in
`pyspark.errors.exceptions.captured.AnalysisException: Join between
two streaming DataFrames/Datasets is not supported in Update output
mode, only in Append output mode`, at `query.start()`. The container
then restarts (Spark startup takes ~40s, so it can look "running" in
`docker ps` while it is really crash-looping). No batches ever run,
nothing is written to `churn-scores`, and `verify.sh` check 5 fails
with no score.
Cause: the original `spark_job.py` computed features with Spark SQL
windowed aggregations (30d + 7d windows) joined together. Spark
refuses stream-stream joins in Update mode. Append mode is not a fix:
it only emits a window once the watermark passes its end, 30 days
after the events, so no score would ever appear in a verify run.
Fix (Dec 9, 2026): the join is gone. `spark_job.py` now reads the
Kafka topic as a plain stream and computes features in Python on the
driver, in `foreachBatch`, using the same `FeatureStore` as the
plain-Python worker, so both paths produce identical vectors. Spark
still owns the Kafka source, micro-batching, offset checkpointing and
the Kafka sink. The driver-side state is a documented limitation in
the file: it is lost on driver restart (offsets resume from the
checkpoint). The production pattern is `mapGroupsWithState` with
Spark's state store.

Other useful commands:
```bash
docker compose -f laptop/docker-compose.full.yml logs --tail=100 spark-job
docker compose -f laptop/docker-compose.full.yml logs --tail=50 kafka
kubectl get pods -l app=streaming-churn
kubectl logs -l app=streaming-churn,component=worker --tail=100
```

## 4. Tear down

```bash
# compose path
docker compose -f laptop/docker-compose.full.yml down

# kind path
kind delete cluster --name streaming-churn
```

## 5. What to record tonight (for the resume)

After a green `verify.sh`, note down:
- Which path ran: compose (Spark job) and/or kind (Python worker).
- The Spark master UI screenshot (http://localhost:8080) and the
  `curl http://localhost:8000/scores?limit=5` output. These are the
  proof the stack really ran.
- Any fix you had to make (e.g. a version change, a memory bump).
  Those fixes belong in the repo and in the README's "actually run"
  section, replacing the "not executed" caveat with what you observed.

## Known guesses tonight's run will confirm or correct

- `apache/spark:3.5.1` as the Spark image, with
  `/opt/spark/bin/spark-submit` and `/opt/spark/bin/spark-class` at
  those paths, and `pip install` working as root in that image
  (Dockerfile.spark). If the image layout differs, the build or the
  submit command is the first thing to adjust.
- `libgomp1` is the only system library LightGBM needs in that image.
- Kafka connector `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1`.
- The `kind` NodePort mapping (30080/30092) works through Docker
  Desktop on Windows; if it doesn't, `kubectl port-forward` is the
  fallback and `verify.sh` uses it automatically in kind mode.
- Spark worker at 1 core / 1 GB and the job at driver 1g / executor
  1g are enough for 1,000 events/sec of synthetic data. If the job
  lags (scores appear minutes late), raise the worker memory first.
