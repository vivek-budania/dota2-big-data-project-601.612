# Analyzing Dota 2 Match Dynamics with Apache Spark

Vivek Budania and Sreekantha Sreekar · EN.601.612 Big Data Systems · Option B

The optimized application is [`phase3/after/dota2_project.py`](phase3/after/dota2_project.py). The baseline uses the same four analyses in [`phase3/before/dota2_project.py`](phase3/before/dota2_project.py). The launcher, `main.py`, selects a version, stages the files for Docker, submits a query to Spark, and checks its output against the recorded answer. Spark reads from and writes to MinIO as Parquet.

## Run the application

Start Docker Desktop or a Docker engine with Compose. From this folder, set up the pinned input and build the images. The download is about 4.38 GB. Docker images, uploaded objects, and Spark shuffle need additional free space.

```sh
python3 -m venv .venv
source .venv/bin/activate
python -m pip install requests==2.32.5 pyarrow==21.0.0
python scripts/data.py download
bash docker/scripts/setup_env.sh
docker compose --project-directory docker -f docker/compose.yaml build spark-master minio
```

Use the launcher from this folder. Run one query at a time. Substitute `1`, `2`, or `4` to run another question.

```sh
python3 main.py before 3
python3 main.py after 3
```

On a system where the default staging path is unavailable, set `BETTY_BIND_ROOT` to a writable directory outside the project folder. The launcher starts the Compose services and prints runtime, shuffle writes, disk spill, and the Spark History link. It saves new run records under `docker-runtime/live/`. The live driver UI is at `http://localhost:4040/` and Spark History is at `http://localhost:18080/`.

## Evidence

- [Benchmark measurements](phase3/comparison/measurements.md) cover three baseline and three optimized runs per query, 24 runs in total. [Output validation](phase3/comparison/validation.json) records the answer checks.
- [Baseline evidence](phase3/before/results/) and [optimized evidence](phase3/after/results/) contain the first run's `.explain()` plan, executed plan, Spark UI screenshot, metrics, and query result for each version. The launcher uses the baseline results for its live answer checks.
- [Executed plan diffs](phase3/comparison/plans/) show the broadcast changes in Q1, Q2, and Q4 and the partitioning change in Q3. The Q3 evidence also includes screenshots of the [baseline plan](phase3/before/results/q3/run-1/plan-screenshot.png) and [optimized plan](phase3/after/results/q3/run-1/plan-screenshot.png).
- Benchmark charts show [median runtime](figures/benchmark-runtime.png) and [disk spill and shuffle writes](figures/benchmark-spill-shuffle.png). The latter rounds small nonzero values to 0.0 GB. The measurements table lists the exact values at the shown precision.
- The [Betty dataset](https://huggingface.co/datasets/wolframko/betty-dota2) is pinned in [`config/data-manifest.json`](config/data-manifest.json). The loader verifies file checksums and row counts. The input contains 189,040,980 snapshot rows and 9,385 match records. The setup commands download the data and generate local credentials.

## Architecture and query results

- [Pipeline and storage diagram](figures/architecture.png)
- Q1 comebacks [chart](figures/q1-comebacks.png) · [results](phase3/after/results/q1/run-1/result.json)
- Q2 kills versus wealth [chart](figures/q2-opposing-leaders.png) · [results](phase3/after/results/q2/run-1/result.json)
- Q3 lead reversals [chart](figures/q3-lead-reversals.png) · [results](phase3/after/results/q3/run-1/result.json)
- Q4 hero wealth rank [chart](figures/q4-hero-ranks.png) · [results](phase3/after/results/q4/run-1/result.json)

The Spark queries are from the team’s tested revision `9fb1ca94d667ddbe1f453387036e624282933ac8`. AI assisted with Phases 1–3 code, verification, and documentation.
