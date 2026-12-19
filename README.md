# Citi Bike Big Data Project

This repository contains a local, single-computer environment for analyzing NYC Citi Bike trip data. Docker Compose runs Hadoop HDFS, Spark Standalone, and JupyterLab. The notebook downloads and checks the input data, loads it into HDFS, and runs the batch-cleaning pipeline.

> **Project status:** The repository currently provides the Part A environment and Task A1 cleaning pipeline. Tasks A2–A6 and the Kafka/Flink streaming work (Parts B and C) are documented as planned work in the notebook; they are not implemented by the current Compose setup. Starting the stack does not complete those tasks automatically.

## 1. What runs where

```text
Your browser ── JupyterLab :8888 ── Spark driver
                                      │
                       Spark master :7077 ── Spark worker
                                      │
                           HDFS NameNode :9000
                                      │
                              HDFS DataNode
```

All containers share a private Compose network and resolve one another by service name. HDFS uses `namenode:9000` inside that network. The browser interfaces are bound to your own computer only:

| Component | Local address | Purpose |
|---|---|---|
| JupyterLab | <http://localhost:8888> | Open and run `project.ipynb` |
| HDFS NameNode | <http://localhost:9870> | Inspect HDFS status and files |
| Spark master | <http://localhost:8080> | Inspect Spark applications and workers |
| Spark worker | <http://localhost:8081> | Inspect worker resources |

This is a learning cluster, not a production or fault-tolerant deployment. NameNode and DataNode run on the same machine and HDFS replication is 1. The Hadoop configuration disables HDFS permissions for this local setup. Do not expose these services to a public network.

## 2. Project files and data locations

- `compose.yaml` defines the five services: NameNode, DataNode, Spark master, Spark worker, and notebook.
- `docker/notebook.Dockerfile` builds the notebook image from the same pinned Spark image used by the Spark services and adds JupyterLab.
- `docker/hadoop/core-site.xml` and `hdfs-site.xml` configure HDFS for the Compose network.
- `project.ipynb` contains the pipeline explanations and code.
- `main.py` is currently empty; the runnable project workflow is in the notebook.

Docker named volumes persist downloaded/staged files and HDFS metadata and blocks. They are managed by Docker, not stored as ordinary project files. The notebook's `/workspace/data` path is in the `trip-staging` volume. Raw input and processed results are stored in HDFS under `/citibike/`.

## 3. Requirements

Install and start Docker Desktop with its Linux container engine enabled. Docker Compose v2 is included with current Docker Desktop installations. You also need a browser and internet access for the initial Citi Bike archive downloads.

The seven source archives and extracted CSV files require about 4.9 GB of storage. Allow additional room for Docker images, HDFS copies, Spark temporary data, and the cleaned Parquet output. The Compose services have memory limits totaling about 10 GB, so configure Docker Desktop with enough memory and disk space. On Windows, keep the repository in a location shared with Docker Desktop; the configured project path is mounted into the notebook container.

Confirm Docker is running in PowerShell:

```powershell
docker --version
docker compose version
```

## 4. Get the project

If you already have this repository on your computer, open PowerShell in its folder. Otherwise clone your GitHub repository and enter the cloned directory:

```powershell
git clone https://github.com/YOUR-USERNAME/YOUR-REPOSITORY.git
cd YOUR-REPOSITORY
```

Replace the example URL and folder name with your own. All Docker Compose commands below must be run from the directory containing `compose.yaml`.

## 5. Build and start the system

First validate the Compose file. Then build the notebook image and start all services in the background:

```powershell
docker compose config
docker compose up --build -d
docker compose ps
```

The first build downloads the Spark and Hadoop images and installs JupyterLab, so it can take a while. In `docker compose ps`, the services should eventually show as running. A service may need a short time to initialize after Compose starts it.

If a service is not running, inspect its logs:

```powershell
docker compose logs --tail 100 namenode
docker compose logs --tail 100 datanode
docker compose logs --tail 100 spark-master
docker compose logs --tail 100 spark-worker
docker compose logs --tail 100 notebook
```

Open <http://localhost:8888> and sign in with the default local token:

```text
local-citibike-token
```

This token is intended only for local use. To choose another token, set `JUPYTER_TOKEN` in the PowerShell window before starting Compose, for example:

```powershell
$env:JUPYTER_TOKEN = "choose-a-local-token"
docker compose up --build -d
```

The token setting applies to commands in that PowerShell window. The default setup binds Jupyter to localhost, not to other computers on the network.

## 6. Download and prepare the input data

Open `project.ipynb` in JupyterLab. Read the setup and Part A sections, then run the download and extraction code cell (the section titled **Part A – download and extract the monthly data**). It downloads the January–July 2025 NYC trip archives from Citi Bike, verifies archive sizes and SHA-256 checksums, extracts the CSV parts, skips `JC-` (Jersey City) files, and writes a manifest to `/workspace/data/manifest.json`.

The notebook expects all seven months and 29 NYC CSV parts, around 4.9 GB of extracted CSV data. The first download needs internet and can take time. The staging volume persists across container restarts, so an already downloaded archive is reused. If the cell reports a failed or mismatched download, inspect the error and rerun after resolving it; the code supports resuming partial downloads.

After download completes, check the printed totals and manifest before proceeding. The notebook's documented expected totals are 4,903,096,807 archive bytes and 4,903,092,709 extracted CSV bytes. This data remains in Docker's named staging volume rather than being committed into Git.

## 7. Load raw CSVs into HDFS

The download cell extracts month folders under `/workspace/data/extracted/2025-MM/`. The NameNode container can see that staging volume read-only. From PowerShell in the project directory, copy each month's CSVs into its matching HDFS partition:

```powershell
1..7 | ForEach-Object {
    $month = $_.ToString("00")
    docker compose exec -T namenode hdfs dfs -mkdir -p "/citibike/raw/2025/month=$month"
    docker compose exec -T namenode sh -lc "hdfs dfs -put /workspace/data/extracted/2025-$month/*.csv /citibike/raw/2025/month=$month/"
}
```

Check that all seven month folders and 29 files arrived:

```powershell
docker compose exec -T namenode hdfs dfs -ls -R /citibike/raw/2025
docker compose exec -T namenode hdfs dfs -du -s /citibike/raw/2025
```

The expected raw byte total is 4,903,092,709. `hdfs dfs -put` fails if a destination file with the same name already exists. If that happens, inspect the destination and the notebook manifest before deciding how to recover; do not delete HDFS data blindly.

## 8. Run the Spark batch cleaning (Task A1)

In JupyterLab, run the notebook cells in order through **Part A, Task A1 – read, derive, and clean trips**. The notebook checks the manifest, file sizes, and CSV headers before creating a Spark session connected to `spark://spark-master:7077`.

Spark reads the raw HDFS data, interprets timestamps in `America/New_York`, derives trip duration, Haversine distance, hour, weekday/weekend, date, and speed, then labels and removes invalid trips. The documented rejection rules are: invalid timestamps or end time not after start; duration below 1 minute or above 24 hours; missing station IDs; missing or out-of-range coordinates; and speed above 40 km/h. Rules are applied in order, so each rejected row is counted once.

Valid trips are written as Parquet partitioned by `trip_date` to:

```text
hdfs://namenode:9000/citibike/cleaned/trips
```

The write is intentionally protected against overwriting an existing output. On a successful first run, the notebook reads the saved Parquet data back and checks that its row count matches the cleaning result. The notebook records a previously completed run of 25,121,550 raw rows, 86,135 rejected rows, and 25,035,415 retained rows. Those are reference results; a fresh run should use the counts it actually prints.

Tasks A2–A6 in the current notebook are explanatory plans. They describe station net flow, hourly demand, route rankings, bike-type comparison, and saving analytical outputs, but their implementation cells still need to be added. Kafka, Flink, the replay producer, and Spark/Flink reconciliation (Parts B and C) are also future work and are not started by this Compose file.

## 9. Stop, restart, and inspect the system

Stop the containers while keeping the named volumes and all downloaded/HDFS data:

```powershell
docker compose down
```

Start them again later with:

```powershell
docker compose up -d
```

Follow logs for a service while it runs:

```powershell
docker compose logs -f notebook
```

Press `Ctrl+C` to stop following logs; this does not stop the containers. To stop the stack, run `docker compose down` in another prompt or after leaving the log view.

**Keep HDFS volumes for normal restarts.** Do not run `docker compose down -v` as routine cleanup: `-v` deletes the named volumes, including downloaded staging data and HDFS files. Do not reformat the NameNode as a routine fix; formatting can make existing HDFS data inaccessible. If startup fails, inspect service logs first.

## 10. Troubleshooting

- **Docker command cannot connect:** Start Docker Desktop and wait until its engine is ready, then retry `docker compose ps`.
- **Port already in use:** The UI ports are `8888`, `9870`, `8080`, and `8081`, bound to localhost. Find and stop the conflicting local process, or deliberately change the host side of the port mapping in `compose.yaml`.
- **A container keeps restarting:** Use `docker compose ps` and `docker compose logs --tail 100 SERVICE` (replace `SERVICE` with the Compose service name).
- **Spark cannot reach HDFS or the Spark master:** Run the notebook and services through Compose, check that the NameNode and Spark master/worker are healthy, and use the configured internal service addresses. Addresses such as `namenode:9000` work inside the Compose network, not directly from Windows.
- **Notebook cannot find staged data:** Confirm the download cell completed and wrote `/workspace/data/manifest.json`; this path is in the shared staging volume.
- **HDFS says a file already exists:** The raw data may already have been copied. Inspect it using `hdfs dfs -ls` and compare with the manifest instead of blindly overwriting it.
- **Cleaned output already exists:** The notebook avoids replacing it. Verify the existing Parquet output and row count before deciding whether to keep it or perform a deliberate reset.
- **Out of disk or memory:** The full input is large. Check Docker Desktop's available disk and memory, close unrelated workloads, and inspect Spark and container logs. Do not remove named volumes unless you intend to discard the stored data.

## 11. Useful HDFS commands

Run HDFS commands through the NameNode container, for example:

```powershell
docker compose exec -T namenode hdfs dfs -ls /
docker compose exec -T namenode hdfs dfs -ls -R /citibike
docker compose exec -T namenode hdfs dfs -du -s /citibike/raw/2025
docker compose exec -T namenode hdfs dfs -du -s /citibike/cleaned/trips
```

To download a small result from HDFS to the NameNode container, use `hdfs dfs -get` with a destination in a directory shared with your host or notebook. Avoid copying the full raw dataset into the repository.

## 12. Git and large data

The `.dockerignore` file excludes local `data/`, `reports/`, CSV/ZIP files, virtual environments, and notebook checkpoints from the Docker build context. It does not itself control what Git tracks. Before committing, inspect `git status` and ensure downloaded data, credentials, and generated output are not staged. The intended source artifacts are the Compose/configuration files and notebook, not the multi-gigabyte source data.
