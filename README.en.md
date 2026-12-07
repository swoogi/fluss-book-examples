# Labs for Apache Fluss: A Practical Guide

*Building an Order Pipeline with Flink SQL* by Jungwook Song.

[View the book on Leanpub](https://leanpub.com/flussguide) · [한국어 안내](README.md)

## Prepare your terminal

Download the ZIP linked in the book and extract the entire archive. On macOS, use a folder under your home directory that Colima can access. On Windows, extract it under your Ubuntu home directory in WSL 2 and run the commands in the Ubuntu terminal. Open the extracted folder that contains this README and the `examples/` directory. This is the starting directory for every chapter.

Use a local Linux Docker engine with Docker Compose, Buildx, Bash and Python 3. Some later labs also use `curl` and `rg` (ripgrep). The book uses Fluss 1.0.0, Flink 2.3.0 and Java 17. The Paimon lab uses Paimon 2.0.0. The Flink SQL client and Java tools run inside containers. The first lab was tested with four CPUs and about 7.7 GiB available to Docker.

```sh
docker info
docker compose version
docker buildx version
python3 --version
(cd examples/restructure/first-storage && docker compose config --quiet)
```

The last command checks the first lab's configuration and leaves your terminal at the archive root. A successful check produces no output.

## Run the first lab

Start at the archive root. In Chapter 2 you write the same orders to two tables. After each write, wait for the observation to finish before moving to the next input.

```sh
cd examples/restructure/first-storage
mkdir -p results
run_dir=$(mktemp -d "$PWD/results/run.XXXXXXXX")
printf '%s\n' "$run_dir"
docker compose build jobmanager
docker compose up -d --no-build
python3 check.py ready --evidence "$run_dir"
./run-sql.sh sql/01-create.sql
python3 check.py observe --stage empty --evidence "$run_dir"
./run-sql.sh sql/02-insert-created.sql
python3 check.py observe --stage created --evidence "$run_dir"
```

The check compares every returned row with the chapter’s expected orders and fails on missing or extra rows. Both tables should now contain two orders. Follow Chapter 2 from the payment step (`sql/03-insert-paid.sql`). After payment and cancellation, the log holds four events and the primary key table holds two current rows. After deleting the cancelled order, its events remain in the log and only the paid order has a current row.

## Find a chapter

Chapter 1 introduces the storage model. Chapters 2–12 each have their own lab. Start each chapter at the archive root, run its first `cd` once, and stay in that lab directory through cleanup.

| Chapter | Lab directory | What to observe |
| --- | --- | --- |
| 2 | [first-storage](examples/restructure/first-storage/) | Order history and current rows after an update or delete |
| 3 | [order-pipeline](examples/restructure/order-pipeline/) | The row that survives out-of-order input |
| 4 | [lookup-freshness](examples/restructure/lookup-freshness/) | Which customer tier appears with and without a lookup cache |
| 5 | [checkpoint-recovery](examples/restructure/checkpoint-recovery/) | SQL state and source position after recovery |
| 6 | [storage-layout](examples/restructure/storage-layout/) | Bucket assignment and the scope of a read |
| 7 | [storage-lifecycle](examples/restructure/storage-lifecycle/) | Rows, changelog records and snapshots after deletion |
| 8 | [remote-log](examples/restructure/remote-log/) | Reading a log after its local copy disappears |
| 9 | [lakehouse-union](examples/restructure/lakehouse-union/) | Lake-only and union reads while tiering is paused |
| 10 | [observability](examples/restructure/observability/) | The backlog growing and clearing as tiering stops and resumes |
| 11 | [storage-restart](examples/restructure/storage-restart/) | Stored rows after restarting a TabletServer |
| 12 | [load-comparison](examples/restructure/load-comparison/) | Throughput, latency and row integrity across repeated runs |

In Chapter 10, use `./compose.sh` for Compose commands so the lab loads its monitoring configuration. With the lab running, open Grafana at `http://127.0.0.1:13001`. Sign in as `admin` with the local lab password `local-e1-only`. Open the E1 dashboard, select UTC and use the observation timestamps to set the time range. In the pending log records panel, look for the `orders_latest / bucket 0` series. It rises while tiering is paused and returns to zero after the lake catches up.

From the archive root, run `python3 -m unittest discover -s tools/quality/tests` to check how the lab commands handle unexpected SQL rows, reordered recovered events, and late responses. For a run against real services, follow the commands in the chapter.

## Finish a lab

Save any logs and observations you want to keep before cleanup. For example, from the Chapter 2 lab directory:

```sh
docker compose logs --no-color > "$run_dir/containers.log"
./cleanup.sh
cd ../../..
```

Use the cleanup command in the chapter for other labs. For example, Chapter 8 passes its manual result folder to `./cleanup.sh "$evidence"` and starts its optional regression with a separate result folder.

Each chapter's `cleanup.sh` removes its containers, network and lab data volumes. Files you saved on the host remain available. The final `cd` returns you to the archive root for the next chapter.
