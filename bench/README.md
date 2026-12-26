# Benchmark methodology

The archived CSVs contain results from the original experiments. Both clients share a gRPC stub across worker threads and choose random keys from 1 to 1,000,000. Each PUT sends 4 KiB. Each worker runs for 30 seconds per phase.

| Script | Workload | Archived data |
| --- | --- | --- |
| [bm1.py](bm1.py) | PUT phases followed by GET phases at 1, 2, 4, 8, 16 and 32 threads | [benchmark1.csv](benchmark1.csv) |
| [bm2.py](bm2.py) | PUT at eight threads, one cluster size per invocation | [benchmark2.csv](benchmark2.csv) |

Throughput divides attempted calls by elapsed wall time. Random GETs can miss, and repeated PUT keys can be rejected. Failed calls also contribute to p99 in the second experiment. The CSV stores p99 in seconds. The main README converts it to milliseconds.

To reproduce the workloads on a disposable cluster, run from the repository root after starting the servers. Both scripts write into the current directory. The first replaces its output and the second appends a row.

```sh
.venv/bin/python bench/bm1.py --cluster 127.0.0.1:50051
.venv/bin/python bench/bm2.py --cluster 127.0.0.1:50051 --nodeCount 3
```

Pass only the primary address. The node count labels the result. Configure the actual cluster separately and restart it between experiments for an empty store.
