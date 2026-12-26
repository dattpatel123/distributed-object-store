# Distributed Object Store

A Python service that stores binary objects in memory and replicates writes over gRPC. Run one node to try the API or three to see how replication affects write latency.

## How a write works

```mermaid
sequenceDiagram
    participant C as Client
    participant P as Primary
    participant A as Replica A
    participant B as Replica B
    C->>P: Put(photo, bytes)
    par Parallel replication
        P->>A: ApplyWrite
        A-->>P: Acknowledge
    and
        P->>B: ApplyWrite
        B-->>P: Acknowledge
    end
    P->>P: Count votes including primary
    P-->>C: OK or UNAVAILABLE
```

Each node sorts the same list of addresses and picks the first as the fixed primary. The primary serializes PUT, UPDATE and DELETE with a mutex and sends each change to the replicas in parallel. It waits for all calls to finish, then checks for a majority. In a three-node cluster, the primary and one replica are enough for success.

Reads go directly to the node you specify. Use the primary for the most current view. A replica that misses a write can serve stale data.

## Quickstart

Use Python 3.11–3.13 and a POSIX shell. From the repository root, generate the Python bindings from [objectstore.proto](objectstore.proto).

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. objectstore.proto
python server.py --listen 127.0.0.1:50051 --cluster 127.0.0.1:50051
```

In a second terminal, open the same directory and send a sequence of commands.

```sh
.venv/bin/python cli.py --cluster 127.0.0.1:50051 <<'EOF_COMMANDS'
put greeting hello
get greeting
update greeting goodbye
list
stats
delete greeting
EOF_COMMANDS
```

The first read returns `hello`. After the update, `list` shows a seven-byte object. The final command removes it. Use single-word values in the CLI. The gRPC API accepts binary values up to 1 MiB.

### Try three nodes

Stop the single server first. In three separate terminals, run the following block with a different `PORT` in each, using 50051, 50052 and 50053.

```sh
PORT=50051
CLUSTER=127.0.0.1:50051,127.0.0.1:50052,127.0.0.1:50053
.venv/bin/python server.py --listen 127.0.0.1:$PORT --cluster "$CLUSTER"
```

Write to the primary and read from a replica.

```sh
echo 'put greeting hello' | .venv/bin/python cli.py --cluster 127.0.0.1:50051
echo 'get greeting' | .venv/bin/python cli.py --cluster 127.0.0.1:50052
```

## Historical performance

The [write experiment](bench/benchmark2.csv) used eight client threads sending 4 KiB PUT requests for 30 seconds per configuration.

| Nodes | PUT requests/s | p99 latency |
| ---: | ---: | ---: |
| 1 | 2,980 | 5.1 ms |
| 2 | 348 | 26.8 ms |
| 3 | 272 | 37.4 ms |

The separate [concurrency experiment](bench/benchmark1.csv) swept 1–32 client threads. GET traffic peaked at 2,895 requests/s with four threads and reached 2,353 requests/s with 32.

Both scripts count all attempts, including missing keys and duplicate inserts. The rates describe request volume. The CSV files do not record success rates. See [benchmark methodology](bench/README.md) for details.

## Limitations

This is an in-memory prototype for trusted local networks. Restarting a node clears its data. There is no leader election, automatic catch-up, authentication or rollback. A failed write can leave partial changes, including a local PUT on the primary. Replication calls have no deadline, so a slow peer can delay other writes.

## Code guide

- [server.py](server.py) handles storage, replication and per-node statistics.
- [objectstore.proto](objectstore.proto) defines the public RPCs and the internal replication message.
- [cli.py](cli.py) reads one command per line. The `reset` command clears objects and counters across the cluster.
