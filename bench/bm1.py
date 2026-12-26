import grpc
import time
import random
import string
import concurrent.futures
import sys
import os

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
import objectstore_pb2
import objectstore_pb2_grpc
import csv


OBJECT_SIZE = 4 * 1024  # 4 KiB


def stub(cluster_address):
    channel = grpc.insecure_channel(cluster_address)
    stub = objectstore_pb2_grpc.ObjectStoreStub(channel)
    return stub


def get_operation(stub):

    key = f"{random.randint(1, 1000000)}"

    try:
        stub.Get(objectstore_pb2.GetRequest(key=key))
        return 1  # Operation was successful
    except Exception as e:
        return 0  # Operation failed


def put_operation(stub):

    key = f"{random.randint(1, 1000000)}"
    value = b"a" * OBJECT_SIZE  # 4 KiB of data

    try:
        stub.Put(objectstore_pb2.PutRequest(key=key, value=value))
        return 1  # Operation was successful
    except Exception as e:
        return 0  # Operation failed


def run_single_client(stub, operation, duration=30):

    totalOps = 0
    start_time = time.time()
    while time.time() - start_time < duration:
        if operation == "get":
            get_operation(stub)
            totalOps += 1
        else:
            put_operation(stub)
            totalOps += 1

    return totalOps


def run_workload(concurrency_level, stub, operation):

    totalOps = 0
    with concurrent.futures.ThreadPoolExecutor(
        max_workers=concurrency_level
    ) as executor:
        futures = []
        for i in range(concurrency_level):
            future = executor.submit(run_single_client, stub, operation)
            futures.append(future)
        for f in concurrent.futures.as_completed(futures):
            totalOps += f.result()

    return totalOps


def main(cluster_address):

    my_stub = stub(cluster_address)

    concurrency_levels = [1, 2, 4, 8, 16, 32]
    results = []

    for operation in ["put", "get"]:
        for level in concurrency_levels:
            print(
                f"Running workload with {level} client threads... for operation {operation}"
            )
            start = time.time()
            totalOps = run_workload(level, my_stub, operation)
            end = time.time()
            duration = end - start
            ops_per_second = totalOps / duration
            results.append(
                {
                    "operation": operation,
                    "concurrency_level": level,
                    "total_operations": totalOps,
                    "duration_seconds": duration,
                    "ops_per_second": ops_per_second,
                }
            )
    with open("benchmark1.csv", "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=results[0].keys())

        writer.writeheader()  # writes header row
        writer.writerows(results)  # writes all data rows


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--cluster", required=True, help="Address of the cluster to connect to"
    )
    args = parser.parse_args()

    main(args.cluster)
