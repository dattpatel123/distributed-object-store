import grpc
import objectstore_pb2
import objectstore_pb2_grpc
import sys
import argparse


def put(key, value):
    try:
        stub.Put(objectstore_pb2.PutRequest(key=key, value=value))
        print("Put successful")

    except Exception as e:
        print(f"Put Error: {e}")


def get(key):
    try:
        print(stub.Get(objectstore_pb2.GetRequest(key=key)))
        print("Get successful")
    except Exception as e:
        print(f"Get Error: {e}")


def delete(key):
    try:
        stub.Delete(objectstore_pb2.DeleteRequest(key=key))
        print("Delete successful")
    except Exception as e:
        print(f"Delete Error: {e}")


def update(key, value):
    try:
        stub.Update(objectstore_pb2.UpdateRequest(key=key, value=value))
        print("Update successful")
    except Exception as e:
        print(f"Update Error: {e}")


def list():
    try:
        l = stub.List(objectstore_pb2.google_dot_protobuf_dot_empty__pb2.Empty())
        if len(l.entries) > 0:
            print(l)
        else:
            print("List is empty")

        print("List successful")
    except Exception as e:
        print(f"List Error: {e}")


def stats():
    try:
        print_stats(
            stub.Stats(objectstore_pb2.google_dot_protobuf_dot_empty__pb2.Empty())
        )
        print("Stats successful")
    except Exception as e:
        print(f"Stats Error: {e}")


def reset():
    try:
        stub.Reset(objectstore_pb2.google_dot_protobuf_dot_empty__pb2.Empty())
        print("Reset successful")
    except Exception as e:
        print(f"Reset Error: {e}")


def print_stats(resp: objectstore_pb2.StatsResponse):

    print(f"Live Objects: {resp.live_objects}")
    print(f"Total Bytes: {resp.total_bytes}")
    print(f"Puts: {resp.puts}")
    print(f"Gets: {resp.gets}")
    print(f"Deletes: {resp.deletes}")
    print(f"Updates: {resp.updates}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--cluster", required=True)
    args = parser.parse_args()

    channel = grpc.insecure_channel(args.cluster)
    stub = objectstore_pb2_grpc.ObjectStoreStub(channel)
    for line in sys.stdin:
        line = line.strip()
        cmd = line.split()
        if cmd[0] == "put":
            put(cmd[1], cmd[2].encode())
        elif cmd[0] == "get":
            get(cmd[1])
        elif cmd[0] == "delete":
            delete(cmd[1])
        elif cmd[0] == "update":
            update(cmd[1], cmd[2].encode())
        elif cmd[0] == "list":
            list()
        elif cmd[0] == "stats":
            stats()
        elif cmd[0] == "reset":
            reset()
