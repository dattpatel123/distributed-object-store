import grpc
import objectstore_pb2
import objectstore_pb2_grpc
from concurrent import futures
import argparse
import sys
import threading


class ObjectStoreService(objectstore_pb2_grpc.ObjectStoreServicer):
    def __init__(self, object_store, primary, replicas, id):
        self.object_store = object_store
        self.table_lock = threading.Lock()
        self.primary = primary
        self.replicas = replicas
        self.id = id
        self.stats = {
            "live_objects": 0,
            "total_bytes": 0,
            "puts": 0,
            "gets": 0,
            "deletes": 0,
            "updates": 0,
        }
        print("Node: ", self.id)
        print(f"Primary: {self.primary}")
        print(f"Replicas: {self.replicas}")

    def ApplyWrite(self, request, context):
        type = objectstore_pb2.WriteOpType.Name(request.type)
        key = request.key
        value = request.value
        if type == "PUT":
            with self.table_lock:
                self.object_store[key] = value
        elif type == "DELETE":
            with self.table_lock:
                if key in self.object_store:
                    del self.object_store[key]
        elif type == "UPDATE":
            with self.table_lock:
                if key in self.object_store:
                    self.object_store[key] = value
        elif type == "RESET":
            with self.table_lock:
                self.object_store.clear()
                for k in self.stats:
                    self.stats[k] = 0

        return objectstore_pb2.google_dot_protobuf_dot_empty__pb2.Empty()

    def send_write_to_replica(self, replica, type, key, value=None):
        try:
            with grpc.insecure_channel(replica) as channel:
                stub = objectstore_pb2_grpc.ObjectStoreStub(channel)
                stub.ApplyWrite(
                    objectstore_pb2.WriteOp(type=type, key=key, value=value)
                )
                return 1
        except Exception as e:
            return 0

    def send_write_to_replicas(self, type, key, value=None):
        acknowledgements = 0
        with futures.ThreadPoolExecutor(max_workers=len(self.replicas)) as executor:
            futures_list = []
            for replica in self.replicas:
                future = executor.submit(
                    self.send_write_to_replica, replica, type, key, value
                )
                futures_list.append(future)
            for future in futures.as_completed(futures_list):
                acknowledgements += future.result()

        return acknowledgements

    def Get(self, request, context):
        key = request.key
        if key in self.object_store:
            self.stats["gets"] += 1
            context.set_code(grpc.StatusCode.OK)
            return objectstore_pb2.GetResponse(value=self.object_store[key])
        else:
            context.set_code(grpc.StatusCode.NOT_FOUND)
            return objectstore_pb2.GetResponse()

    def Put(self, request, context):
        if self.id != self.primary:
            context.set_code(grpc.StatusCode.FAILED_PRECONDITION)
            context.set_details("Writes must be sent to the primary node.")
            return objectstore_pb2.google_dot_protobuf_dot_empty__pb2.Empty()
        with self.table_lock:
            key = request.key
            value = request.value
            if key in self.object_store:
                context.set_code(grpc.StatusCode.ALREADY_EXISTS)
            elif not key.isascii() or len(key) > 128:
                context.set_code(grpc.StatusCode.INVALID_ARGUMENT)

            elif len(value) > 1048576:
                context.set_code(grpc.StatusCode.INVALID_ARGUMENT)
            elif len(key) == 0:
                context.set_code(grpc.StatusCode.INVALID_ARGUMENT)
            elif " " in key:
                context.set_code(grpc.StatusCode.INVALID_ARGUMENT)
            else:
                acknowledgements = 1
                majority = (len(self.replicas) + 1) // 2 + 1
                if len(self.replicas) > 0:
                    acknowledgements += self.send_write_to_replicas(
                        objectstore_pb2.WriteOpType.PUT, key, value
                    )

                self.stats["puts"] += 1
                self.object_store[key] = value
                if acknowledgements >= majority:
                    context.set_code(grpc.StatusCode.OK)
                else:
                    context.set_code(grpc.StatusCode.UNAVAILABLE)
                    context.set_details("Failed to replicate to majority of replicas.")

            return objectstore_pb2.google_dot_protobuf_dot_empty__pb2.Empty()

    def Delete(self, request, context):
        if self.id != self.primary:
            context.set_code(grpc.StatusCode.FAILED_PRECONDITION)
            context.set_details("Writes must be sent to the primary node.")
            return objectstore_pb2.google_dot_protobuf_dot_empty__pb2.Empty()
        with self.table_lock:
            key = request.key
            if key in self.object_store:
                acknowledgements = 1
                if len(self.replicas) > 0:
                    acknowledgements += self.send_write_to_replicas(
                        objectstore_pb2.WriteOpType.DELETE, key
                    )
                majority = (len(self.replicas) + 1) // 2 + 1
                if acknowledgements >= majority:
                    self.stats["deletes"] += 1
                    del self.object_store[key]
                    context.set_code(grpc.StatusCode.OK)

                else:
                    context.set_code(grpc.StatusCode.UNAVAILABLE)
                    context.set_details("Failed to replicate to majority of replicas.")

            else:
                context.set_code(grpc.StatusCode.NOT_FOUND)
            return objectstore_pb2.google_dot_protobuf_dot_empty__pb2.Empty()

    def Update(self, request, context):
        if self.id != self.primary:
            context.set_code(grpc.StatusCode.FAILED_PRECONDITION)
            context.set_details("Writes must be sent to the primary node.")
            return objectstore_pb2.google_dot_protobuf_dot_empty__pb2.Empty()

        with self.table_lock:
            key = request.key
            value = request.value
            if key not in self.object_store:
                context.set_code(grpc.StatusCode.NOT_FOUND)

            elif not key.isascii() or len(key) > 128:
                context.set_code(grpc.StatusCode.INVALID_ARGUMENT)

            elif len(value) > 1048576:
                context.set_code(grpc.StatusCode.INVALID_ARGUMENT)
            else:
                acknowledgements = 1
                if len(self.replicas) > 0:
                    acknowledgements += self.send_write_to_replicas(
                        objectstore_pb2.WriteOpType.UPDATE, key, value
                    )
                majority = (len(self.replicas) + 1) // 2 + 1
                if acknowledgements >= majority:
                    self.stats["updates"] += 1
                    self.object_store[key] = value
                    context.set_code(grpc.StatusCode.OK)
                else:
                    context.set_code(grpc.StatusCode.UNAVAILABLE)
                    context.set_details("Failed to replicate to majority of replicas.")

            return objectstore_pb2.google_dot_protobuf_dot_empty__pb2.Empty()

    def List(self, request, context):
        l = objectstore_pb2.ListResponse()
        for k, v in self.object_store.items():
            entry = objectstore_pb2.ListEntry(key=k, size_bytes=len(v))
            l.entries.append(entry)
        context.set_code(grpc.StatusCode.OK)
        return l

    def Reset(self, request, context):
        if self.id != self.primary:
            context.set_code(grpc.StatusCode.FAILED_PRECONDITION)
            context.set_details("Writes must be sent to the primary node.")
            return objectstore_pb2.google_dot_protobuf_dot_empty__pb2.Empty()
        acknowledgements = 1
        if len(self.replicas) > 0:
            acknowledgements += self.send_write_to_replicas(
                objectstore_pb2.WriteOpType.RESET, key="", value=b""
            )
        majority = (len(self.replicas) + 1) // 2 + 1
        if acknowledgements >= majority:
            self.object_store.clear()
            for k in self.stats:
                self.stats[k] = 0
            context.set_code(grpc.StatusCode.OK)
        else:
            context.set_code(grpc.StatusCode.UNAVAILABLE)
            context.set_details("Failed to replicate to majority of replicas.")

        return objectstore_pb2.google_dot_protobuf_dot_empty__pb2.Empty()

    def Stats(self, request, context):

        resp = objectstore_pb2.StatsResponse(
            live_objects=len(self.object_store),
            total_bytes=sum(len(v) for v in self.object_store.values()),
            puts=self.stats["puts"],
            gets=self.stats["gets"],
            deletes=self.stats["deletes"],
            updates=self.stats["updates"],
        )
        context.set_code(grpc.StatusCode.OK)

        return resp


def _valid_endpoint(ep: str) -> bool:
    parts = ep.split(":")
    if len(parts) != 2:
        return False
    host, port_str = parts
    if not host:
        return False
    if not port_str.isdigit():
        return False
    port = int(port_str)
    return 1 <= port <= 65535


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Start gRPC server")
    parser.add_argument(
        "--listen",
        type=str,
        required=True,
        help="Address to listen on (e.g., localhost:50051)",
    )
    parser.add_argument("--cluster", type=str, required=True)
    args = parser.parse_args()
    endpoints = sorted(e.lower().strip() for e in args.cluster.split(","))
    primary = endpoints[0]
    replicas = endpoints[1:]

    if not _valid_endpoint(args.listen):
        print(f"Invalid listen address: {args.listen}")
        exit()
    for ep in endpoints:
        if not _valid_endpoint(ep):
            print(f"Invalid cluster endpoint: {ep}")
            exit()

    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    objectstore_pb2_grpc.add_ObjectStoreServicer_to_server(
        ObjectStoreService({}, primary=primary, replicas=replicas, id=args.listen),
        server,
    )

    server.add_insecure_port(args.listen)
    server.start()
    server.wait_for_termination()
