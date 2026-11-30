import grpc
from concurrent import futures
import threading
import heapq
import lamport_mutex_pb2
import lamport_mutex_pb2_grpc


class ResourceCoordinatorServicer(lamport_mutex_pb2_grpc.ResourceCoordinatorServicer):
    def __init__(self):
        self.clock = 0  # Server's own Lamport logical clock
        self.lock = threading.Lock()
        # Condition variable allows threads to wait efficiently until the resource is freed
        self.condition = threading.Condition(self.lock)
        # Min-heap storing tuples of (request_timestamp, process_id).
        # Python compares tuples element-by-element, automatically sorting by lowest
        # Lamport timestamp first and breaking ties alphabetically by process_id.
        self.waiting_queue = []
        self.current_holder = None  # Tracks which process currently holds the resource

    def _update_clock(self, received_ts):
        """Applies the Lamport receive rule: C = max(C_local, C_received) + 1."""
        self.clock = max(self.clock, received_ts) + 1
        return self.clock

    def RequestAccess(self, request, context):
        with self.condition:
            # 1. Update server clock upon receiving the request message
            ts = self._update_clock(request.timestamp)
            entry = (request.timestamp, request.process_id)

            # 2. Push the request into the Lamport priority queue
            heapq.heappush(self.waiting_queue, entry)

            print(f"[Server Clock: {ts}] {request.process_id} requested resource "
                  f"(req_ts={request.timestamp}). Queue: {self.waiting_queue}")

            # 3. Block this RPC thread until TWO conditions are met:
            #    a) No other process is currently in the critical section (current_holder is None)
            #    b) This request is at the very front of the priority queue (waiting_queue[0] == entry)
            while self.current_holder is not None or self.waiting_queue[0] != entry:
                self.condition.wait()

            # 4. Pop the request from the queue and assign ownership
            heapq.heappop(self.waiting_queue)
            self.current_holder = request.process_id

            # 5. Increment server clock before sending the grant reply
            ts = self._update_clock(self.clock)

            print(f"[Server Clock: {ts}] GRANTED resource to {request.process_id}")
            return lamport_mutex_pb2.AccessResponse(
                granted=True,
                server_timestamp=ts,
                message=f"Access granted to {request.process_id}"
            )

    def ReleaseAccess(self, request, context):
        with self.condition:
            # 1. Update server clock upon receiving the release message
            ts = self._update_clock(request.timestamp)

            # 2. Verify that the releasing process actually holds the resource
            if self.current_holder == request.process_id:
                print(f"[Server Clock: {ts}] {request.process_id} RELEASED resource.")
                self.current_holder = None
                # Wake up all waiting RequestAccess threads so the next highest-priority
                # process in the heap can acquire the lock
                self.condition.notify_all()

            return lamport_mutex_pb2.ReleaseResponse(server_timestamp=ts)


def serve():
    # Create a multi-threaded gRPC server capable of handling concurrent client requests
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    lamport_mutex_pb2_grpc.add_ResourceCoordinatorServicer_to_server(
        ResourceCoordinatorServicer(), server
    )
    server.add_insecure_port('[::]:50051')
    print("Resource Coordinator Server running on port 50051...")
    server.start()
    server.wait_for_termination()


if __name__ == '__main__':
    serve()
