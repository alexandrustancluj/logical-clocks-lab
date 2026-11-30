import grpc
import threading
import time
import random
import lamport_mutex_pb2
import lamport_mutex_pb2_grpc


class ProcessNode:
    def __init__(self, process_id, channel):
        self.process_id = process_id
        self.stub = lamport_mutex_pb2_grpc.ResourceCoordinatorStub(channel)
        self.clock = 0  # Each simulated node maintains its own independent Lamport clock

    def local_event(self, description):
        """Simulates an internal event and increments the process's Lamport clock."""
        self.clock += 1
        print(f"[{self.process_id} | Clock: {self.clock}] Local event: {description}")

    def run_lifecycle(self, iterations=2):
        for i in range(iterations):
            # Simulate independent local processing before needing the shared resource
            time.sleep(random.uniform(0.5, 2.0))
            self.local_event(f"Preparing task {i + 1}")

            # --- STEP 1: REQUEST CRITICAL SECTION ---
            # Increment local clock BEFORE sending a message (Lamport Send Rule)
            self.clock += 1
            req_ts = self.clock
            print(f"[{self.process_id} | Clock: {req_ts}] Sending RequestAccess...")

            # Synchronous RPC call: blocks until the server grants access
            response = self.stub.RequestAccess(
                lamport_mutex_pb2.AccessRequest(
                    process_id=self.process_id,
                    timestamp=req_ts
                )
            )

            # --- STEP 2: RECEIVE GRANT & ENTER CRITICAL SECTION ---
            # Merge server's timestamp into local clock (Lamport Receive Rule)
            self.clock = max(self.clock, response.server_timestamp) + 1
            print(f"[{self.process_id} | Clock: {self.clock}] ENTERED Critical Section!")

            # Simulate exclusive work inside the critical section
            time.sleep(random.uniform(0.5, 1.5))

            # --- STEP 3: RELEASE CRITICAL SECTION ---
            # Increment local clock BEFORE sending release notification
            self.clock += 1
            print(f"[{self.process_id} | Clock: {self.clock}] Releasing resource...")
            rel_response = self.stub.ReleaseAccess(
                lamport_mutex_pb2.ReleaseRequest(
                    process_id=self.process_id,
                    timestamp=self.clock
                )
            )

            # Update local clock upon receiving release acknowledgment
            self.clock = max(self.clock, rel_response.server_timestamp) + 1


def main():
    # Open a shared gRPC channel to the local coordinator server
    channel = grpc.insecure_channel('localhost:50051')
    process_names = ["Process-A", "Process-B", "Process-C", "Process-D"]
    threads = []

    # Spawn each process on its own thread to simulate concurrent distributed nodes
    for name in process_names:
        node = ProcessNode(name, channel)
        t = threading.Thread(target=node.run_lifecycle, args=(2,))
        threads.append(t)
        t.start()

    # Wait for all process threads to complete their critical section iterations
    for t in threads:
        t.join()

    print("All processes finished execution.")


if __name__ == '__main__':
    main()
