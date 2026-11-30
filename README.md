# Logical clocks - Lamport & vector clocks

## Overview
In distributed systems, physical clocks on different machines can drift, making it unreliable to determine the exact order of events using wall-clock time. **Logical clocks** solve this problem by capturing causal and chronological relationships between events using monotonic counters.

This lab is divided into two main parts:
1. **Part 1: Visualizing Logical Clocks with Tkinter** — Interactive GUI simulations of Vector Clocks and Lamport Clocks.
2. **Part 2: Distributed Mutual Exclusion with gRPC** — A multi-threaded client-server application using Lamport timestamps and a priority queue to coordinate exclusive access to a shared resource across competing processes.

---

## Main Concepts

### 1. The Happened-Before Relationship ($a \rightarrow b$)
Event $a$ happens before event $b$ ($a \rightarrow b$) if:
* $a$ and $b$ occur within the same process, and $a$ occurs before $b$.
* $a$ is the sending of a message by one process, and $b$ is the receipt of that same message by another process.
* **Transitivity:** If $a \rightarrow b$ and $b \rightarrow c$, then $a \rightarrow c$.

### 2. Lamport Logical Clocks
Each process $P_i$ maintains a single integer counter $C_i$ (initialized to `0`):
* **Local / Send Event:** Before executing an event or sending a message, $P_i$ increments its clock: $C_i = C_i + 1$. When sending message $m$, it attaches timestamp $ts(m) = C_i$.
* **Receive Event:** Upon receiving message $m$, $P_j$ updates its clock: $C_j = \max(C_j, ts(m)) + 1$.
* *Limitation:* While $a \rightarrow b \implies C(a) < C(b)$, the reverse is not necessarily true. Lamport clocks alone cannot detect concurrent events.

### 3. Vector Clocks
To capture true causality and detect concurrent events, each process $P_i$ maintains an array (vector) $VC_i$ of size $N$ (where $N$ is the number of processes), initialized to zeros:
* **Local / Send Event:** $P_i$ increments its own index: $VC_i[i] = VC_i[i] + 1$. When sending $m$, it attaches $ts(m) = VC_i$.
* **Receive Event:** Upon receiving $m$, $P_j$ updates every element $k$: $VC_j[k] = \max(VC_j[k], ts(m)[k])$, and then increments its own index: $VC_j[j] = VC_j[j] + 1$.

---

## Project Structure & Setup

### Files Included
* **Part 1 (GUI Simulation):**
  * `vector_clock.py` — Tkinter application simulating Vector Clocks across 2 to 10 processes.
  * `lamport_clock.py` — Modified Tkinter application simulating scalar Lamport Clocks.
* **Part 2 (gRPC Distributed Mutual Exclusion):**
  * `lamport_mutex.proto` — Protocol Buffers definition for `RequestAccess` and `ReleaseAccess` RPCs.
  * `mutex_server.py` — Multi-threaded gRPC coordinator managing a Lamport-ordered priority queue (`heapq`) and thread condition locks.
  * `mutex_client.py` — Multi-threaded client spawning 4 processes (`Process-A`, `Process-B`, `Process-C`, `Process-D`) that compete for a critical section.

---

## Running the Code

### Part 1: GUI Applications
Run either visualization directly:
```bash
python vector_clock.py
# OR
python lamport_clock.py
```
1. Select the **Number of Processes** and click **Draw**.
2. Choose **Local event** (click on a process timeline to add a rhombus) or **Message** (click and drag from sender timeline to receiver timeline).
3. Click **Calculate Timestamps** to display the logical clocks above each event.

### Part 2: gRPC Mutual Exclusion
1. **Compile the `.proto` file** (generates `lamport_mutex_pb2.py` and `lamport_mutex_pb2_grpc.py`):
   ```bash
   python -m grpc_tools.protoc -I . --python_out=. --grpc_python_out=. lamport_mutex.proto
   ```
2. **Start the Coordinator Server** in Terminal 1:
   ```bash
   python mutex_server.py
   ```
3. **Start the Process Clients** in Terminal 2:
   ```bash
   python mutex_client.py
   ```

---

## Part 1: Annotated Code Walkthrough (`vector_clock.py`)

Below is the complete, commented implementation of the Tkinter Vector Clock visualizer.

```python
import numpy as np
from tkinter import *
from tkinter import ttk

# Fixed window dimensions for the GUI canvas
WINDOW_SIZE = "1600x900"


class Spinbox(ttk.Entry):
    """Custom ttk Spinbox wrapper allowing programmatic value setting."""
    def __init__(self, master=None, **kw):
        ttk.Entry.__init__(self, master, "ttk::spinbox", **kw)

    def set(self, value):
        self.tk.call(self._w, "set", value)


class Application(Frame):
    """Main Tkinter GUI application for drawing process timelines and computing logical clocks."""
    def __init__(self, master=None):
        super().__init__(master)
        self.master = master
        self.pack()

        # Configure a 10x6 responsive grid layout
        self.grid(row=0, column=0, sticky=N + S + E + W)
        self.rows = 10
        self.columns = 6
        for i in range(self.rows):
            self.rowconfigure(i, weight=1)
        for i in range(self.columns):
            self.columnconfigure(i, weight=1)

        # Initialize UI controls and internal tracking state
        self.create_widgets()
        self.lines_drawn = False          # Tracks whether process timelines exist on canvas
        self.events = []                  # Stores tuples representing user-drawn events
        self.previous_process = -1        # Stores source process index while dragging a message
        self.current_circle = -1          # Canvas ID of the temporary circle drawn on mouse press
        self.currently_drawn_vectors = [] # Canvas IDs of rendered timestamp labels

    def create_widgets(self):
        """Creates all buttons, radio selectors, spinboxes, and the drawing canvas."""
        # Process count selector (2 to 10 processes)
        self.n_processes_label = Label(self, text="Number of Processes")
        self.n_processes_label.grid(row=0, column=0, sticky=N + S + E + W)

        self.N_PROCESSES_var = StringVar()
        self.N_PROCESSES_var.set(3)  # Default to 3 processes (p0, p1, p2)

        self.n_processes_spinbox = Spinbox(
            self,
            values=list(range(2, 11)),
            state="readonly",
            textvariable=self.N_PROCESSES_var,
            command=self.stop_highlight
        )
        self.n_processes_spinbox.grid(row=1, column=0, sticky=N)

        # Button to initialize/reset process timelines
        self.draw_button = Button(self, text="Draw", command=self.initialize_canvas)
        self.draw_button.grid(row=0, column=1, rowspan=2)

        # Mode selector: Local event ("L") vs. Inter-process Message ("M")
        self.currently_adding = Label(self, text="Currently adding:")
        self.currently_adding.grid(row=0, column=2, rowspan=2, sticky=E)

        self.adding_mode = StringVar()
        self.adding_mode.set("L")

        self.local_event_radiobutton = Radiobutton(
            self, text="Local event", variable=self.adding_mode, value="L"
        )
        self.local_event_radiobutton.grid(row=0, column=3, sticky=S + W)

        self.message_event_radiobutton = Radiobutton(
            self, text="Message", variable=self.adding_mode, value="M"
        )
        self.message_event_radiobutton.grid(row=1, column=3, sticky=N + W)

        # Button to run the logical clock algorithm and display timestamps
        self.calculate_button = Button(
            self, text="Calculate\nTimestamps", command=self.draw_timestamps
        )
        self.calculate_button.grid(row=0, column=4, rowspan=2)

        # Button to wipe the canvas clean
        self.clear_button = Button(
            self, text="CLEAR", fg="red", command=self.clear_canvas
        )
        self.clear_button.grid(row=0, column=5, rowspan=2)

        # Main interactive drawing canvas
        self.canvas = Canvas(self, bg="white")
        self.canvas.grid(
            row=2, column=0, rowspan=self.rows - 2,
            columnspan=self.columns, sticky=N + S + E + W
        )

        # Bind mouse press and release events for placing events and dragging arrows
        self.canvas.bind("<ButtonPress>", self.on_click)
        self.canvas.bind("<ButtonRelease>", self.on_release)

    def on_click(self, event):
        """Handles mouse clicks on the canvas to place a local event or start a message arrow."""
        x, y = event.x, event.y

        # Ignore clicks if timelines haven't been drawn or click is outside horizontal bounds
        if not self.lines_drawn:
            return
        if x < 40 or x > self.canvas.winfo_width() - 50:
            return

        # Case 1: Local Event -> Draw a black rhombus and record ("L", x_coord, process_idx)
        if self.adding_mode.get() == "L":
            process_number = self.find_closest(y)
            self.create_rhombus(x, self.heights[process_number])
            self.events.append(("L", x, process_number))

        # Case 2: Message Event -> Draw the sender's gray circle and store starting coordinates
        if self.adding_mode.get() == "M":
            process_number = self.find_closest(y)
            self.current_circle = self.create_circle(x, self.heights[process_number])
            self.previous_process = process_number
            self.previous_x = x

    def on_release(self, event):
        """Completes a message arrow when the mouse button is released on a target process."""
        x, y = event.x, event.y
        if x < 40 or x > self.canvas.winfo_width() - 50:
            return

        if self.adding_mode.get() == "M":
            process_number = self.find_closest(y)

            # Enforce causality constraints:
            # 1. Cannot send a message to the exact same process
            # 2. Message cannot travel backward in time (x < self.previous_x)
            if process_number == self.previous_process or x < self.previous_x:
                self.canvas.delete(self.current_circle)
                return

            # Draw destination circle and directed arrow connecting sender to receiver
            self.create_circle(x, self.heights[process_number])
            self.canvas.create_line(
                self.previous_x, self.heights[self.previous_process],
                x, self.heights[process_number], arrow=LAST, width=2
            )

            # Record message tuple: ("M", send_x, recv_x, sender_idx, receiver_idx)
            self.events.append(("M", self.previous_x, x, self.previous_process, process_number))

            # Reset temporary drag state
            self.previous_x = 0
            self.previous_process = -1
            self.current_circle = -1

    def create_rhombus(self, x, y):
        """Draws a black diamond shape representing a local event at (x, y)."""
        size = 20
        self.canvas.create_polygon(
            x, y - size / 2,
            x + size / 2, y,
            x, y + size / 2,
            x - size / 2, y,
            fill="black"
        )

    def create_circle(self, x, y):
        """Draws a gray circle representing a message send or receive endpoint."""
        radius = 10
        return self.canvas.create_oval(
            x - radius, y - radius, x + radius, y + radius, fill="gray"
        )

    def find_closest(self, y):
        """Snaps a vertical mouse coordinate y to the nearest process timeline index."""
        best_index = -1
        best_distance = 10000
        for i, h in enumerate(self.heights):
            distance = abs(h - y)
            if distance < best_distance:
                best_index = i
                best_distance = distance
        return best_index

    def stop_highlight(self):
        """Clears text selection highlight on the spinbox after changing process count."""
        self.n_processes_spinbox.selection_clear()

    def clear_canvas(self):
        """Resets the canvas and clears all stored events and drawn vectors."""
        self.canvas.delete("all")
        self.events = []
        self.lines_drawn = False
        self.currently_drawn_vectors = []

    def initialize_canvas(self):
        """Draws horizontal timeline arrows labeled p0, p1, ..., pN-1."""
        self.clear_canvas()
        height = self.canvas.winfo_height()
        width = self.canvas.winfo_width()

        self.N_PROCESSES = int(self.N_PROCESSES_var.get())
        gap_size = height / (self.N_PROCESSES + 1)

        # Evenly space process timelines vertically
        self.heights = [gap_size * (1 + i) for i in range(self.N_PROCESSES)]

        for i, h in enumerate(self.heights):
            self.canvas.create_line(40, h, width - 40, h, arrow=LAST, width=3)
            self.canvas.create_text(20, gap_size * (1 + i), text="p" + str(i))
        self.lines_drawn = True

    def calculate_timestamps(self):
        """
        Core Vector Clock Algorithm:
        1. Splits each Message ("M") into separate Send ("S") and Receive ("R") events.
        2. Sorts all events globally from left to right by their x-coordinate.
        3. Iterates through events in chronological screen order, updating vector clocks.
        """
        counter = 0
        split_events = []

        # Step 1: Decompose messages into paired Send and Receive events linked by msg_num
        for event in self.events:
            if event[0] == "M":
                split_events.append(("S", event[1], event[3], counter))  # Send event
                split_events.append(("R", event[2], event[4], counter))  # Receive event
                counter += 1
            else:
                split_events.append(event)  # Local event ("L", x, process_number)

        # Step 2: Sort all events by horizontal position (x-coordinate = causal timeline order)
        sorted_events = sorted(split_events, key=lambda x: x[1])

        messages = {}  # Maps msg_num -> sender's vector timestamp at send time
        # Initialize an NxN matrix of zeros (row i = vector clock of process i)
        current_vectors = np.zeros((self.N_PROCESSES, self.N_PROCESSES), dtype=np.uint8)
        timestamps = []

        # Step 3: Apply Vector Clock rules to each event
        for event in sorted_events:
            event_type, x, process_number = event[0], event[1], event[2]

            if event_type == "L":
                # Rule 1 (Local Event): Increment own process entry
                current_vectors[process_number, process_number] += 1

            elif event_type == "S":
                # Rule 2 (Send Event): Increment own entry, then attach vector copy to message
                current_vectors[process_number, process_number] += 1
                messages[event[3]] = np.array(current_vectors[process_number])

            else:
                # Rule 3 (Receive Event): Increment own entry, then take element-wise max
                # between local vector and incoming message vector
                current_vectors[process_number, process_number] += 1
                received_message = messages[event[3]]
                current_vectors[process_number] = np.maximum(
                    current_vectors[process_number], received_message
                )

            # Store computed vector for rendering on the canvas
            timestamps.append((x, process_number, list(current_vectors[process_number])))

        return timestamps

    def draw_timestamps(self):
        """Renders the calculated vector timestamps in red above each event marker."""
        self.clear_timestamps()
        timestamps = self.calculate_timestamps()
        self.currently_drawn_vectors = []

        for timestamp in timestamps:
            x, process_number, vector = timestamp
            self.currently_drawn_vectors.append(
                self.canvas.create_text(
                    x, self.heights[process_number] - 20,
                    text=repr(vector), font=("Purisa", 15), fill="red"
                )
            )

    def clear_timestamps(self):
        """Removes previously drawn timestamp labels before recalculating."""
        for item in self.currently_drawn_vectors:
            self.canvas.delete(item)
        self.currently_drawn_vectors = []


if __name__ == "__main__":
    root = Tk()
    root.title('Vector Clock')
    root.geometry(WINDOW_SIZE)
    root.resizable(0, 0)
    root.rowconfigure(0, weight=1)
    root.columnconfigure(0, weight=1)

    app = Application(master=root)
    app.mainloop()
```

---

## Part 2: Architecture, Purpose & Code

**Part 2 implements Distributed Mutual Exclusion using Lamport Logical Clocks and gRPC.** Its main purpose is to demonstrate how multiple independent processes can share a single resource (a **Critical Section**) without race conditions, ensuring access is granted strictly in the causal order requests were made.

In a distributed system, multiple nodes (`Process-A`, `Process-B`, `Process-C`, `Process-D`) often need exclusive access to a shared resource—such as writing to a database, modifying a shared file, or updating a bank ledger. If two processes enter this **Critical Section** simultaneously, data corruption occurs. Because network delays vary, a request sent *earlier* might arrive at the server *later*. Part 2 solves this through three coordinated components:

1. **`lamport_mutex.proto` (The Network Contract):** Defines the `ResourceCoordinator` service with `RequestAccess` and `ReleaseAccess` RPCs. Every request and response carries a `timestamp` (or `server_timestamp`) field so logical time travels across the network alongside the process ID.
2. **`mutex_server.py` (The Central Coordinator):** Acts as a thread-safe traffic controller:
   * **Lamport Clock Synchronization:** Updates its clock on every RPC via `clock = max(local_clock, received_timestamp) + 1`.
   * **Min-Heap Priority Queue (`heapq`):** Stores pending requests as tuples `(request.timestamp, request.process_id)`. Because Python compares tuples element-by-element, `heapq` automatically keeps the request with the **lowest Lamport timestamp** at index `0`, breaking ties alphabetically by `process_id`.
   * **Condition Variable Blocking (`threading.Condition`):** Pauses incoming client threads without CPU-wasting busy loops until `self.current_holder is None` **and** that client's request is at the top of the queue.
3. **`mutex_client.py` (The Competing Distributed Nodes):** Spawns 4 concurrent worker threads, each maintaining its own private Lamport clock (`self.clock`), simulating local work, requesting the lock, entering the critical section, and releasing the lock.

---

### How a Thread's Local Clock Evolves During Server Communication

**Each client thread maintains its own private `self.clock` variable**, which evolves continuously throughout its communication with the server. Because every thread instantiates its own `ProcessNode` object, `self.clock` is **not** shared between threads—each thread tracks its own causal history independently and synchronizes through the timestamps passed in the gRPC messages.

Here is the exact lifecycle of `self.clock` for a single thread (for example, `Process-A`) during one full request-and-release cycle:

1. **Before Communicating (`local_event`):** The thread does internal work and increments its clock (`0 -> 1`).
2. **Sending `RequestAccess` (Send Event):** Before sending the RPC to the server, the thread increments its local clock (`1 -> 2`) and attaches `timestamp = 2` to the request.
3. **Waiting on the Server (Blocked):** While the server holds the thread inside `self.condition.wait()`, `Process-A`'s `self.clock` stays frozen at `2` because `Process-A` is paused. Meanwhile, the server's clock and other threads' clocks continue advancing.
4. **Receiving `AccessResponse` (Receive Event):** Once granted access, the server returns its updated `server_timestamp` (for example, `9`). `Process-A` applies the Lamport receive rule: `max(2, 9) + 1 = 10`. Notice how `Process-A`'s clock jumps forward from `2` to `10` so that everything it does inside the Critical Section has a higher timestamp than all events that happened before it received the lock.
5. **Sending `ReleaseAccess` (Send Event):** After finishing its critical work, `Process-A` increments its clock (`10 -> 11`) before notifying the server.
6. **Receiving `ReleaseResponse` (Receive Event):** When the server confirms the release (e.g., returning `server_timestamp = 12`), `Process-A` merges the timestamp again (`max(11, 12) + 1 = 13`).

| Step in `mutex_client.py` | Event Type | Formula Applied | Example (`Process-A`) |
| :--- | :--- | :--- | :--- |
| `local_event()` | Internal | `clock = clock + 1` | `0 -> 1` |
| Before `stub.RequestAccess()` | Send | `clock = clock + 1` | `1 -> 2` (sent to server) |
| After `stub.RequestAccess()` | Receive | `clock = max(clock, server_ts) + 1` | `max(2, 9) + 1 -> 10` |
| Before `stub.ReleaseAccess()` | Send | `clock = clock + 1` | `10 -> 11` (sent to server) |
| After `stub.ReleaseAccess()` | Receive | `clock = max(clock, server_ts) + 1` | `max(11, 12) + 1 -> 13` |

---

### 1. `lamport_mutex.proto`
```protobuf
syntax = "proto3";

package lamportmutex;

// Service defining mutual exclusion operations coordinated via Lamport clocks
service ResourceCoordinator {
  // Called by a process to request entry into the critical section
  rpc RequestAccess(AccessRequest) returns (AccessResponse) {}
  // Called by the active holder to release the critical section for the next process
  rpc ReleaseAccess(ReleaseRequest) returns (ReleaseResponse) {}
}

// Sent by a client when requesting the shared resource
message AccessRequest {
  string process_id = 1;  // Unique identifier (e.g., "Process-A")
  int64 timestamp = 2;    // Sender's Lamport clock at the moment of request
}

// Returned by the server once the client reaches the front of the Lamport queue
message AccessResponse {
  bool granted = 1;            // True once exclusive access is awarded
  int64 server_timestamp = 2;  // Server's Lamport clock when granting access
  string message = 3;          // Human-readable confirmation status
}

// Sent by a client when exiting the critical section
message ReleaseRequest {
  string process_id = 1;  // Identifier of the process releasing the lock
  int64 timestamp = 2;    // Sender's Lamport clock at release time
}

// Returned by the server acknowledging the resource release
message ReleaseResponse {
  int64 server_timestamp = 1;  // Server's updated Lamport clock
}
```

### 2. `mutex_server.py`
```python
import grpc
from concurrent import futures
import threading
import heapq
import lamport_mutex_pb2
import lamport_mutex_pb2_grpc


class ResourceCoordinatorServicer(lamport_mutex_pb2_grpc.ResourceCoordinatorServicer):
    """
    Central coordinator implementing Lamport-ordered distributed mutual exclusion.
    Uses a min-heap priority queue ordered by (lamport_timestamp, process_id) so that
    requests are always served in strict causal/logical order.
    """
    def __init__(self):
        self.clock = 0                                   # Server's local Lamport clock
        self.lock = threading.Lock()                     # Mutex protecting shared server state
        self.condition = threading.Condition(self.lock)  # Condition variable for blocking threads
        self.waiting_queue = []                          # Min-heap of (timestamp, process_id) tuples
        self.current_holder = None                       # Tracks which process currently holds the lock

    def _update_clock(self, received_ts):
        """Applies the Lamport Receive Rule: C_server = max(C_server, ts_msg) + 1."""
        self.clock = max(self.clock, received_ts) + 1
        return self.clock

    def RequestAccess(self, request, context):
        """
        Handles an incoming lock request:
        1. Updates server Lamport clock and pushes (req_ts, process_id) onto the min-heap.
        2. Blocks the RPC thread until the resource is free AND this request is at the heap root.
        3. Pops the request, marks the caller as current_holder, and replies with server timestamp.
        """
        with self.condition:
            # Step 1: Receive event -> update server logical clock
            ts = self._update_clock(request.timestamp)

            # Tuple ordering ensures lowest timestamp goes first; ties broken by process_id string
            entry = (request.timestamp, request.process_id)
            heapq.heappush(self.waiting_queue, entry)

            print(f"[Server Clock: {ts}] {request.process_id} requested resource "
                  f"(req_ts={request.timestamp}). Queue: {self.waiting_queue}")

            # Step 2: Block until resource is unlocked AND this process has highest priority (index 0)
            while self.current_holder is not None or self.waiting_queue[0] != entry:
                self.condition.wait()

            # Step 3: Remove from waiting queue and assign lock to this process
            heapq.heappop(self.waiting_queue)
            self.current_holder = request.process_id

            # Increment server clock for the Send (reply) event
            ts = self._update_clock(self.clock)

            print(f"[Server Clock: {ts}] GRANTED resource to {request.process_id}")
            return lamport_mutex_pb2.AccessResponse(
                granted=True,
                server_timestamp=ts,
                message=f"Access granted to {request.process_id}"
            )

    def ReleaseAccess(self, request, context):
        """
        Handles lock release from the current holder and wakes up all waiting threads
        so the next process in the Lamport priority queue can proceed.
        """
        with self.condition:
            # Update server clock upon receiving release message
            ts = self._update_clock(request.timestamp)

            if self.current_holder == request.process_id:
                print(f"[Server Clock: {ts}] {request.process_id} RELEASED resource.")
                self.current_holder = None
                # Notify all blocked RequestAccess threads to re-check the queue head
                self.condition.notify_all()

            return lamport_mutex_pb2.ReleaseResponse(server_timestamp=ts)


def serve():
    """Starts the multi-threaded gRPC server listening on port 50051."""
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
```

### 3. `mutex_client.py`
```python
import grpc
import threading
import time
import random
import lamport_mutex_pb2
import lamport_mutex_pb2_grpc


class ProcessNode:
    """
    Represents an independent distributed process running in its own thread.
    Maintains a private Lamport clock and communicates with the coordinator via gRPC.
    """
    def __init__(self, process_id, channel):
        self.process_id = process_id
        self.stub = lamport_mutex_pb2_grpc.ResourceCoordinatorStub(channel)
        self.clock = 0  # Process-local Lamport logical clock

    def local_event(self, description):
        """Simulates an internal computation step (increments local Lamport clock by 1)."""
        self.clock += 1
        print(f"[{self.process_id} | Clock: {self.clock}] Local event: {description}")

    def run_lifecycle(self, iterations=2):
        """Executes multiple cycles of: Local Work -> Request Lock -> Critical Section -> Release."""
        for i in range(iterations):
            # Simulate random processing delay before needing the shared resource
            time.sleep(random.uniform(0.5, 2.0))
            self.local_event(f"Preparing task {i + 1}")

            # 1. SEND EVENT: Increment clock before sending RequestAccess RPC
            self.clock += 1
            req_ts = self.clock
            print(f"[{self.process_id} | Clock: {req_ts}] Sending RequestAccess...")

            # Synchronous RPC call: blocks here until server grants access
            response = self.stub.RequestAccess(
                lamport_mutex_pb2.AccessRequest(
                    process_id=self.process_id,
                    timestamp=req_ts
                )
            )

            # 2. RECEIVE EVENT: Merge server's timestamp into local Lamport clock
            self.clock = max(self.clock, response.server_timestamp) + 1
            print(f"[{self.process_id} | Clock: {self.clock}] ENTERED Critical Section!")

            # Simulate exclusive operations on the shared resource
            time.sleep(random.uniform(0.5, 1.5))

            # 3. SEND EVENT: Increment clock before sending ReleaseAccess RPC
            self.clock += 1
            print(f"[{self.process_id} | Clock: {self.clock}] Releasing resource...")
            rel_response = self.stub.ReleaseAccess(
                lamport_mutex_pb2.ReleaseRequest(
                    process_id=self.process_id,
                    timestamp=self.clock
                )
            )

            # 4. RECEIVE EVENT: Update clock with server's release acknowledgment timestamp
            self.clock = max(self.clock, rel_response.server_timestamp) + 1


def main():
    """Spawns 4 concurrent process threads sharing a single gRPC channel to the coordinator."""
    channel = grpc.insecure_channel('localhost:50051')
    process_names = ["Process-A", "Process-B", "Process-C", "Process-D"]
    threads = []

    for name in process_names:
        node = ProcessNode(name, channel)
        t = threading.Thread(target=node.run_lifecycle, args=(2,))
        threads.append(t)
        t.start()

    # Wait for all 4 distributed processes to finish their iterations
    for t in threads:
        t.join()

    print("All processes finished execution.")


if __name__ == '__main__':
    main()
```

---

## Student Exercises

Complete the following 4 exercises to demonstrate your understanding of logical clocks and distributed coordination.

### Exercise 1: Convert Vector Clocks to Lamport Clocks (Part 1)
Inspect `vector_clock.py` and locate the `calculate_timestamps()` method.
* **Task:** Modify the timestamp calculation logic so that each process tracks a single scalar integer instead of an $N$-element vector.
* **Expected Outcome:** Clicking **Calculate Timestamps** should display single integer Lamport timestamps (e.g., `1`, `2`, `3`) above each event instead of arrays (e.g., `[1, 0, 0]`). Update the window title to `'Lamport Clock'`.

### Exercise 2: Detect Concurrent Events in the GUI (Part 1)
Using `vector_clock.py`, create a timeline with 3 processes ($p_0, p_1, p_2$) containing at least 2 local events and 2 message exchanges.
* **Task:** Extend the `Application` class so that clicking **Calculate Timestamps** also compares all pairs of calculated vector timestamps and prints out which pairs of events are **concurrent** ($VC(a) \parallel VC(b)$, meaning neither $VC(a) < VC(b)$ nor $VC(b) < VC(a)$).
* **Expected Outcome:** A clear summary printed in the terminal identifying all concurrent event pairs in your drawn diagram.

### Exercise 3: Add a Shared Resource State & Audit Log (Part 2)
Currently, processes simulate using the resource with `time.sleep()`.
* **Task:** Add a shared file (e.g., `shared_ledger.txt`) or an in-memory counter on the server that processes modify while inside the critical section. Add a new RPC `WriteData(DataRequest) returns (DataResponse)` to `lamport_mutex.proto` and recompile.
* **Requirements:**
  * Only allow `WriteData` to succeed if `request.process_id == self.current_holder` (reject unauthorized writes if a process does not hold the lock).
  * Each write should append `[Process-ID | Lamport-Clock] updated value` to the log, proving that no race conditions or out-of-order writes occur.

### Exercise 4: Implement Lease Timeouts / Deadlock Prevention (Part 2)
In real distributed systems, a client might crash while holding a lock, freezing all other processes in `self.condition.wait()`.
* **Task:** Modify `mutex_server.py` so that a lock is automatically revoked if a process holds it for more than **3 seconds** without calling `ReleaseAccess`.
* **Requirements:**
  * Start a `threading.Timer` (or background watchdog thread) when granting the resource that releases `self.current_holder` and calls `self.condition.notify_all()` if the lease expires (make sure to cancel the timer if `ReleaseAccess` arrives in time).
  * Simulate a crashed client in `mutex_client.py` (e.g., `Process-B` skips `ReleaseAccess` on its first iteration) and verify that the remaining processes still complete their work without deadlocking.
