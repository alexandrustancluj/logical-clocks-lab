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
