# Import improved network manager
from improved_network_manager import NetworkManager

import os
import shutil
import psutil
import subprocess
import threading
import tkinter as tk
from tkinter import scrolledtext, ttk, filedialog, messagebox
import json
import socket
import time
import uuid
import sys
import signal

LOG_DEBUG = 0  # Very detailed information, only used for troubleshooting
LOG_INFO = 1  # General information about normal operation
LOG_WARNING = 2  # Warning messages that might indicate problems
LOG_ERROR = 3  # Error messages that require attention

# Main UI colors
COLORS = {
    "bg_main": "#f0f0f0",  # Main application background
    "bg_frame": "#4D4D4D",  # Frame backgrounds
    "bg_entry": "#808080",  # Input fields background
    "bg_label": "#f0f0f0",  # Label backgrounds
    "bg_console": "black",  # Console/log area background

    # Foreground (text) colors
    "fg_normal": "black",  # Normal text color
    "fg_light": "black",  # Light text color (on dark backgrounds)
    "fg_console": "white",  # Console/log text color
    "fg_header": "black",  # Header text color

    # Status colors
    "status_ready": "green",  # Ready status
    "status_processing": "orange",  # Processing status
    "status_error": "red",  # Error status
    "status_completed": "green",  # Completed status
    "status_pending": "black",  # Pending status
    "status_skipped": "gray",  # Skipped status
    "status_no_normal": "purple",  # No normal map status

    # Button colors
    "btn_normal": "#4D4D4D",  # Normal button color
    "btn_warning": "darkred",  # Warning button color
    "btn_warning_fg": "black",  # Warning button text color

    # Special elements
    "warning_text": "orange",  # Warning message text color
    "treeview_selected": "#666666",  # Selected item in treeview
}


class SubJob:
    """Class to represent a sub-job in the processing queue"""

    def __init__(self, task, folder, pass_type, job_id):
        self.task = task
        self.folder = folder
        self.pass_type = pass_type  # "normal" or "depth_<quality>"
        self.job_id = job_id
        self.status = "Pending"
        self.counter = 0  # Will be set when added to queue

    def get_display_info(self):
        """Get display information for the listbox"""
        folder_name = os.path.basename(self.folder) if self.folder else "N/A"
        pass_display = "Normal Map" if self.pass_type == "normal" else f"Depth Map ({self.pass_type.replace('depth_', '')})"
        return {
            "counter": self.counter,
            "job_id": self.job_id,
            "folder": folder_name,
            "pass_type": pass_display,
            "status": self.status
        }


class ProcessingTask:
    """Class to store information about a processing task"""

    def __init__(self, job_id, settings):
        self.job_id = job_id
        self.settings = settings
        self.description = ""  # Description field for job identification
        self.start_time = None
        self.end_time = None
        self.status = "Pending"
        self.message = ""
        self.folder_queue = []
        self.current_folder = None
        self.depth_quality_values = []
        self.dabarti_run_count = 0
        self.process = None

        # Initialize pass information
        self.passes = settings.get("passes", [])
        self.current_pass_index = 0
        self.completed_passes = []

        # If no explicit passes, create default pass
        if not self.passes:
            self.passes = [("Standard", "Standard Processing")]

    def update_status(self, status, message=""):
        self.status = status
        self.message = message

    def get_elapsed_time(self):
        if not self.start_time:
            return "Not started"
        if not self.end_time:
            return time.time() - self.start_time
        return self.end_time - self.start_time

    def get_current_pass(self):
        """Get the current pass to be processed"""
        if self.current_pass_index < len(self.passes):
            return self.passes[self.current_pass_index]
        return None

    def move_to_next_pass(self):
        """Move to the next pass and return True if there are more passes"""
        self.current_pass_index += 1
        return self.current_pass_index < len(self.passes)


class DabartiSlaveApp:
    def __init__(self):
        # Initialize the main window
        self.root = tk.Tk()
        self.root.title("Dabarti Slave")
        self.root.geometry("1300x1400")
        self.root.configure(bg='#f0f0f0')

        # Define all status constants at the top of initialization
        self.STATUS_PAUSED = "Paused"
        self.STATUS_SKIPPED = "Skipped"
        self.STATUS_READY = "Ready"
        self.STATUS_BUSY_READY = "Busy, Ready"
        self.STATUS_FULL = "Full"
        self.STATUS_BUSY_FULL = "Busy, Full"
        self.STATUS_ERROR = "Error"
        self.STATUS_STOPPED = "Stopped"
        self.STATUS_PROCESSING = "Busy, Ready"
        self.STATUS_PROCESSING_FULL = "Busy, Full"

        # Colors
        self.button_color = "#4D4D4D"
        self.entry_color = "#808080"
        self.label_color = "#333333"

        # Set up basic logging immediately
        self.current_log_level = LOG_INFO
        self.last_log_message = None
        self.repeat_count = 0
        self.pending_logs = []

        # Network settings
        self.slave_name = self.get_computer_name()
        self.broadcast_port = 5000
        self.comm_port = 5001
        self.status = self.STATUS_READY
        self.connected_master = None
        self.socket = None
        self.client_socket = None
        self.running = True

        # Dabarti process
        self.process = None
        self.processes = {}
        self.process_info = {}

        # Settings with default values
        self.settings = {
            "exe_path": "C:/Dabarti_Capture/capture.exe",
            "albedo_exe_path": "",  # Local albedo exe path
            "folder_path": "",
            "selected_folders": [],
            "depth_from_normal": "",
            "command_settings": {},
            "command_values": {},
            "depth_map_qualities": [],
            "search_text": ""
        }

        # Processing queue
        self.task_queue = []
        self.current_task = None
        self.processing_active = False

        # Sub-job queue for new processing logic
        self.sub_job_queue = []
        self.sub_job_counter = 0

        # Flag for pausing sub-job processing
        self.subjob_processing_paused = False

        # References for pause/start buttons
        self.pause_subjob_button = None
        self.start_subjob_button = None

        # Set up the GUI
        self.setup_ui()

        # Start network threads
        self.start_network_threads()

        # Start processing thread
        self.start_processing_thread()

        # Print startup message
        self.log("Dabarti Slave started")
        self.log(f"Computer name: {self.slave_name}")

    def get_computer_name(self):
        """Get the computer name"""
        try:
            return socket.gethostname()
        except:
            return "Unknown"

    def setup_ui(self):
        """Set up the user interface"""
        # Create main frame with notebook for tabs
        main_frame = ttk.Frame(self.root, padding="10")
        main_frame.grid(row=0, column=0, sticky=(tk.W, tk.E, tk.N, tk.S))

        # Configure grid weights
        self.root.columnconfigure(0, weight=1)
        self.root.rowconfigure(0, weight=1)
        main_frame.columnconfigure(0, weight=1)
        main_frame.rowconfigure(1, weight=1)

        # Network status at the top
        status_frame = ttk.LabelFrame(main_frame, text="Network Status", padding="10")
        status_frame.grid(row=0, column=0, sticky=(tk.W, tk.E), pady=(0, 10))

        self.status_label = ttk.Label(status_frame, text=f"Slave: {self.slave_name}")
        self.status_label.grid(row=0, column=0, sticky=tk.W)

        self.connection_label = ttk.Label(status_frame, text="Status: Waiting for master...")
        self.connection_label.grid(row=1, column=0, sticky=tk.W, pady=(5, 0))

        # Create notebook for tabs
        self.notebook = ttk.Notebook(main_frame)
        self.notebook.grid(row=1, column=0, sticky=(tk.W, tk.E, tk.N, tk.S))

        # Create tabs
        self.create_settings_tab()
        self.create_queue_tab()
        self.create_subjob_tab()
        self.create_console_tab()

    def create_settings_tab(self):
        """Create the settings tab"""
        settings_frame = ttk.Frame(self.notebook)
        self.notebook.add(settings_frame, text="Settings")

        # Path settings
        path_frame = ttk.LabelFrame(settings_frame, text="Path Settings", padding="10")
        path_frame.pack(fill=tk.X, padx=10, pady=10)

        # Dabarti executable path
        ttk.Label(path_frame, text="Dabarti Executable:").grid(row=0, column=0, sticky=tk.W, padx=(0, 5))
        self.dabarti_path_var = tk.StringVar(value=self.settings.get("exe_path", ""))
        dabarti_entry = ttk.Entry(path_frame, textvariable=self.dabarti_path_var, width=50)
        dabarti_entry.grid(row=0, column=1, sticky=(tk.W, tk.E), padx=5)
        ttk.Button(path_frame, text="Browse...",
                   command=self.browse_dabarti_path).grid(row=0, column=2, padx=(5, 0))

        # Albedo processor path
        ttk.Label(path_frame, text="Albedo Processor:").grid(row=1, column=0, sticky=tk.W, padx=(0, 5), pady=(5, 0))
        self.albedo_path_var = tk.StringVar(value=self.settings.get("albedo_exe_path", ""))
        albedo_entry = ttk.Entry(path_frame, textvariable=self.albedo_path_var, width=50)
        albedo_entry.grid(row=1, column=1, sticky=(tk.W, tk.E), padx=5, pady=(5, 0))
        ttk.Button(path_frame, text="Browse...",
                   command=self.browse_albedo_path).grid(row=1, column=2, padx=(5, 0), pady=(5, 0))

        path_frame.columnconfigure(1, weight=1)

        # Processing settings
        proc_frame = ttk.LabelFrame(settings_frame, text="Processing Settings", padding="10")
        proc_frame.pack(fill=tk.X, padx=10, pady=10)

        # Max concurrent processes
        ttk.Label(proc_frame, text="Max Concurrent Processes:").grid(row=0, column=0, sticky=tk.W, padx=(0, 5))
        self.max_processes_var = tk.StringVar(value="2")
        proc_spin = ttk.Spinbox(proc_frame, from_=1, to=8, textvariable=self.max_processes_var, width=10)
        proc_spin.grid(row=0, column=1, sticky=tk.W, padx=5)

        # Queue size limit
        ttk.Label(proc_frame, text="Max Queue Size:").grid(row=1, column=0, sticky=tk.W, padx=(0, 5), pady=(5, 0))
        self.max_queue_var = tk.StringVar(value="10")
        queue_spin = ttk.Spinbox(proc_frame, from_=1, to=50, textvariable=self.max_queue_var, width=10)
        queue_spin.grid(row=1, column=1, sticky=tk.W, padx=5, pady=(5, 0))

    def create_queue_tab(self):
        """Create the main queue tab"""
        queue_frame = ttk.Frame(self.notebook)
        self.notebook.add(queue_frame, text="Task Queue")

        # Control buttons
        control_frame = ttk.Frame(queue_frame)
        control_frame.pack(fill=tk.X, padx=10, pady=10)

        ttk.Button(control_frame, text="Start Processing",
                   command=self.start_processing).pack(side=tk.LEFT, padx=5)
        ttk.Button(control_frame, text="Stop Processing",
                   command=self.stop_processing).pack(side=tk.LEFT, padx=5)
        ttk.Button(control_frame, text="Clear Completed",
                   command=self.clear_completed_tasks).pack(side=tk.LEFT, padx=5)

        # Queue treeview
        tree_frame = ttk.Frame(queue_frame)
        tree_frame.pack(fill=tk.BOTH, expand=True, padx=10, pady=(0, 10))

        columns = ('Job ID', 'Folders', 'Status', 'Elapsed', 'Progress')
        self.queue_tree = ttk.Treeview(tree_frame, columns=columns, show='headings', height=15)

        # Define headings
        for col in columns:
            self.queue_tree.heading(col, text=col)
            if col == 'Job ID':
                self.queue_tree.column(col, width=150)
            elif col == 'Folders':
                self.queue_tree.column(col, width=300)
            elif col == 'Status':
                self.queue_tree.column(col, width=100)
            elif col == 'Elapsed':
                self.queue_tree.column(col, width=80)
            else:
                self.queue_tree.column(col, width=150)

        self.queue_tree.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)

        # Scrollbar
        scrollbar = ttk.Scrollbar(tree_frame, orient=tk.VERTICAL, command=self.queue_tree.yview)
        scrollbar.pack(side=tk.RIGHT, fill=tk.Y)
        self.queue_tree['yscrollcommand'] = scrollbar.set

    def create_subjob_tab(self):
        """Create the sub-job queue tab"""
        subjob_frame = ttk.Frame(self.notebook)
        self.notebook.add(subjob_frame, text="Sub-Job Queue")

        # Control buttons
        control_frame = ttk.Frame(subjob_frame)
        control_frame.pack(fill=tk.X, padx=10, pady=10)

        self.pause_subjob_button = ttk.Button(control_frame, text="Pause Sub-Jobs",
                                              command=self.pause_subjob_processing)
        self.pause_subjob_button.pack(side=tk.LEFT, padx=5)

        self.start_subjob_button = ttk.Button(control_frame, text="Resume Sub-Jobs",
                                              command=self.resume_subjob_processing, state='disabled')
        self.start_subjob_button.pack(side=tk.LEFT, padx=5)

        # Sub-job listbox
        subjob_list_frame = ttk.Frame(subjob_frame)
        subjob_list_frame.pack(fill=tk.BOTH, expand=True, padx=10, pady=(0, 10))

        # Create listbox with scrollbar
        scrollbar = ttk.Scrollbar(subjob_list_frame)
        scrollbar.pack(side=tk.RIGHT, fill=tk.Y)

        self.subjob_listbox = tk.Listbox(subjob_list_frame, yscrollcommand=scrollbar.set, height=20)
        self.subjob_listbox.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)
        scrollbar.config(command=self.subjob_listbox.yview)

    def create_console_tab(self):
        """Create the console output tab"""
        console_frame = ttk.Frame(self.notebook)
        self.notebook.add(console_frame, text="Console")

        # Console text widget
        self.console_text = scrolledtext.ScrolledText(console_frame, height=25, bg="black", fg="white", wrap=tk.WORD)
        self.console_text.pack(fill=tk.BOTH, expand=True, padx=10, pady=10)

        # Console controls
        console_controls = ttk.Frame(console_frame)
        console_controls.pack(fill=tk.X, padx=10, pady=(0, 10))

        ttk.Button(console_controls, text="Clear Console",
                   command=self.clear_console).pack(side=tk.RIGHT, padx=5)

        # Log level selection
        ttk.Label(console_controls, text="Log Level:").pack(side=tk.LEFT, padx=(0, 5))
        self.log_level_var = tk.StringVar(value="INFO")
        log_combo = ttk.Combobox(console_controls, textvariable=self.log_level_var,
                                 values=["DEBUG", "INFO", "WARNING", "ERROR"],
                                 state="readonly", width=10)
        log_combo.pack(side=tk.LEFT)
        log_combo.bind('<<ComboboxSelected>>', self.update_log_level)

    def browse_dabarti_path(self):
        """Browse for the Dabarti executable"""
        filename = filedialog.askopenfilename(
            title="Select Dabarti Executable",
            filetypes=[("Executable files", "*.exe"), ("All files", "*.*")]
        )
        if filename:
            self.dabarti_path_var.set(filename)
            self.settings["exe_path"] = filename
            self.log(f"Set Dabarti path: {filename}")

    def browse_albedo_path(self):
        """Browse for the Albedo processor application"""
        filename = filedialog.askopenfilename(
            title="Select Albedo Processor",
            filetypes=[("Python files", "*.py"), ("Executable files", "*.exe"), ("All files", "*.*")]
        )
        if filename:
            self.albedo_path_var.set(filename)
            self.settings["albedo_exe_path"] = filename
            self.log(f"Set Albedo processor path: {filename}")

    def clear_console(self):
        """Clear the console output"""
        self.console_text.delete(1.0, tk.END)

    def update_log_level(self, event=None):
        """Update the logging level"""
        level_map = {
            "DEBUG": LOG_DEBUG,
            "INFO": LOG_INFO,
            "WARNING": LOG_WARNING,
            "ERROR": LOG_ERROR
        }
        self.current_log_level = level_map.get(self.log_level_var.get(), LOG_INFO)

    def log(self, message, level=LOG_INFO):
        """Log a message to the console"""
        if level < self.current_log_level:
            return

        # Add timestamp
        timestamp = time.strftime('%H:%M:%S')

        # Determine prefix based on level
        if level == LOG_DEBUG:
            prefix = "[DEBUG]"
        elif level == LOG_WARNING:
            prefix = "[WARN]"
        elif level == LOG_ERROR:
            prefix = "[ERROR]"
        else:
            prefix = ""

        # Format message
        formatted = f"{timestamp} {prefix} {message}"

        # Update console
        if hasattr(self, 'console_text'):
            self.console_text.insert(tk.END, formatted + "\n")
            self.console_text.see(tk.END)

    def start_network_threads(self):
        """Start network communication threads"""
        # Start broadcast listener
        broadcast_thread = threading.Thread(target=self.listen_for_broadcast, daemon=True)
        broadcast_thread.start()

        # Start TCP server
        tcp_thread = threading.Thread(target=self.tcp_server, daemon=True)
        tcp_thread.start()

    def listen_for_broadcast(self):
        """Listen for broadcast messages from master"""
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind(('', self.broadcast_port))

            self.log(f"Listening for broadcasts on port {self.broadcast_port}")

            while self.running:
                try:
                    data, addr = sock.recvfrom(1024)
                    message = json.loads(data.decode())

                    if message.get("type") == "discovery":
                        # Send discovery response
                        response = {
                            "type": "discovery_response",
                            "name": self.slave_name,
                            "status": self.status,
                            "comm_port": self.comm_port
                        }
                        sock.sendto(json.dumps(response).encode(), addr)
                        self.log(f"Responded to discovery from {addr[0]}", LOG_DEBUG)

                except socket.timeout:
                    pass
                except Exception as e:
                    self.log(f"Broadcast error: {e}", LOG_ERROR)

        except Exception as e:
            self.log(f"Failed to start broadcast listener: {e}", LOG_ERROR)

    def tcp_server(self):
        """TCP server for receiving commands from master"""
        try:
            self.socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self.socket.bind(('', self.comm_port))
            self.socket.listen(1)
            self.socket.settimeout(1)

            self.log(f"TCP server listening on port {self.comm_port}")

            while self.running:
                try:
                    client, addr = self.socket.accept()
                    self.client_socket = client
                    self.connected_master = addr[0]

                    self.log(f"Master connected from {addr[0]}")
                    self.root.after(0, lambda: self.connection_label.config(
                        text=f"Status: Connected to {addr[0]}"))

                    # Handle communication in a separate thread
                    handler_thread = threading.Thread(
                        target=self.handle_master_communication,
                        args=(client,),
                        daemon=True
                    )
                    handler_thread.start()

                except socket.timeout:
                    pass
                except Exception as e:
                    if self.running:
                        self.log(f"TCP server error: {e}", LOG_ERROR)

        except Exception as e:
            self.log(f"Failed to start TCP server: {e}", LOG_ERROR)

    def handle_master_communication(self, client):
        """Handle communication with the master"""
        buffer = b""

        try:
            while self.running:
                # Receive data
                data = client.recv(4096)
                if not data:
                    break

                buffer += data

                # Process complete messages with size prefix
                while len(buffer) >= 4:
                    # Get message size
                    msg_size = int.from_bytes(buffer[:4], byteorder='big')

                    # Check if we have the complete message
                    if len(buffer) >= 4 + msg_size:
                        # Extract message
                        msg_data = buffer[4:4 + msg_size]
                        buffer = buffer[4 + msg_size:]

                        # Parse and handle message
                        try:
                            message = json.loads(msg_data.decode())
                            self.handle_message(message)
                        except json.JSONDecodeError as e:
                            self.log(f"Invalid JSON: {e}", LOG_ERROR)
                    else:
                        # Wait for more data
                        break

        except Exception as e:
            self.log(f"Communication error: {e}", LOG_ERROR)

        finally:
            self.client_socket = None
            self.connected_master = None
            self.root.after(0, lambda: self.connection_label.config(
                text="Status: Disconnected"))
            self.log("Master disconnected")

    def handle_message(self, message):
        """Handle a message from the master"""
        msg_type = message.get("type", "")

        if msg_type == "handshake":
            self.log("Handshake received from master")
            # Send current status
            self.send_status_update()

        elif msg_type == "job":
            # Handle job message
            job_data = message.get("job", {})
            self.handle_job_request(job_data)

        elif msg_type == "command":
            # Handle command
            command = message.get("command", "")
            self.handle_command(command)

        elif msg_type == "disconnect":
            self.log("Disconnect signal received from master")

    def handle_job_request(self, job_data):
        """Handle a job request from the master"""
        job_id = job_data.get("job_id", str(uuid.uuid4()))

        # Check if we can accept the job
        max_queue = int(self.max_queue_var.get() if hasattr(self, 'max_queue_var') else 10)
        if len(self.task_queue) >= max_queue:
            # Queue is full
            response = {
                "type": "job_rejected",
                "job_id": job_id,
                "reason": "Queue is full",
                "request_id": job_data.get("request_id", "")
            }
            self.send_message(response)
            self.log(f"Job {job_id} rejected - queue is full")
            return

        # Create a new task
        task = ProcessingTask(job_id, job_data)
        task.folder_queue = job_data.get("selected_folders", [])

        # Add to queue
        self.task_queue.append(task)

        # Update status
        self.update_slave_status()

        # Update display
        self.update_queue_display()

        # Send acceptance
        response = {
            "type": "job_accepted",
            "job_id": job_id,
            "request_id": job_data.get("request_id", "")
        }
        self.send_message(response)

        self.log(f"Job {job_id} accepted and queued")

        # Start processing if not already active
        if not self.processing_active:
            self.start_processing()

    def handle_command(self, command):
        """Handle a command from the master"""
        self.log(f"Received command: {command}", LOG_DEBUG)

        if command == "query_status":
            self.send_status_update()
        elif command == "stop":
            self.stop_processing()
        elif command == "start":
            self.start_processing()
        elif command == "clear_queue":
            self.clear_queue()

    def send_message(self, message):
        """Send a message to the master with size prefix"""
        if not self.client_socket:
            return False

        try:
            data = json.dumps(message).encode()
            size = len(data).to_bytes(4, byteorder='big')
            self.client_socket.sendall(size + data)
            return True
        except Exception as e:
            self.log(f"Error sending message: {e}", LOG_ERROR)
            return False

    def send_status_update(self):
        """Send current status to the master"""
        # Determine current status
        max_queue = int(self.max_queue_var.get() if hasattr(self, 'max_queue_var') else 10)

        if self.current_task:
            if len(self.task_queue) >= max_queue:
                status = self.STATUS_BUSY_FULL
            else:
                status = self.STATUS_BUSY_READY
        else:
            if len(self.task_queue) >= max_queue:
                status = self.STATUS_FULL
            else:
                status = self.STATUS_READY

        self.status = status

        status_msg = {
            "type": "status",
            "status": status,
            "detail": f"Queue: {len(self.task_queue)} tasks, SubJobs: {len(self.sub_job_queue)}",
            "active_jobs": 1 if self.current_task else 0,
            "queue_size": len(self.task_queue),
            "available_slots": max(0, max_queue - len(self.task_queue))
        }
        self.send_message(status_msg)

    def update_slave_status(self):
        """Update slave status based on current state"""
        self.send_status_update()

    def start_processing_thread(self):
        """Start the main processing thread"""
        processing_thread = threading.Thread(target=self.process_tasks, daemon=True)
        processing_thread.start()

        # Start sub-job processing thread
        subjob_thread = threading.Thread(target=self.process_subjobs, daemon=True)
        subjob_thread.start()

    def start_processing(self):
        """Start processing tasks"""
        self.processing_active = True
        self.log("Processing started")
        self.update_slave_status()

    def stop_processing(self):
        """Stop processing tasks"""
        self.processing_active = False
        self.log("Processing stopped")
        self.update_slave_status()

    def pause_subjob_processing(self):
        """Pause sub-job processing"""
        self.subjob_processing_paused = True
        self.pause_subjob_button.config(state='disabled')
        self.start_subjob_button.config(state='normal')
        self.log("Sub-job processing paused")

    def resume_subjob_processing(self):
        """Resume sub-job processing"""
        self.subjob_processing_paused = False
        self.pause_subjob_button.config(state='normal')
        self.start_subjob_button.config(state='disabled')
        self.log("Sub-job processing resumed")

    def clear_queue(self):
        """Clear the task queue"""
        self.task_queue = []
        self.sub_job_queue = []
        self.update_queue_display()
        self.update_subjob_display()
        self.update_slave_status()
        self.log("Queue cleared")

    def clear_completed_tasks(self):
        """Clear completed tasks from the queue"""
        # Remove completed tasks from display (they're already removed from queue)
        self.update_queue_display()
        self.log("Cleared completed tasks from display")

    def process_tasks(self):
        """Main task processing loop"""
        while self.running:
            if self.processing_active and self.task_queue and not self.current_task:
                # Get next task
                self.current_task = self.task_queue.pop(0)
                self.current_task.start_time = time.time()
                self.current_task.status = "Processing"

                # Update display
                self.root.after(0, self.update_queue_display)

                # Send start notification
                if self.client_socket:
                    self.send_message({
                        "type": "job_started",
                        "job_id": self.current_task.job_id,
                        "folder": self.current_task.folder_queue[0] if self.current_task.folder_queue else ""
                    })

                # Process the task
                self.process_current_task()

            time.sleep(1)

    def process_current_task(self):
        """Process the current task by creating sub-jobs"""
        if not self.current_task:
            return

        # Create sub-jobs for each folder and pass
        for folder in self.current_task.folder_queue:
            for pass_info in self.current_task.passes:
                pass_type = pass_info[0]

                # Create sub-job
                subjob = SubJob(
                    task=self.current_task,
                    folder=folder,
                    pass_type=pass_type.lower().replace(" ", "_"),
                    job_id=self.current_task.job_id
                )

                # Add to sub-job queue
                self.sub_job_counter += 1
                subjob.counter = self.sub_job_counter
                self.sub_job_queue.append(subjob)

        # Update displays
        self.root.after(0, self.update_subjob_display)

        # Mark task as queued
        self.current_task.status = "Queued"
        self.root.after(0, self.update_queue_display)

        # Clear current task reference (sub-jobs will handle completion)
        self.current_task = None

        # Update status
        self.update_slave_status()

    def process_subjobs(self):
        """Process sub-jobs from the queue"""
        while self.running:
            if not self.subjob_processing_paused and self.sub_job_queue:
                # Get max concurrent processes
                max_proc = int(self.max_processes_var.get() if hasattr(self, 'max_processes_var') else 2)

                # Check current process count
                if len(self.processes) < max_proc:
                    # Get next pending sub-job
                    next_subjob = None
                    for subjob in self.sub_job_queue:
                        if subjob.status == "Pending":
                            next_subjob = subjob
                            break

                    if next_subjob:
                        # Start processing
                        self.process_single_subjob(next_subjob)

            time.sleep(0.5)

    def process_single_subjob(self, subjob):
        """Process a single sub-job"""
        subjob.status = "Processing"
        self.root.after(0, self.update_subjob_display)

        self.log(f"Processing sub-job {subjob.counter}: {subjob.pass_type} for {os.path.basename(subjob.folder)}")

        # Build command based on pass type
        command = self.build_dabarti_command(subjob)

        if command:
            # Start the process
            process_id = self.start_subprocess(command, subjob.task, subjob.folder, subjob.pass_type, subjob)
            if process_id:
                self.log(f"Started Dabarti process {process_id}")
            else:
                subjob.status = "Error"
                self.log(f"Failed to start process for sub-job {subjob.counter}", LOG_ERROR)
                self.check_task_completion(subjob.task)
        else:
            subjob.status = "Skipped"
            self.log(f"No command generated for sub-job {subjob.counter}")
            self.check_task_completion(subjob.task)

        self.root.after(0, self.update_subjob_display)

    def build_dabarti_command(self, subjob):
        """Build the Dabarti command for a sub-job"""
        task = subjob.task
        settings = task.settings

        # Get base executable
        exe_path = self.settings.get("exe_path") or settings.get("exe_path", "")
        if not exe_path:
            self.log("No Dabarti executable path set", LOG_ERROR)
            return None

        # Start building command
        command = [exe_path]

        # Add folder parameter
        command.append(subjob.folder)

        # Add command options
        command_settings = settings.get("command_settings", {})
        command_values = settings.get("command_values", {})

        # Handle different pass types
        if subjob.pass_type == "normal_pass" or subjob.pass_type == "normal":
            # Normal map generation
            command.append("--nodepth")
        elif subjob.pass_type.startswith("depth"):
            # Depth map generation
            command.append("--generatedepth")
            # Add quality if specified
            quality = subjob.pass_type.replace("depth_", "")
            if quality and quality != "depth":
                command.extend(["--depth_quality", quality])

        # Add other command options
        option_map = {
            "Output Name": "--basename",
            "Resolution (width)": "--resolution",
            "Shadow Threshold": "--shadowthreshold",
            "Flat Radius": "--flatradius",
            "Stripheight": "--strip_height"
        }

        for option, flag in option_map.items():
            if command_settings.get(option) and option in command_values:
                value = command_values[option]
                if value:
                    command.extend([flag, value])

        return command

    def start_subprocess(self, command, task=None, folder=None, quality=None, subjob=None):
        """Start a subprocess with tracking"""
        try:
            # Create process
            process = subprocess.Popen(command,
                                       creationflags=subprocess.CREATE_NEW_CONSOLE if sys.platform == 'win32' else 0)

            # Generate process ID
            process_id = str(uuid.uuid4())

            # Store process info
            self.processes[process_id] = process
            self.process_info[process_id] = {
                'task': task,
                'folder': folder,
                'quality': quality,
                'subjob': subjob,
                'command': ' '.join(command),
                'start_time': time.time()
            }

            # Start thread to wait for completion
            thread = threading.Thread(
                target=self.wait_for_process,
                args=(process_id,),
                daemon=True
            )
            thread.start()

            return process_id

        except Exception as e:
            self.log(f"Failed to start process: {e}", LOG_ERROR)
            return None

    def wait_for_process(self, process_id):
        """Wait for a process to complete"""
        if process_id not in self.processes:
            return

        process = self.processes[process_id]
        info = self.process_info.get(process_id, {})

        try:
            # Wait for process to complete
            retcode = process.wait()

            # Calculate duration
            duration = time.time() - info.get('start_time', 0)
            duration_str = f"{duration:.1f}s" if duration < 60 else f"{duration / 60:.1f}min"

            self.log(f"Process {process_id} completed with code {retcode} ({duration_str})")

            # Handle completion
            self.root.after(0, lambda: self.handle_process_completion(process_id, retcode))

        except Exception as e:
            self.log(f"Error waiting for process {process_id}: {e}", LOG_ERROR)
        finally:
            # Clean up
            if process_id in self.processes:
                del self.processes[process_id]
            if process_id in self.process_info:
                del self.process_info[process_id]

    def handle_process_completion(self, process_id, retcode):
        """Handle process completion"""
        info = self.process_info.get(process_id, {})
        subjob = info.get('subjob')

        if subjob:
            if retcode == 0:
                subjob.status = "Completed"
                self.log(f"Sub-job {subjob.counter} completed successfully")
            else:
                subjob.status = "Error"
                self.log(f"Sub-job {subjob.counter} failed with code {retcode}", LOG_ERROR)

            # Remove from sub-job queue
            if subjob in self.sub_job_queue:
                self.sub_job_queue.remove(subjob)

            # Update display
            self.update_subjob_display()

            # Check if task is complete
            if subjob.task:
                self.check_task_completion(subjob.task)

    def check_task_completion(self, task):
        """Check if all sub-jobs for a task are complete"""
        # Check if any sub-jobs remain for this task
        remaining = any(sj for sj in self.sub_job_queue if sj.task == task)
        active = any(info.get('task') == task for info in self.process_info.values())

        if not remaining and not active:
            # Task is complete
            task.status = "Completed"
            task.end_time = time.time()

            self.log(f"Task {task.job_id} completed")

            # Run albedo processor if configured
            self.run_albedo_processor(task)

            # Send completion notification
            if self.client_socket:
                for folder in task.folder_queue:
                    self.send_message({
                        "type": "job_completed",
                        "job_id": task.job_id,
                        "folder": folder,
                        "timestamp": time.time()
                    })

            # Update displays
            self.update_queue_display()
            self.update_slave_status()

    def run_albedo_processor(self, task):
        """Run the Albedo processor after Dabarti job completion"""
        albedo_settings = task.settings.get("albedo_settings", {})
        if not albedo_settings.get("enabled", False):
            return

        self.log(f"Starting Albedo processing for job {task.job_id}...")

        try:
            # Use local path if set, otherwise use the one from master
            albedo_exe = self.settings.get("albedo_exe_path") or albedo_settings.get("exe_path")

            if not albedo_exe or not os.path.exists(albedo_exe):
                self.log(f"Albedo processor not found at '{albedo_exe}'", LOG_WARNING)
                return

            for folder in task.folder_queue:
                output_file = os.path.join(folder, f"{os.path.basename(folder)}_albedo.tif")

                # Build command
                command = ['python', albedo_exe, folder, '-o', output_file]

                if 'method' in albedo_settings:
                    command.extend(['-m', albedo_settings['method']])
                if 'bit_depth' in albedo_settings:
                    command.extend(['-b', albedo_settings['bit_depth']])
                if 'compression' in albedo_settings:
                    command.extend(['-c', albedo_settings['compression']])
                if not albedo_settings.get('preserve_color', True):
                    command.append('--no-color-preserve')

                self.log(f"Executing Albedo command: {' '.join(command)}")

                # Run the process
                result = subprocess.run(command, capture_output=True, text=True, check=False)

                if result.returncode == 0:
                    self.log(f"Albedo processing successful for {os.path.basename(folder)}")
                else:
                    self.log(f"Albedo processing failed for {os.path.basename(folder)}", LOG_ERROR)
                    if result.stderr:
                        self.log(f"Error: {result.stderr}", LOG_ERROR)

        except Exception as e:
            self.log(f"Exception during Albedo processing: {e}", LOG_ERROR)

    def update_queue_display(self):
        """Update the queue display"""
        # Clear current items
        for item in self.queue_tree.get_children():
            self.queue_tree.delete(item)

        # Add current task if any
        if self.current_task:
            self.add_task_to_tree(self.current_task)

        # Add queued tasks
        for task in self.task_queue:
            self.add_task_to_tree(task)

    def add_task_to_tree(self, task):
        """Add a task to the tree view"""
        # Calculate elapsed time
        if task.start_time:
            elapsed = time.time() - task.start_time if not task.end_time else task.end_time - task.start_time
            elapsed_str = f"{int(elapsed)}s"
        else:
            elapsed_str = "-"

        # Get folder names
        folder_names = [os.path.basename(f) for f in task.folder_queue[:2]]
        folders_str = ", ".join(folder_names)
        if len(task.folder_queue) > 2:
            folders_str += f" (+{len(task.folder_queue) - 2})"

        # Calculate progress
        total_passes = len(task.passes) * len(task.folder_queue)
        completed = 0
        for folder in task.folder_queue:
            for pass_info in task.passes:
                # Check if this combination is complete
                # (This is simplified - you'd need to track actual completion)
                pass

        progress = f"{completed}/{total_passes} passes"

        # Insert into tree
        self.queue_tree.insert('', tk.END, values=(
            task.job_id[:8] + "...",
            folders_str,
            task.status,
            elapsed_str,
            progress
        ))

    def update_subjob_display(self):
        """Update the sub-job display"""
        self.subjob_listbox.delete(0, tk.END)

        for subjob in self.sub_job_queue:
            info = subjob.get_display_info()
            display_text = f"#{info['counter']} | {info['job_id'][:8]} | {info['folder']} | {info['pass_type']} | {info['status']}"
            self.subjob_listbox.insert(tk.END, display_text)

            # Color code by status
            index = self.subjob_listbox.size() - 1
            if info['status'] == "Completed":
                self.subjob_listbox.itemconfig(index, fg='green')
            elif info['status'] == "Processing":
                self.subjob_listbox.itemconfig(index, fg='orange')
            elif info['status'] == "Error":
                self.subjob_listbox.itemconfig(index, fg='red')
            elif info['status'] == "Skipped":
                self.subjob_listbox.itemconfig(index, fg='gray')

    def check_subjob_pause_state(self):
        """Check if sub-job processing should be paused"""
        # This could be enhanced with more sophisticated logic
        pass

    def on_closing(self):
        """Handle window closing"""
        self.running = False

        # Stop all processes
        for process_id, process in self.processes.items():
            try:
                process.terminate()
            except:
                pass

        # Close network sockets
        if self.socket:
            try:
                self.socket.close()
            except:
                pass

        if self.client_socket:
            try:
                self.client_socket.close()
            except:
                pass

        self.root.destroy()


if __name__ == "__main__":
    app = DabartiSlaveApp()

    # Set up proper shutdown
    app.root.protocol("WM_DELETE_WINDOW", app.on_closing)

    # Start the application
    app.root.mainloop()
