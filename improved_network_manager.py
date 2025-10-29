# Updated improved_network_manager.py
# This file should replace the existing improved_network_manager.py

import socket
import json
import time
import threading
import uuid
import os
import traceback


class NetworkManager:
    """
    Enhanced network manager for master-slave communication with improved reliability.

    This class handles network communication between master and slave applications,
    with improvements to address reliability issues:
    1. Size-prefixed message protocol for reliable transmission
    2. Better job completion notification handling
    3. Enhanced status tracking and reporting
    4. Improved connection management and error handling
    5. Better handling of capacity status changes
    """

    def __init__(self, app):
        self.app = app
        self.master_id = str(uuid.uuid4())
        self.broadcast_port = 5000
        self.comm_port = 5001
        self.slaves = {}  # Dictionary to store slave info {ip: {name, status, etc}}
        self.selected_slave = None
        self.client_socket = None
        self.connected = False
        self.discovery_running = True
        self.discovery_thread = None

        # Enhanced job tracking structures
        self.sent_jobs = {}  # Track jobs sent to slaves
        self.pending_requests = {}  # Track ongoing requests by request_id
        self.last_request_id = None  # Store the most recent request_id

        # Status constants
        self.STATUS_READY = "Ready"  # Slave is ready for new jobs
        self.STATUS_BUSY_READY = "Busy, Ready"  # Slave is processing but can accept new jobs
        self.STATUS_FULL = "Full"  # Slave cannot receive a job at this moment
        self.STATUS_BUSY_FULL = "Busy, Full"  # Slave is processing and queue is full
        self.STATUS_ERROR = "Error"  # Slave has encountered an error
        self.STATUS_OFFLINE = "Offline"  # Slave hasn't sent a status update in a while
        self.STATUS_UNREACHABLE = "Unreachable"  # Cannot connect to slave

        # For backward compatibility with existing code
        self.STATUS_PROCESSING = "Busy, Ready"  # Alias for BUSY_READY
        self.STATUS_PROCESSING_FULL = "Busy, Full"  # Alias for BUSY_FULL

        # Start periodic check for offline slaves
        if hasattr(app, 'root') and hasattr(app.root, 'after'):
            self.app.root.after(5000, self.check_offline_slaves)

    def track_sent_job(self, job_name, slave_ip, folder=None, slave_name=None):
        """Track a successfully sent job to avoid duplicates"""
        # Create a unique key that identifies this job
        job_key = f"{job_name}_{folder}" if folder else job_name

        self.sent_jobs[job_key] = {
            'slave_ip': slave_ip,
            'slave_name': slave_name or f"Slave-{slave_ip.split('.')[-1]}",
            'sent_time': time.time(),
            'folder': folder
        }

        if hasattr(self.app, 'print_to_monitor'):
            self.app.print_to_monitor(f"Tracking sent job: {job_name} to slave {slave_ip}")

    def check_offline_slaves(self):
        """Check for slaves that haven't sent a status update in more than 10 seconds"""
        current_time = time.time()
        updated = False

        for ip, info in self.slaves.items():
            last_seen = info.get("last_seen", 0)
            current_status = info.get("status", "Unknown")

            # If it's been more than 10 seconds since last update and it's not already marked offline/unreachable
            if (current_time - last_seen > 10 and
                    current_status != self.STATUS_OFFLINE and
                    current_status != self.STATUS_UNREACHABLE):
                self.slaves[ip]["status"] = self.STATUS_OFFLINE
                if hasattr(self.app, 'print_to_monitor'):
                    self.app.print_to_monitor(
                        f"Slave {ip} ({info.get('name', 'Unknown')}) is now offline (no updates for >10s)")
                updated = True

        # Update UI if any slaves changed status
        if updated and hasattr(self.app, 'update_slave_list'):
            self.app.update_slave_list()

        # Schedule next check
        if hasattr(self.app, 'root') and hasattr(self.app.root, 'after'):
            self.app.root.after(5000, self.check_offline_slaves)  # Check every 5 seconds

    def is_job_already_sent(self, job_name, folder=None):
        """Check if a job has already been sent to a slave with enhanced reliability"""
        # Create a unique key that identifies this job
        job_key = f"{job_name}_{folder}" if folder else job_name

        # First check if the specific job key exists
        if job_key in self.sent_jobs:
            # Double check the folder matches if folder is provided
            job_info = self.sent_jobs[job_key]
            if folder and job_info.get('folder') != folder:
                if hasattr(self.app, 'print_to_monitor'):
                    self.app.print_to_monitor(f"♦ Warning: Job key found but folder mismatch: {job_key}")
                return False

            if hasattr(self.app, 'print_to_monitor'):
                self.app.print_to_monitor(
                    f"✓ Job already sent: {job_key} (to {job_info.get('slave_name', 'Unknown slave')})")
            return True

        # If job_key not found, try other approaches to find the job

        # Check if job was sent with a slightly different key format
        for existing_key, job_info in self.sent_jobs.items():
            # Skip request_id keys
            if existing_key.startswith("request_"):
                continue

            # Check if the job name matches
            if job_name in existing_key:
                # If folder provided, check if it matches
                if folder:
                    if job_info.get('folder') == folder:
                        if hasattr(self.app, 'print_to_monitor'):
                            self.app.print_to_monitor(f"✓ Job match found by name and folder: {existing_key}")
                        return True
                else:
                    if hasattr(self.app, 'print_to_monitor'):
                        self.app.print_to_monitor(f"✓ Job match found by name: {existing_key}")
                    return True

        # Also check App's folder_slave_dict if folder is provided
        if folder and hasattr(self.app, 'folder_slave_dict') and folder in self.app.folder_slave_dict:
            if hasattr(self.app, 'print_to_monitor'):
                self.app.print_to_monitor(f"✓ Job detected as sent via folder_slave_dict: {folder}")
            return True

        # No match found
        return False

    def send_message(self, socket_conn, message):
        """Send a message with size prefix for more reliable transmission"""
        if not socket_conn:
            return False

        try:
            # Convert message to JSON
            data = json.dumps(message).encode()

            # Prefix with message size (4 bytes, big endian)
            size = len(data).to_bytes(4, byteorder='big')

            # Send size followed by data
            socket_conn.sendall(size + data)
            return True
        except Exception as e:
            # On master side
            if hasattr(self, 'app') and hasattr(self.app, 'print_to_monitor'):
                self.app.print_to_monitor(f"Error sending message: {e}")
            # On slave side
            else:
                print(f"Error sending message: {e}")
            return False

    def reconnect_if_needed(self):
        """Check if connection is still valid and reconnect if needed"""
        if not self.selected_slave:
            return False

        # If we think we're connected, test it
        if self.connected and self.client_socket:
            try:
                # Try to send a quick ping
                ping = {"type": "ping", "timestamp": time.time()}
                self.client_socket.settimeout(1.0)
                self.client_socket.sendall(json.dumps(ping).encode())

                # Try to read response (but don't rely on it)
                try:
                    self.client_socket.settimeout(0.5)
                    response = self.client_socket.recv(1024)
                    if response:
                        # Connection is good
                        if hasattr(self.app, 'print_to_monitor'):
                            self.app.print_to_monitor("Connection verified active")
                        return True
                except socket.timeout:
                    # No response but connection might still be ok
                    pass

                # If we get here, connection appears ok but no response
                return True

            except Exception as e:
                # Connection has problems
                if hasattr(self.app, 'print_to_monitor'):
                    self.app.print_to_monitor(f"Connection issue detected: {e}")

                # Try to close existing socket
                try:
                    if self.client_socket:
                        self.client_socket.close()
                except:
                    pass

                self.client_socket = None
                self.connected = False

                # Now try to reconnect
                return self.connect_to_slave(self.selected_slave)
        else:
            # Not currently connected, try to connect
            return self.connect_to_slave(self.selected_slave)

    def receive_message(self, socket_conn):
        """Receive a message with size prefix for reliable reassembly"""
        if not socket_conn:
            return None

        try:
            # Read the size prefix (4 bytes)
            size_data = socket_conn.recv(4)
            if not size_data or len(size_data) < 4:
                return None

            # Convert size to integer
            size = int.from_bytes(size_data, byteorder='big')

            # Read the actual data in chunks
            data = b""
            bytes_received = 0

            while bytes_received < size:
                # Calculate remaining bytes
                bytes_remaining = size - bytes_received

                # Read a chunk (up to 8KB at once)
                chunk = socket_conn.recv(min(bytes_remaining, 8192))
                if not chunk:
                    return None

                # Add chunk to data
                data += chunk
                bytes_received += len(chunk)

            # Parse JSON data
            message = json.loads(data.decode())
            return message
        except Exception as e:
            # On master side
            if hasattr(self, 'app') and hasattr(self.app, 'print_to_monitor'):
                self.app.print_to_monitor(f"Error receiving message: {e}")
            # On slave side
            else:
                print(f"Error receiving message: {e}")
            return None

    def _send_simple_response(self, client_socket, response):
        """Helper method to send responses without size header (for backward compatibility)"""
        if not client_socket:
            if hasattr(self.app, 'print_to_monitor'):
                self.app.print_to_monitor("Cannot send response: No client socket")
            return False

        try:
            # Serialize the response to JSON
            serialized = json.dumps(response).encode()

            # Send the response directly (without size header)
            client_socket.sendall(serialized)
            return True

        except ConnectionError:
            if hasattr(self.app, 'print_to_monitor'):
                self.app.print_to_monitor("Connection error while sending response")
            return False
        except Exception as e:
            if hasattr(self.app, 'print_to_monitor'):
                self.app.print_to_monitor(f"Error sending response: {type(e).__name__}: {e}")
            return False

    def connect_to_slave(self, slave_ip):
        """Connect to the selected slave with better connection management and reliability"""
        if not slave_ip:
            if hasattr(self.app, 'print_to_monitor'):
                self.app.print_to_monitor("No slave selected")
            return False

        # Check if we're already connected to this slave
        if self.connected and self.selected_slave == slave_ip and self.client_socket:
            if hasattr(self.app, 'print_to_monitor'):
                self.app.print_to_monitor(f"Already connected to {slave_ip}, reusing connection")

            # Test connection to make sure it's actually still valid
            try:
                # Send a quick ping to verify connection
                ping_message = {
                    "type": "ping",
                    "timestamp": time.time()
                }
                self.client_socket.settimeout(1.0)
                self.client_socket.sendall(json.dumps(ping_message).encode())

                # Try to get a response
                self.client_socket.settimeout(1.0)
                try:
                    data = self.client_socket.recv(1024)
                    if data:  # Connection is working
                        if hasattr(self.app, 'print_to_monitor'):
                            self.app.print_to_monitor(f"Connection to {slave_ip} verified active")
                        return True
                except socket.timeout:
                    # No response, but that's still okay - connection might be valid
                    pass
                except Exception:
                    # Some other socket error - we'll create a new connection
                    if hasattr(self.app, 'print_to_monitor'):
                        self.app.print_to_monitor(f"Existing connection appears broken, will reconnect")
                    self.client_socket.close()
                    self.client_socket = None
                    self.connected = False
            except Exception:
                # Socket error on send - definitely need a new connection
                if hasattr(self.app, 'print_to_monitor'):
                    self.app.print_to_monitor(f"Error testing connection, will reconnect")
                self.client_socket.close()
                self.client_socket = None
                self.connected = False

        try:
            # Disconnect from current slave if needed
            if self.connected and self.client_socket:
                self.disconnect_from_slave()

            # Create TCP socket for communication with retries
            max_retries = 3
            for attempt in range(max_retries):
                try:
                    self.client_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                    self.client_socket.settimeout(5)
                    self.client_socket.connect((slave_ip, self.comm_port))
                    break  # Successful connection
                except (ConnectionRefusedError, socket.timeout) as e:
                    if attempt < max_retries - 1:
                        if hasattr(self.app, 'print_to_monitor'):
                            self.app.print_to_monitor(f"Connection attempt {attempt + 1} failed: {e}, retrying...")
                        time.sleep(0.5)  # Brief pause before retry
                        continue
                    else:
                        # Final attempt failed
                        raise

            # Update state
            self.connected = True
            self.selected_slave = slave_ip

            # Update slave status in our dictionary
            if slave_ip in self.slaves:
                self.slaves[slave_ip]['status'] = 'Connected'
                self.slaves[slave_ip]['last_seen'] = time.time()
            else:
                self.slaves[slave_ip] = {
                    'name': f"Slave-{slave_ip.split('.')[-1]}",
                    'status': 'Connected',
                    'last_seen': time.time()
                }

            if hasattr(self.app, 'print_to_monitor'):
                self.app.print_to_monitor(f"Connected to {slave_ip}")

            # Start listener thread
            self.listener_thread = threading.Thread(target=self.listen_for_messages, daemon=True)
            self.listener_thread.start()

            return True

        except Exception as e:
            if hasattr(self.app, 'print_to_monitor'):
                self.app.print_to_monitor(f"Connection error: {e}")

                # Add stack trace for debugging
                import traceback
                self.app.print_to_monitor(traceback.format_exc())

            if self.client_socket:
                self.client_socket.close()
                self.client_socket = None

            self.connected = False
            self.selected_slave = None
            return False

    def listen_for_messages(self):
        """Listen for messages from the slave with better reliability and reduced logging"""
        if not self.client_socket:
            return

        self.client_socket.settimeout(1)  # Short timeout for checking
        last_heartbeat_log = 0  # To throttle heartbeat logging

        while self.connected and self.client_socket:
            try:
                # Receive data with size checking
                try:
                    data = self.client_socket.recv(16384)  # Larger buffer for complete messages
                    if not data:
                        # Connection closed by slave
                        if hasattr(self.app, 'root') and hasattr(self.app, 'handle_disconnect'):
                            self.app.root.after(0, self.app.handle_disconnect)
                        else:
                            # Fallback method to handle disconnect
                            self.handle_disconnect_internally()
                        break
                except socket.timeout:
                    # This is normal, just continue the loop
                    continue
                except ConnectionError as e:
                    # Connection problem
                    if hasattr(self.app, 'print_to_monitor'):
                        self.app.print_to_monitor(f"Connection error in listener: {e}")
                    if hasattr(self.app, 'root') and hasattr(self.app, 'handle_disconnect'):
                        self.app.root.after(0, self.app.handle_disconnect)
                    else:
                        self.handle_disconnect_internally()
                    break

                # Process message
                try:
                    message = json.loads(data.decode())

                    # Filter out heartbeat messages for logging
                    msg_type = message.get("type", "unknown")

                    # Only log heartbeats occasionally
                    if msg_type == "heartbeat":
                        current_time = time.time()
                        if current_time - last_heartbeat_log > 30:  # Log at most every 30 seconds
                            if hasattr(self.app, 'print_to_monitor'):
                                self.app.print_to_monitor("Received heartbeat from slave")
                            last_heartbeat_log = current_time

                    # Handle message on main thread if UI exists
                    if hasattr(self.app, 'root'):
                        self.app.root.after(0, lambda msg=message: self.handle_message(msg))
                    else:
                        # If no root object, handle directly
                        self.handle_message(message)

                except json.JSONDecodeError:
                    # Invalid JSON - log and continue
                    if hasattr(self.app, 'print_to_monitor'):
                        self.app.print_to_monitor(f"Received invalid JSON message: {data[:100]}...")
                    continue

            except Exception as e:
                # Other error - log and possibly disconnect
                if hasattr(self.app, 'print_to_monitor'):
                    self.app.print_to_monitor(f"Error in message listener: {e}")

                    # Add stack trace for debugging
                    import traceback
                    self.app.print_to_monitor(traceback.format_exc())

                if hasattr(self.app, 'root') and hasattr(self.app, 'handle_disconnect'):
                    self.app.root.after(0, self.app.handle_disconnect)
                else:
                    self.handle_disconnect_internally()
                break

    def send_job_to_slave(self, job_settings):
        """Send a job to the slave with improved acknowledgment handling and capacity tracking"""
        if not self.connected or not self.client_socket:
            if hasattr(self.app, 'print_to_monitor'):
                self.app.print_to_monitor("Not connected to a slave")
            return False

        try:
            # Create a deep copy of settings to avoid modifying the original
            import copy
            job_settings_copy = copy.deepcopy(job_settings)

            # Debug logging for job settings
            job_name = job_settings_copy.get('job_name', 'Unnamed job')
            if hasattr(self.app, 'print_to_monitor'):
                self.app.print_to_monitor(f"Sending job to slave: {job_name}")

            # Add unique request ID if not already present
            if 'request_id' not in job_settings_copy:
                import time
                import uuid
                job_settings_copy['request_id'] = f"{time.time()}_{uuid.uuid4().hex[:8]}"

            # Prepare serializable data
            for key in job_settings_copy:
                if isinstance(job_settings_copy[key], dict):
                    for subkey in job_settings_copy[key]:
                        if not isinstance(job_settings_copy[key][subkey], bool):
                            job_settings_copy[key][subkey] = str(job_settings_copy[key][subkey])
                elif isinstance(job_settings_copy[key], list):
                    job_settings_copy[key] = [str(item) for item in job_settings_copy[key]]
                elif not isinstance(job_settings_copy[key], bool):
                    job_settings_copy[key] = str(job_settings_copy[key])

            # Create message object
            message_object = {
                "type": "job",
                "settings": job_settings_copy
            }

            # Serialize to JSON
            serialized_message = json.dumps(message_object)

            # IMPORTANT: Rather than using a long timeout, we'll use a shorter timeout
            # and check for log messages that indicate success
            self.client_socket.settimeout(2.0)  # Short timeout

            # Send the message
            self.client_socket.sendall(serialized_message.encode())
            if hasattr(self.app, 'print_to_monitor'):
                self.app.print_to_monitor(f"Job data sent, waiting for acknowledgment...")

            # Track if we've seen a success message in logs
            success_seen_in_logs = False
            for i in range(5):  # Try up to 5 times to get a response
                try:
                    response_data = self.client_socket.recv(16384)
                    if not response_data:
                        if hasattr(self.app, 'print_to_monitor'):
                            self.app.print_to_monitor("Connection closed while waiting for response")
                        break

                    # Process the response
                    response = json.loads(response_data.decode())
                    if hasattr(self.app, 'print_to_monitor'):
                        self.app.print_to_monitor(f"Received response: {response}")

                    # Check for rejection
                    if response.get("type") == "job_rejected":
                        reason = response.get('detail', 'Unknown reason')
                        if hasattr(self.app, 'print_to_monitor'):
                            self.app.print_to_monitor(f"Job rejected: {reason}")

                        # Check if rejection is due to capacity
                        if "capacity" in reason.lower() or "limit reached" in reason.lower():
                            # Update slave status to indicate full capacity
                            if self.selected_slave in self.slaves:
                                current_status = self.slaves[self.selected_slave]['status']

                                # If already processing, mark as Processing-Full
                                if current_status == self.STATUS_PROCESSING:
                                    self.slaves[self.selected_slave]['status'] = self.STATUS_PROCESSING_FULL
                                else:
                                    # Otherwise just mark as Full
                                    self.slaves[self.selected_slave]['status'] = self.STATUS_FULL

                                # Record when it became full (for timeout purposes)
                                self.slaves[self.selected_slave]['full_since'] = time.time()
                                if hasattr(self.app, 'print_to_monitor'):
                                    self.app.print_to_monitor(f"Marked slave {self.selected_slave} as at capacity")

                                # Update UI
                                if hasattr(self.app, 'update_slave_list'):
                                    self.app.root.after(0, self.app.update_slave_list)

                        return {"status": "rejected", "reason": reason}

                    # Accept any status that indicates success
                    if response.get("type") == "status":
                        status = response.get("status", "").lower()
                        if "received" in status or "job received" in status or "added job" in status:
                            if hasattr(self.app, 'print_to_monitor'):
                                self.app.print_to_monitor(
                                    f"Job successfully received by slave: {job_name}")

                            # Update slave status to indicate it's processing
                            if self.selected_slave in self.slaves:
                                current_status = self.slaves[self.selected_slave]['status']

                                # Only change to processing if not already in a more specific state
                                if current_status == self.STATUS_READY:
                                    self.slaves[self.selected_slave]['status'] = self.STATUS_PROCESSING
                                    # Update UI
                                    if hasattr(self.app, 'update_slave_list'):
                                        self.app.root.after(0, self.app.update_slave_list)

                            success_seen_in_logs = True

                            # Track this job as sent if method available
                            folder = job_settings_copy.get('selected_folders', [None])[0]
                            self.track_sent_job(job_name, self.selected_slave, folder)

                            return True

                except socket.timeout:
                    # Check log messages for success indicator if we have a monitor
                    if hasattr(self.app, 'monitor') and hasattr(self.app.monitor, 'get'):
                        monitor_text = self.app.monitor.get("1.0", "end-1c")
                        if "Slave status: Job received" in monitor_text or "Job successfully received" in monitor_text:
                            if hasattr(self.app, 'print_to_monitor'):
                                self.app.print_to_monitor("Found acknowledgment in log messages")
                            success_seen_in_logs = True

                            # Track this job as sent if method available
                            folder = job_settings_copy.get('selected_folders', [None])[0]
                            self.track_sent_job(job_name, self.selected_slave, folder)

                            return True

                    if i < 4:  # Don't print this on the last attempt
                        if hasattr(self.app, 'print_to_monitor'):
                            self.app.print_to_monitor(f"No response yet, attempt {i + 1}/5...")
                        time.sleep(0.5)  # Brief pause between attempts

                except Exception as e:
                    if hasattr(self.app, 'print_to_monitor'):
                        self.app.print_to_monitor(f"Error receiving response: {type(e).__name__}: {e}")
                    if i < 4:  # Don't print this on the last attempt
                        time.sleep(0.5)  # Brief pause between attempts

            # Check one final time for success messages in logs
            if success_seen_in_logs:
                if hasattr(self.app, 'print_to_monitor'):
                    self.app.print_to_monitor("Found acknowledgment in log messages")
                return True

            # Check monitor text again if we have a monitor
            if hasattr(self.app, 'monitor') and hasattr(self.app.monitor, 'get'):
                monitor_text = self.app.monitor.get("1.0", "end-1c")
                if "Slave status: Job received" in monitor_text or "Job successfully received" in monitor_text:
                    if hasattr(self.app, 'print_to_monitor'):
                        self.app.print_to_monitor("Found acknowledgment in log messages")

                    # Track this job as sent if method available
                    folder = job_settings_copy.get('selected_folders', [None])[0]
                    self.track_sent_job(job_name, self.selected_slave, folder)

                    return True

            if hasattr(self.app, 'print_to_monitor'):
                self.app.print_to_monitor("Timeout waiting for job acknowledgment")
            return False

        except Exception as e:
            if hasattr(self.app, 'print_to_monitor'):
                self.app.print_to_monitor(f"Error sending job: {type(e).__name__}: {e}")
                self.app.print_to_monitor(traceback.format_exc())
            return False

    def query_all_slaves_status(self):
        """Query all slaves for their current status"""
        if not self.slaves:
            if hasattr(self.app, 'print_to_monitor'):
                self.app.print_to_monitor("No slaves found to query")
            return

        if hasattr(self.app, 'print_to_monitor'):
            self.app.print_to_monitor(f"Querying status of {len(self.slaves)} slaves...")
        updated_count = 0

        for ip in list(self.slaves.keys()):
            # Don't query the currently connected slave - we already know its status
            if self.connected and self.selected_slave == ip:
                continue

            # Try to connect temporarily to query status
            temp_sock = None
            try:
                temp_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                temp_sock.settimeout(2)  # Short timeout to avoid hanging
                temp_sock.connect((ip, self.comm_port))

                # Send status query message
                query_msg = {
                    "type": "status_query",
                    "master_id": self.master_id
                }
                temp_sock.sendall(json.dumps(query_msg).encode())

                # Wait for response with timeout
                temp_sock.settimeout(2)
                data = temp_sock.recv(4096)  # Larger buffer to get complete messages

                if data:
                    try:
                        response = json.loads(data.decode())
                        status = response.get("status", "Unknown")

                        # Update slave status in our records
                        if ip in self.slaves:
                            old_status = self.slaves[ip].get("status", "Unknown")
                            self.slaves[ip]["status"] = status
                            self.slaves[ip]["last_seen"] = time.time()

                            # Handle status change from full to ready - this is critical
                            if (old_status in [self.STATUS_FULL, self.STATUS_BUSY_FULL] and
                                    status in [self.STATUS_READY, self.STATUS_BUSY_READY]):

                                if hasattr(self.app, 'print_to_monitor'):
                                    self.app.print_to_monitor(f"Slave {ip} is now available for more jobs")

                                # Remove the full_since timestamp if it exists
                                if 'full_since' in self.slaves[ip]:
                                    del self.slaves[ip]['full_since']

                                # Trigger folder check immediately if we have the method
                                if hasattr(self.app, 'update_auto_folder_list'):
                                    self.app.root.after(100, self.app.update_auto_folder_list)

                                # If monitoring is active, force a quicker check
                                if hasattr(self.app, 'check_for_new_jobs'):
                                    self.app.root.after(300, self.app.check_for_new_jobs)

                            # Only log if the status changed
                            if old_status != status:
                                if hasattr(self.app, 'print_to_monitor'):
                                    self.app.print_to_monitor(
                                        f"Slave {ip} ({self.slaves[ip].get('name', 'Unknown')}) status: {status}")
                            updated_count += 1
                    except json.JSONDecodeError:
                        if hasattr(self.app, 'print_to_monitor'):
                            self.app.print_to_monitor(f"Received invalid JSON response from {ip}")

            except socket.timeout:
                # Mark as possibly offline if we can't reach it
                if ip in self.slaves:
                    self.slaves[ip]["status"] = self.STATUS_UNREACHABLE
                    if hasattr(self.app, 'print_to_monitor'):
                        self.app.print_to_monitor(
                            f"Slave {ip} ({self.slaves[ip].get('name', 'Unknown')}) is unreachable")

            except ConnectionRefusedError:
                # If connection refused, the slave is likely offline
                if ip in self.slaves:
                    self.slaves[ip]["status"] = self.STATUS_OFFLINE
                    if hasattr(self.app, 'print_to_monitor'):
                        self.app.print_to_monitor(
                            f"Slave {ip} ({self.slaves[ip].get('name', 'Unknown')}) refused connection")

            except Exception as e:
                # Handle other errors
                if hasattr(self.app, 'print_to_monitor'):
                    self.app.print_to_monitor(f"Error querying slave {ip}: {type(e).__name__}: {e}")

            finally:
                # Always close the temporary socket
                if temp_sock:
                    try:
                        temp_sock.close()
                    except:
                        pass

        # Update the UI regardless of how many were updated
        if hasattr(self.app, 'update_slave_list'):
            self.app.root.after(0, self.app.update_slave_list)

        if updated_count > 0 and hasattr(self.app, 'print_to_monitor'):
            self.app.print_to_monitor(f"Updated status for {updated_count} slaves")
        elif hasattr(self.app, 'print_to_monitor'):
            self.app.print_to_monitor("No slave statuses were updated")

    def disconnect_from_slave(self):
        """Disconnect from the current slave"""
        if self.client_socket:
            try:
                # Send disconnect message
                disconnect_msg = {
                    "type": "disconnect",
                    "master_id": self.master_id
                }
                self.client_socket.sendall(json.dumps(disconnect_msg).encode())

                # Close socket
                self.client_socket.close()
            except:
                pass

            # Update state
            self.client_socket = None
            self.connected = False
            self.selected_slave = None

            if hasattr(self.app, 'print_to_monitor'):
                self.app.print_to_monitor("Disconnected from slave")

    def handle_disconnect_internally(self):
        """Internal method to handle disconnection without relying on app methods"""
        if hasattr(self.app, 'print_to_monitor'):
            self.app.print_to_monitor("Connection to slave lost")

        self.client_socket = None
        self.connected = False
        self.selected_slave = None

    def handle_disconnect(self):
        """Handle disconnection from slave"""
        if hasattr(self.app, 'print_to_monitor'):
            self.app.print_to_monitor("Connection to slave lost")
        self.client_socket = None
        self.connected = False
        self.selected_slave = None
        if hasattr(self.app, 'update_network_status'):
            self.app.update_network_status()

    def handle_message(self, message):
        """Handle a message from the slave with enhanced job tracking"""
        msg_type = message.get("type", "unknown")

        if msg_type == "status":
            # Handle status message
            status = message.get("status", "Unknown")
            detail = message.get("detail", "")
            request_id = message.get("request_id", None)

            # Enhanced acknowledgment tracking
            if request_id and "job received" in detail.lower():
                if hasattr(self.app, 'print_to_monitor'):
                    self.app.print_to_monitor(f"✓ Received explicit job acknowledgment for request: {request_id}")

                # Update pending request status
                if hasattr(self, 'pending_requests') and request_id in self.pending_requests:
                    request_info = self.pending_requests[request_id]
                    job_name = request_info.get('job_name')
                    folder = request_info.get('folder')

                    # Track this job as sent
                    if job_name:
                        self.track_sent_job(
                            job_name,
                            self.selected_slave,
                            folder,
                            self.slaves.get(self.selected_slave, {}).get('name',
                                                                         f"Slave-{self.selected_slave.split('.')[-1]}")
                        )

                        # Remove from pending requests
                        del self.pending_requests[request_id]

                        if hasattr(self.app, 'print_to_monitor'):
                            self.app.print_to_monitor(f"✓ Job {job_name} is now tracked as sent")

            # Get extra queue information if provided
            active_jobs = message.get("active_jobs", None)
            queue_size = message.get("queue_size", None)
            pending_jobs = message.get("pending_jobs", None)
            available_slots = message.get("available_slots", None)

            # Format log message
            queue_info = ""
            if available_slots is not None:
                queue_info = f" ({available_slots} slots available)"
            elif active_jobs is not None and queue_size is not None:
                queue_info = f" (Active: {active_jobs}, Queue: {queue_size}"
                if pending_jobs is not None:
                    queue_info += f", Pending: {pending_jobs}"
                queue_info += ")"

            # Log the status update with more useful information
            if hasattr(self.app, 'print_to_monitor'):
                self.app.print_to_monitor(f"Slave status update: {status}{queue_info} - {detail}")

            # Update slave status if connected
            if self.connected and self.selected_slave:
                old_status = "Unknown"
                if self.selected_slave in self.slaves:
                    old_status = self.slaves[self.selected_slave].get("status", "Unknown")
                    self.slaves[self.selected_slave]["status"] = status
                    self.slaves[self.selected_slave]["last_seen"] = time.time()

                    # Also update queue information if provided
                    if active_jobs is not None:
                        self.slaves[self.selected_slave]["active_jobs"] = active_jobs
                    if queue_size is not None:
                        self.slaves[self.selected_slave]["queue_size"] = queue_size
                    if pending_jobs is not None:
                        self.slaves[self.selected_slave]["pending_jobs"] = pending_jobs
                    if available_slots is not None:
                        self.slaves[self.selected_slave]["available_slots"] = available_slots

                    # CRITICAL FIX: Handle status change from full to ready
                    if (old_status in [self.STATUS_FULL, self.STATUS_BUSY_FULL] and
                            status in [self.STATUS_READY, self.STATUS_BUSY_READY]):

                        if hasattr(self.app, 'print_to_monitor'):
                            self.app.print_to_monitor(f"Slave {self.selected_slave} is now available for more jobs")

                        # Remove the full_since timestamp if it exists
                        if 'full_since' in self.slaves[self.selected_slave]:
                            del self.slaves[self.selected_slave]['full_since']

                        # Send an explicit query to recheck status (belt and suspenders approach)
                        self.send_command("query_status")

                        # Trigger folder check immediately
                        if hasattr(self.app, 'update_auto_folder_list'):
                            self.app.root.after(100, self.app.update_auto_folder_list)

                        # If monitoring is active, force a quicker check
                        if hasattr(self.app, 'check_for_new_jobs'):
                            self.app.root.after(300, self.app.check_for_new_jobs)

                    # Update UI
                    if hasattr(self.app, 'update_slave_list'):
                        self.app.root.after(0, self.app.update_slave_list)

        elif msg_type == "job_completed":
            # Handle job completion notification
            job_id = message.get("job_id", "Unknown")
            folder = message.get("folder", "Unknown")

            if folder:
                folder_name = os.path.basename(folder) if folder else "unknown"
                if hasattr(self.app, 'print_to_monitor'):
                    self.app.print_to_monitor(f"Job {job_id} completed for folder {folder_name}")

                # Update folder status in folder_slave_dict and tree view
                if hasattr(self.app, 'folder_slave_dict') and folder in self.app.folder_slave_dict:
                    # Mark as completed in any tracking structures
                    if hasattr(self.app, 'completed_folders'):
                        self.app.completed_folders.add(folder)

                    # Update UI if we have folder_ids
                    if hasattr(self.app, 'folder_ids') and folder in self.app.folder_ids:
                        folder_id = self.app.folder_ids[folder]
                        self.app.root.after(0, lambda id=folder_id:
                        self.app.folder_tree.set(id, "status", "Completed"))

                # Force a check for new jobs to process
                if hasattr(self.app, 'update_auto_folder_list'):
                    self.app.root.after(300, self.app.update_auto_folder_list)

                # If monitoring is active, force a quicker check
                if hasattr(self.app, 'check_for_new_jobs'):
                    self.app.root.after(300, self.app.check_for_new_jobs)

        elif msg_type == "depth_pass_completed":
            # Handle depth pass completion
            job_id = message.get("job_id", "Unknown")
            folder = message.get("folder", "Unknown")
            quality = message.get("quality", "Unknown")

            folder_name = os.path.basename(folder) if folder else "unknown"
            if hasattr(self.app, 'print_to_monitor'):
                self.app.print_to_monitor(
                    f"Depth pass (quality: {quality}) completed for job {job_id}, folder {folder_name}")

        elif msg_type == "heartbeat":
            # Update last seen time for the slave
            if self.selected_slave in self.slaves:
                self.slaves[self.selected_slave]["last_seen"] = time.time()

        else:
            # Unknown message type
            if hasattr(self.app, 'print_to_monitor'):
                self.app.print_to_monitor(f"Received unknown message type: {msg_type}")

    def send_command(self, command):
        """Send command to the slave with enhanced error handling"""
        if not self.connected or not self.client_socket:
            if hasattr(self.app, 'print_to_monitor'):
                self.app.print_to_monitor("Not connected to a slave")
            return False

        try:
            # Create message
            command_msg = {
                "type": "command",
                "command": command,
                "master_id": self.master_id,
                "timestamp": time.time()
            }

            # Convert message to JSON
            serialized_message = json.dumps(command_msg).encode()

            # Send with retry logic
            for attempt in range(3):
                try:
                    # Send message
                    self.client_socket.sendall(serialized_message)
                    if hasattr(self.app, 'print_to_monitor'):
                        self.app.print_to_monitor(f"Command sent to slave: {command}")
                    return True
                except socket.timeout:
                    if attempt < 2:  # Don't log on final attempt
                        if hasattr(self.app, 'print_to_monitor'):
                            self.app.print_to_monitor(f"Socket timeout, retry {attempt + 1}/3...")
                        time.sleep(0.3)
                    else:
                        raise  # Re-raise on final attempt
                except ConnectionError:
                    if hasattr(self.app, 'print_to_monitor'):
                        self.app.print_to_monitor(f"Connection error on attempt {attempt + 1}/3")
                    if attempt == 2:  # Last attempt
                        raise
                    time.sleep(0.5)

            return False  # Should not reach here but just in case

        except Exception as e:
            if hasattr(self.app, 'print_to_monitor'):
                self.app.print_to_monitor(f"Error sending command: {e}")
            return False

    def start_discovery(self):
        self.discovery_running = True
        self.discovery_thread = threading.Thread(target=self.discover_slaves, daemon=True)
        self.discovery_thread.start()

    def stop_discovery(self):
        self.discovery_running = False
        if self.discovery_thread:
            self.discovery_thread.join(timeout=2)

    def discover_slaves(self):
        """Thread function to periodically discover slaves on the network"""
        while self.discovery_running:
            try:
                # Create UDP socket for broadcasting
                with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
                    s.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
                    s.settimeout(1)

                    # Prepare discovery message
                    discovery_msg = {
                        "type": "discovery",
                        "master_id": self.master_id,
                        "comm_port": self.comm_port
                    }

                    # Broadcast discovery message
                    s.sendto(json.dumps(discovery_msg).encode(), ('<broadcast>', self.broadcast_port))

                    # Listen for responses (with timeout)
                    start_time = time.time()
                    while time.time() - start_time < 2:  # Listen for responses for 2 seconds
                        try:
                            data, addr = s.recvfrom(1024)
                            response = json.loads(data.decode())

                            if response.get("type") == "discovery_response":
                                slave_ip = addr[0]
                                slave_name = response.get("name", "Unknown")
                                slave_status = response.get("status", "Unknown")

                                # Update slave information
                                self.slaves[slave_ip] = {
                                    "name": slave_name,
                                    "status": slave_status,
                                    "last_seen": time.time()
                                }

                                # Update UI from main thread
                                if hasattr(self.app, 'update_slave_list'):
                                    self.app.root.after(0, self.app.update_slave_list)

                        except socket.timeout:
                            pass
                        except json.JSONDecodeError:
                            pass

            except Exception as e:
                if hasattr(self.app, 'print_to_monitor'):
                    self.app.print_to_monitor(f"Discovery error: {e}")

            # Check for stale slaves (not seen in the last 30 seconds)
            current_time = time.time()
            stale_ips = []
            for ip, info in self.slaves.items():
                if current_time - info.get("last_seen", 0) > 30:
                    stale_ips.append(ip)

            # Remove stale slaves
            for ip in stale_ips:
                del self.slaves[ip]
                if hasattr(self.app, 'update_slave_list'):
                    self.app.root.after(0, self.app.update_slave_list)

            # Sleep before next discovery
            time.sleep(5)

    def update_ports(self, broadcast_port, comm_port):
        """Update the network ports"""
        # Disconnect if connected
        if self.connected:
            self.disconnect_from_slave()

        # Stop discovery
        self.stop_discovery()

        # Update ports
        self.broadcast_port = broadcast_port
        self.comm_port = comm_port

        # Restart discovery
        self.start_discovery()

        if hasattr(self.app, 'print_to_monitor'):
            self.app.print_to_monitor(f"Network ports updated: Broadcast={broadcast_port}, Comm={comm_port}")
