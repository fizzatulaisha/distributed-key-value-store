
import socket
import uuid
import threading
import time
import json
import os

from concurrent.futures import ThreadPoolExecutor, as_completed

from common.config import HOST, NODE_PORTS, SOCKET_TIMEOUT
from common.protocol import send_message, receive_message
from replication.failure_handler import FailureHandler


class ReplicationManager:

    def __init__(self, failure_handler=None):
        self.host = HOST
        self.node_ports = NODE_PORTS
        self.failure_handler = failure_handler or FailureHandler()

        self.version_lock = threading.Lock()

        project_folder = os.path.dirname(
            os.path.dirname(os.path.abspath(__file__))
        )

        self.version_file = os.path.join(
            project_folder,
            "data",
            "coordinator_version.json"
        )

        self.last_version = 0

        if os.path.exists(self.version_file):
            try:
                with open(self.version_file, "r") as file:
                    saved_version = json.load(file)

                if (
                    isinstance(saved_version, int)
                    and not isinstance(saved_version, bool)
                    and saved_version >= 0
                ):
                    self.last_version = saved_version

            except (json.JSONDecodeError, OSError):
                self.last_version = 0

    def generate_version(self):
        with self.version_lock:
            current_version = time.time_ns()

            if current_version <= self.last_version:
                current_version = self.last_version + 1

            self.last_version = current_version

            os.makedirs(
                os.path.dirname(self.version_file),
                exist_ok=True
            )

            temp_file = self.version_file + ".tmp"

            with open(temp_file, "w") as file:
                json.dump(self.last_version, file)

            os.replace(temp_file, self.version_file)

            return current_version

    def create_internal_request(self, operation, **kwargs):
        request = {
            "request_id": str(uuid.uuid4()),
            "operation": operation
        }

        request.update(kwargs)
        return request

    def send_to_node(self, node_id, request):
        if node_id not in self.node_ports:
            raise ValueError(f"Unknown storage node: {node_id}")

        port = self.node_ports[node_id]

        with socket.create_connection(
            (self.host, port),
            timeout=SOCKET_TIMEOUT
        ) as sock:

            sock.settimeout(SOCKET_TIMEOUT)

            send_message(sock, request)
            response = receive_message(sock)

            if response is None:
                raise ConnectionError(
                    f"{node_id} disconnected without responding"
                )

            if response.get("request_id") != request.get("request_id"):
                raise ValueError("Mismatched request ID")

            if response.get("node_id") != node_id:
                raise ValueError("Unexpected node response")

            return response

    # -------------------------------------------------
    # WRITE REPLICATION
    # -------------------------------------------------

    def replicate_write(self, request):
        operation = request.get("operation")

        if operation not in ("SET", "DELETE"):
            raise ValueError("Invalid write operation")

        version = self.generate_version()

        request = request.copy()
        request["version"] = version

        successful_nodes = []
        failed_nodes = []

        with ThreadPoolExecutor(
            max_workers=len(self.node_ports)
        ) as executor:

            futures = {
                executor.submit(
                    self.send_to_node,
                    node_id,
                    request
                ): node_id
                for node_id in self.node_ports
            }

            for future in as_completed(futures):
                node_id = futures[future]

                try:
                    response = future.result()

                    if response.get("status") == "success":
                        self.failure_handler.record_success(node_id)
                        successful_nodes.append(node_id)

                    else:
                        self.failure_handler.record_failure(
                            node_id,
                            response.get("message")
                        )

                        failed_nodes.append({
                            "node_id": node_id,
                            "error": response.get("message")
                        })

                except Exception as error:
                    self.failure_handler.record_failure(
                        node_id,
                        error
                    )

                    failed_nodes.append({
                        "node_id": node_id,
                        "error": str(error)
                    })

        if not failed_nodes:
            return {
                "request_id": request["request_id"],
                "status": "success",
                "message": f"{operation} completed on all storage nodes",
                "version": version,
                "successful_nodes": successful_nodes,
                "failed_nodes": []
            }

        return {
            "request_id": request["request_id"],
            "status": (
                "partial_failure"
                if successful_nodes else "error"
            ),
            "message": f"{operation} did not complete on all storage nodes",
            "version": version,
            "successful_nodes": successful_nodes,
            "failed_nodes": failed_nodes
        }

    # -------------------------------------------------
    # READ + VERSION-AWARE READ REPAIR
    # -------------------------------------------------

    def read(self, request):
        node_responses = {}
        failed_nodes = []
        inconsistent_nodes = []
        repaired_nodes = []

        for node_id in self.node_ports:
            try:
                response = self.send_to_node(node_id, request)

                self.failure_handler.record_success(node_id)

                if response.get("status") == "success":
                    response["deleted"] = False
                    response["version"] = response.get("version", 1)

                    node_responses[node_id] = response

                elif response.get("message") == "Key not found":
                    response["version"] = response.get("version", 0)
                    response["deleted"] = response.get("deleted", False)

                    node_responses[node_id] = response

                else:
                    failed_nodes.append({
                        "node_id": node_id,
                        "error": response.get("message")
                    })

            except Exception as error:
                self.failure_handler.record_failure(
                    node_id,
                    error
                )

                failed_nodes.append({
                    "node_id": node_id,
                    "error": str(error)
                })

        if not node_responses:
            return {
                "request_id": request["request_id"],
                "status": "error",
                "message": "Unable to retrieve data from storage nodes",
                "failed_nodes": failed_nodes
            }

        latest_version = max(
            response["version"]
            for response in node_responses.values()
        )

        latest_nodes = []

        for node_id, response in node_responses.items():
            if response["version"] == latest_version:
                latest_nodes.append((node_id, response))

        latest_response = latest_nodes[0][1]

        for node_id, response in latest_nodes[1:]:

            if (
                response.get("deleted", False)
                != latest_response.get("deleted", False)
                or response.get("value")
                != latest_response.get("value")
            ):
                return {
                    "request_id": request["request_id"],
                    "status": "error",
                    "message": "Conflicting values found at the same version",
                    "version": latest_version,
                    "inconsistent_nodes": [
                        item[0] for item in latest_nodes
                    ],
                    "failed_nodes": failed_nodes
                }

        latest_deleted = (
            latest_response.get("deleted", False)
            or latest_response.get("status") != "success"
        )

        latest_value = latest_response.get("value")

        for node_id, response in node_responses.items():

            if response["version"] < latest_version:
                inconsistent_nodes.append(node_id)

        for node_id in inconsistent_nodes:

            if latest_deleted:
                repair_request = self.create_internal_request(
                    "DELETE",
                    key=request["key"],
                    version=latest_version
                )

            else:
                repair_request = self.create_internal_request(
                    "SET",
                    key=request["key"],
                    value=latest_value,
                    version=latest_version
                )

            try:
                repair_response = self.send_to_node(
                    node_id,
                    repair_request
                )

                if repair_response.get("status") == "success":
                    self.failure_handler.record_success(node_id)
                    repaired_nodes.append(node_id)

                else:
                    failed_nodes.append({
                        "node_id": node_id,
                        "error": repair_response.get("message")
                    })

            except Exception as error:
                self.failure_handler.record_failure(
                    node_id,
                    error
                )

                failed_nodes.append({
                    "node_id": node_id,
                    "error": str(error)
                })

        if latest_deleted:
            return {
                "request_id": request["request_id"],
                "status": "error",
                "message": "Key not found",
                "version": latest_version,
                "deleted": True,
                "repaired_nodes": repaired_nodes,
                "inconsistent_nodes": inconsistent_nodes,
                "failed_nodes": failed_nodes
            }

        return {
            "request_id": request["request_id"],
            "status": "success",
            "message": "Key retrieved successfully",
            "value": latest_value,
            "version": latest_version,
            "deleted": False,
            "repaired_nodes": repaired_nodes,
            "inconsistent_nodes": inconsistent_nodes,
            "failed_nodes": failed_nodes
        }

    # -------------------------------------------------
    # NODE RECOVERY
    # -------------------------------------------------

    def recover_node(self, target_node):
        """
        Copy a complete snapshot from a healthy node
        and restore the target node.
        """

        for source_node in self.node_ports:

            if source_node == target_node:
                continue

            print(
                f"[RECOVERY] Checking source: {source_node}"
            )

            try:
                status_request = self.create_internal_request(
                    "STATUS"
                )

                status_response = self.send_to_node(
                    source_node,
                    status_request
                )

                if status_response.get("status") != "success":
                    print(
                        f"[RECOVERY] {source_node} is not healthy"
                    )
                    continue

                self.failure_handler.record_success(source_node)

                print(
                    f"[RECOVERY] Getting snapshot from {source_node}"
                )

                snapshot_request = self.create_internal_request(
                    "SNAPSHOT"
                )

                snapshot_response = self.send_to_node(
                    source_node,
                    snapshot_request
                )

                if snapshot_response.get("status") != "success":
                    print(
                        f"[RECOVERY] Snapshot failed on "
                        f"{source_node}: "
                        f"{snapshot_response.get('message')}"
                    )
                    continue

                snapshot_data = snapshot_response.get("data")

                if not isinstance(snapshot_data, dict):
                    print("[RECOVERY] Invalid snapshot format")
                    continue

            except Exception as error:
                self.failure_handler.record_failure(
                    source_node,
                    error
                )

                print(
                    f"[RECOVERY] Source error on {source_node}: "
                    f"{type(error).__name__}: {error}"
                )
                continue

            try:
                print(
                    f"[RECOVERY] Restoring snapshot to {target_node}"
                )

                restore_request = self.create_internal_request(
                    "RESTORE",
                    data=snapshot_data
                )

                restore_response = self.send_to_node(
                    target_node,
                    restore_request
                )

                if restore_response.get("status") == "success":
                    print(
                        f"[RECOVERY] {target_node} recovered "
                        f"from {source_node}"
                    )
                    return True

                print(
                    f"[RECOVERY] RESTORE rejected by {target_node}: "
                    f"{restore_response.get('message')}"
                )

            except Exception as error:
                print(
                    f"[RECOVERY] Target restore error on "
                    f"{target_node}: "
                    f"{type(error).__name__}: {error}"
                )

        raise ConnectionError(
            f"Could not recover {target_node}: "
            "no healthy source could restore it"
        )

    # -------------------------------------------------
    # AUTOMATIC HEALTH MONITOR
    # -------------------------------------------------

    def health_check_and_recover(self):
        for node_id in self.node_ports:

            previous_status = self.failure_handler.get_node_status(
                node_id
            )

            try:
                request = self.create_internal_request("STATUS")

                response = self.send_to_node(node_id, request)

                if response.get("status") != "success":
                    raise ConnectionError("Health check failed")

                if previous_status["status"] == "unavailable":

                    print(
                        f"[RECOVERY] {node_id} is back online. "
                        "Starting synchronization..."
                    )

                    try:
                        self.recover_node(node_id)

                    except Exception as error:
                        self.failure_handler.record_failure(
                            node_id,
                            error
                        )

                        print(
                            f"[RECOVERY] Recovery failed for "
                            f"{node_id}: {error}"
                        )
                        continue

                self.failure_handler.record_success(node_id)

            except Exception as error:
                self.failure_handler.record_failure(node_id, error)

                print(
                    f"[MONITOR] {node_id} health check failed: "
                    f"{type(error).__name__}: {error}"
                )

    # -------------------------------------------------
    # CLUSTER STATUS
    # -------------------------------------------------

    def get_cluster_status(self, request):
        self.health_check_and_recover()

        statuses = self.failure_handler.get_all_statuses()

        nodes = []

        for node_id in self.node_ports:
            node_info = statuses.get(
                node_id,
                {
                    "status": "unknown",
                    "last_error": None
                }
            )

            nodes.append({
                "node_id": node_id,
                "status": node_info["status"],
                "last_error": node_info.get("last_error")
            })

        available = sum(
            1 for node in nodes
            if node["status"] == "available"
        )

        return {
            "request_id": request["request_id"],
            "status": (
                "success"
                if available == len(self.node_ports)
                else "partial_failure"
            ),
            "message": (
                f"{available}/{len(self.node_ports)} "
                "storage nodes available"
            ),
            "nodes": nodes
        }
