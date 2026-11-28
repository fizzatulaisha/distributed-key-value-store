
import socket
import uuid

from concurrent.futures import ThreadPoolExecutor, as_completed

from common.config import HOST, NODE_PORTS, SOCKET_TIMEOUT
from common.protocol import send_message, receive_message
from replication.failure_handler import FailureHandler


class ReplicationManager:

    def __init__(self, failure_handler=None):
        self.host = HOST
        self.node_ports = NODE_PORTS
        self.failure_handler = failure_handler or FailureHandler()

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

                    self.failure_handler.record_success(node_id)

                    if response.get("status") == "success":
                        successful_nodes.append(node_id)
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

        if not failed_nodes:
            return {
                "request_id": request["request_id"],
                "status": "success",
                "message": f"{operation} completed on all storage nodes",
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
            "successful_nodes": successful_nodes,
            "failed_nodes": failed_nodes
        }

    # -------------------------------------------------
    # READ + READ REPAIR
    # -------------------------------------------------

    def read(self, request):
        missing_nodes = []
        failed_nodes = []
        successful_response = None
        inconsistent_nodes = []

        for node_id in self.node_ports:
            try:
                response = self.send_to_node(node_id, request)

                self.failure_handler.record_success(node_id)

                if response.get("status") == "success":

                    if successful_response is None:
                        successful_response = response

                    elif response.get("value") != successful_response.get("value"):
                        inconsistent_nodes.append(node_id)

                elif response.get("message") == "Key not found":
                    missing_nodes.append(node_id)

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

        if successful_response is None:

            if len(missing_nodes) == len(self.node_ports):
                return {
                    "request_id": request["request_id"],
                    "status": "error",
                    "message": "Key not found"
                }

            return {
                "request_id": request["request_id"],
                "status": "error",
                "message": "Unable to retrieve a confirmed value",
                "failed_nodes": failed_nodes
            }

        repaired_nodes = []

        # Repair nodes where the requested key was missing.
        repair_request = self.create_internal_request(
            "SET",
            key=request["key"],
            value=successful_response["value"]
        )

        for node_id in missing_nodes:
            try:
                response = self.send_to_node(
                    node_id,
                    repair_request
                )

                if response.get("status") == "success":
                    self.failure_handler.record_success(node_id)
                    repaired_nodes.append(node_id)

            except Exception as error:
                self.failure_handler.record_failure(
                    node_id,
                    error
                )

                failed_nodes.append({
                    "node_id": node_id,
                    "error": str(error)
                })

        result = dict(successful_response)
        result["repaired_nodes"] = repaired_nodes
        result["failed_nodes"] = failed_nodes
        result["inconsistent_nodes"] = inconsistent_nodes

        return result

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

            try:
                # Confirm that the source node is alive.
                status_request = self.create_internal_request("STATUS")

                status_response = self.send_to_node(
                    source_node,
                    status_request
                )

                if status_response.get("status") != "success":
                    continue

                self.failure_handler.record_success(source_node)

                # Request a complete snapshot.
                snapshot_request = self.create_internal_request(
                    "SNAPSHOT"
                )

                snapshot_response = self.send_to_node(
                    source_node,
                    snapshot_request
                )

                if snapshot_response.get("status") != "success":
                    continue

                snapshot_data = snapshot_response.get("data")

                if not isinstance(snapshot_data, dict):
                    continue

                # Restore the recovered node.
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

            except Exception as error:
                self.failure_handler.record_failure(
                    source_node,
                    error
                )

        raise ConnectionError(
            f"Could not recover {target_node}: no healthy source available"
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

                    self.recover_node(node_id)

                self.failure_handler.record_success(node_id)

            except Exception as error:
                self.failure_handler.record_failure(
                    node_id,
                    error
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
