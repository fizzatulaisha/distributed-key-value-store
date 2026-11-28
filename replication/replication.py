
import socket
from concurrent.futures import ThreadPoolExecutor, as_completed

from common.config import HOST, NODE_PORTS, SOCKET_TIMEOUT
from common.protocol import send_message, receive_message
from replication.failure_handler import FailureHandler


class ReplicationManager:

    def __init__(self, failure_handler=None):
        self.host = HOST
        self.node_ports = NODE_PORTS
        self.failure_handler = failure_handler or FailureHandler()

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

    def replicate_write(self, request):
        operation = request.get("operation")

        if operation not in ("SET", "DELETE"):
            raise ValueError("Only SET and DELETE can be replicated")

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
                            "error": response.get(
                                "message",
                                "Node rejected the operation"
                            )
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
            "status": "partial_failure" if successful_nodes else "error",
            "message": f"{operation} did not complete on all storage nodes",
            "successful_nodes": successful_nodes,
            "failed_nodes": failed_nodes
        }

    def read(self, request):
        missing_nodes = []
        failed_nodes = []

        for node_id in self.node_ports:
            try:
                response = self.send_to_node(node_id, request)
                self.failure_handler.record_success(node_id)

                if response.get("status") == "success":
                    return response

                if response.get("message") == "Key not found":
                    missing_nodes.append(node_id)
                else:
                    failed_nodes.append({
                        "node_id": node_id,
                        "error": response.get("message", "Read failed")
                    })

            except Exception as error:
                self.failure_handler.record_failure(node_id, error)

                failed_nodes.append({
                    "node_id": node_id,
                    "error": str(error)
                })

        if len(missing_nodes) == len(self.node_ports):
            return {
                "request_id": request["request_id"],
                "status": "error",
                "message": "Key not found"
            }

        return {
            "request_id": request["request_id"],
            "status": "error",
            "message": (
                "Unable to retrieve a confirmed value from "
                "the available storage nodes"
            ),
            "failed_nodes": failed_nodes
        }

    def get_cluster_status(self, request):
        node_statuses = []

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

                    node_statuses.append({
                        "node_id": node_id,
                        "status": "available",
                        "message": response.get("message", "")
                    })

                except Exception as error:
                    self.failure_handler.record_failure(
                        node_id,
                        error
                    )

                    node_statuses.append({
                        "node_id": node_id,
                        "status": "unavailable",
                        "message": str(error)
                    })

        available = sum(
            1 for node in node_statuses
            if node["status"] == "available"
        )

        return {
            "request_id": request["request_id"],
            "status": "success" if available == len(self.node_ports) else "partial_failure",
            "message": f"{available}/{len(self.node_ports)} storage nodes available",
            "nodes": sorted(
                node_statuses,
                key=lambda node: node["node_id"]
            )
        }
