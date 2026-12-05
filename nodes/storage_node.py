
import socket
import threading
import sys

from nodes.storage import KeyValueStore
from common.protocol import (
    receive_message,
    send_message,
    validate_request
)


class StorageNode:

    def __init__(self, node_id, host, port):
        self.node_id = node_id
        self.host = host
        self.port = port

        self.store = KeyValueStore(
            data_file=f"data/{node_id}.json"
        )

    def handle_client(self, conn, address):
        print("Client connected:", address)

        with conn:
            while True:
                try:
                    request = receive_message(conn)

                    if request is None:
                        break

                except (ValueError, ConnectionError) as error:
                    response = {
                        "request_id": None,
                        "status": "error",
                        "message": str(error),
                        "node_id": self.node_id
                    }

                    try:
                        send_message(conn, response)
                    except OSError:
                        pass

                    break

                if not validate_request(request):
                    response = {
                        "request_id": request.get("request_id"),
                        "status": "error",
                        "message": "Invalid request",
                        "node_id": self.node_id
                    }

                    try:
                        send_message(conn, response)
                    except OSError:
                        break

                    continue

                operation = request["operation"]
                request_id = request["request_id"]

                if operation == "STATUS":
                    result = {
                        "status": "success",
                        "message": "Storage node is running"
                    }

                elif operation == "SNAPSHOT":
                    result = {
                        "status": "success",
                        "message": "Snapshot created",
                        "data": self.store.get_snapshot()
                    }

                elif operation == "RESTORE":
                    result = self.store.replace_all_data(
                        request["data"]
                    )

                elif operation == "SET":
                    result = self.store.set(
                        request["key"],
                        request["value"],
                        request.get("version")
                    )

                elif operation == "GET":
                    result = self.store.get(request["key"])

                elif operation == "DELETE":
                    result = self.store.delete(
                        request["key"],
                        request.get("version")
                    )

                else:
                    result = {
                        "status": "error",
                        "message": "Unsupported operation"
                    }

                response = {
                    "request_id": request_id,
                    "status": result["status"],
                    "message": result.get("message", ""),
                    "node_id": self.node_id
                }

                if "value" in result:
                    response["value"] = result["value"]

                if "version" in result:
                    response["version"] = result["version"]

                if "deleted" in result:
                    response["deleted"] = result["deleted"]

                if "data" in result:
                    response["data"] = result["data"]

                try:
                    send_message(conn, response)
                except OSError:
                    break

        print("Client disconnected:", address)

    def start(self):
        server = socket.socket(
            socket.AF_INET,
            socket.SOCK_STREAM
        )

        server.setsockopt(
            socket.SOL_SOCKET,
            socket.SO_REUSEADDR,
            1
        )

        server.bind((self.host, self.port))
        server.listen()

        print(
            f"{self.node_id} started on {self.host}:{self.port}"
        )

        try:
            while True:
                conn, address = server.accept()

                client_thread = threading.Thread(
                    target=self.handle_client,
                    args=(conn, address),
                    daemon=True
                )

                client_thread.start()

        except KeyboardInterrupt:
            print(f"\n{self.node_id} shutting down...")

        finally:
            server.close()


if __name__ == "__main__":
    node_id = sys.argv[1] if len(sys.argv) > 1 else "node1"
    port = int(sys.argv[2]) if len(sys.argv) > 2 else 8001

    node = StorageNode(node_id, "127.0.0.1", port)
    node.start()
