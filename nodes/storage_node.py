
import socket
import threading
import json
import sys

from nodes.storage import KeyValueStore


class StorageNode:
    def __init__(self, node_id, host, port):
        self.node_id = node_id
        self.host = host
        self.port = port
        self.store = KeyValueStore()

    def handle_client(self, conn, address):
        print("Client connected:", address)

        with conn:
            file = conn.makefile("r")

            for line in file:
                try:
                    request = json.loads(line)

                    operation = request.get("operation")
                    key = request.get("key")
                    request_id = request.get("request_id")

                    if operation == "SET":
                        value = request.get("value")
                        result = self.store.set(key, value)

                    elif operation == "GET":
                        result = self.store.get(key)

                    elif operation == "DELETE":
                        result = self.store.delete(key)

                    else:
                        result = {
                            "status": "error",
                            "message": "Invalid operation"
                        }

                    response = {
                        "request_id": request_id,
                        "status": result["status"],
                        "message": result.get("message", ""),
                        "node_id": self.node_id
                    }

                    if "value" in result:
                        response["value"] = result["value"]

                    conn.sendall(
                        (json.dumps(response) + "\n").encode()
                    )

                except json.JSONDecodeError:
                    response = {
                        "status": "error",
                        "message": "Invalid JSON",
                        "node_id": self.node_id
                    }

                    conn.sendall(
                        (json.dumps(response) + "\n").encode()
                    )

        print("Client disconnected:", address)

    def start(self):
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)

        server.setsockopt(
            socket.SOL_SOCKET,
            socket.SO_REUSEADDR,
            1
        )

        server.bind((self.host, self.port))
        server.listen()

        print(self.node_id, "started on port", self.port)

        while True:
            conn, address = server.accept()

            client_thread = threading.Thread(
                target=self.handle_client,
                args=(conn, address)
            )

            client_thread.start()


if __name__ == "__main__":
    node_id = sys.argv[1] if len(sys.argv) > 1 else "node1"
    port = int(sys.argv[2]) if len(sys.argv) > 2 else 8001

    node = StorageNode(node_id, "127.0.0.1", port)
    node.start()
