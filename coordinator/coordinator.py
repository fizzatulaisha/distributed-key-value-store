
import socket
import threading

from common.config import HOST, COORDINATOR_PORT
from common.protocol import (
    send_message,
    receive_message,
    validate_request
)
from replication.replication import ReplicationManager
from replication.failure_handler import FailureHandler


class Coordinator:

    def __init__(self):
        self.host = HOST
        self.port = COORDINATOR_PORT

        self.failure_handler = FailureHandler()

        self.replication_manager = ReplicationManager(
            failure_handler=self.failure_handler
        )

        self.write_lock = threading.Lock()

    def process_request(self, request):
        operation = request["operation"]

        if operation in ("SET", "DELETE"):
            with self.write_lock:
                return self.handle_write(request)

        if operation == "GET":
            return self.handle_read(request)

        if operation == "STATUS":
            return self.replication_manager.get_cluster_status(request)

        return {
            "request_id": request.get("request_id"),
            "status": "error",
            "message": "Unsupported operation"
        }

    def handle_write(self, request):
        return self.replication_manager.replicate_write(request)

    def handle_read(self, request):
        return self.replication_manager.read(request)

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
                        "message": str(error)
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
                        "message": "Invalid request"
                    }

                else:
                    try:
                        response = self.process_request(request)

                    except Exception as error:
                        print("Coordinator error:", error)

                        response = {
                            "request_id": request["request_id"],
                            "status": "error",
                            "message": "Internal coordinator error"
                        }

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
            f"Coordinator started on {self.host}:{self.port}"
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
            print("\nCoordinator shutting down...")

        finally:
            server.close()


if __name__ == "__main__":
    coordinator = Coordinator()
    coordinator.start()
