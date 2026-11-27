
import socket
import threading

from common.config import (
    HOST,
    COORDINATOR_PORT,
    NODE_PORTS,
    SOCKET_TIMEOUT
)

from common.protocol import (
    send_message,
    receive_message,
    validate_request
)


class Coordinator:

    def __init__(self):
        self.host = HOST
        self.port = COORDINATOR_PORT
        self.node_ports = NODE_PORTS

        # Ensures that write operations are processed one at a time.
        self.write_lock = threading.Lock()

    def send_to_node(self, node_id, request):
        """
        Connect to a storage node, send a request
        and receive its response.
        """

        if node_id not in self.node_ports:
            raise ValueError("Unknown storage node")

        node_port = self.node_ports[node_id]

        with socket.create_connection(
            (self.host, node_port),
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
                raise ValueError("Unexpected storage node response")

            return response

    def process_request(self, request):
        """
        Process SET, GET and DELETE requests.
        """

        operation = request["operation"]

        if operation == "SET":
            with self.write_lock:
                return self.handle_write(request)

        elif operation == "GET":
            return self.handle_read(request)

        elif operation == "DELETE":
            with self.write_lock:
                return self.handle_write(request)

    def handle_write(self, request):
        """
        Send write operations to all storage nodes.

        A write succeeds only if all configured nodes
        acknowledge the operation.
        """

        responses = []

        for node_id in self.node_ports:

            try:
                response = self.send_to_node(
                    node_id,
                    request
                )

                if response.get("status") != "success":
                    return {
                        "request_id": request["request_id"],
                        "status": "error",
                        "message": (
                            f"{node_id} rejected the write: "
                            f"{response.get('message', 'Unknown error')}"
                        )
                    }

                responses.append(response)

            except (OSError, ValueError, ConnectionError) as error:

                return {
                    "request_id": request["request_id"],
                    "status": "error",
                    "message": (
                        f"Write failed because {node_id} "
                        f"did not respond: {error}"
                    )
                }

        return {
            "request_id": request["request_id"],
            "status": "success",
            "message": (
                "Operation completed successfully "
                "on all storage nodes"
            )
        }

    def handle_read(self, request):
        """
        Read data from the first available storage node.
        """

        for node_id in self.node_ports:

            try:
                response = self.send_to_node(
                    node_id,
                    request
                )

                return {
                    "request_id": request["request_id"],
                    "status": response["status"],
                    "message": response.get("message", ""),
                    **(
                        {"value": response["value"]}
                        if "value" in response else {}
                    )
                }

            except (OSError, ValueError, ConnectionError):
                continue

        return {
            "request_id": request["request_id"],
            "status": "error",
            "message": "No storage nodes are available"
        }

    def handle_client(self, conn, address):
        """
        Handle requests from connected clients.
        """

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

                        print("Request processing error:", error)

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
        """
        Start the Coordinator TCP server.
        """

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
