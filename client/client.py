
import socket
import uuid
import shlex

from common.config import (
    HOST,
    COORDINATOR_PORT,
    SOCKET_TIMEOUT
)

from common.protocol import (
    send_message,
    receive_message
)


class Client:

    def __init__(self):
        self.host = HOST
        self.port = COORDINATOR_PORT

    def send_request(self, operation, key=None, value=None):

        request = {
            "request_id": str(uuid.uuid4()),
            "operation": operation
        }

        if key is not None:
            request["key"] = key

        if operation == "SET":
            request["value"] = value

        try:
            with socket.create_connection(
                (self.host, self.port),
                timeout=SOCKET_TIMEOUT
            ) as sock:

                sock.settimeout(SOCKET_TIMEOUT)

                send_message(sock, request)

                response = receive_message(sock)

                if response is None:
                    raise ConnectionError(
                        "Coordinator disconnected without responding"
                    )

                if response.get("request_id") != request["request_id"]:
                    raise ValueError("Mismatched response request ID")

                return response

        except (OSError, ValueError, ConnectionError) as error:

            return {
                "status": "error",
                "message": f"Communication failed: {error}"
            }

    def process_command(self, command):

        try:
            parts = shlex.split(command)

        except ValueError:
            print("Invalid command syntax.")
            return

        if not parts:
            return

        operation = parts[0].upper()

        if operation in ("EXIT", "QUIT"):
            print("Exiting client...")
            return False

        if operation == "HELP":
            self.show_help()
            return

        if operation == "STATUS":

            if len(parts) != 1:
                print("Usage: STATUS")
                return

            key = None
            value = None

        elif operation == "SET":

            if len(parts) < 3:
                print('Usage: SET key "value"')
                return

            key = parts[1]
            value = " ".join(parts[2:])

        elif operation in ("GET", "DELETE"):

            if len(parts) != 2:
                print(f"Usage: {operation} key")
                return

            key = parts[1]
            value = None

        else:
            print("Unknown command. Type HELP for commands.")
            return

        response = self.send_request(
            operation,
            key,
            value
        )

        self.display_response(response)

    def display_response(self, response):

        print("\n========== SERVER RESPONSE ==========")

        print(
            "Status:",
            response.get("status", "error").upper()
        )

        print("Message:", response.get("message", ""))

        if "value" in response:
            print("Value:", response["value"])

        if "nodes" in response:
            print("\nStorage Node Status:")

            for node in response["nodes"]:
                print(
                    f"  {node['node_id']}: "
                    f"{node['status'].upper()}"
                )

                if node.get("last_error"):
                    print("    Error:", node["last_error"])

        if response.get("successful_nodes"):
            print("\nSuccessful Nodes:")

            for node in response["successful_nodes"]:
                print("  +", node)

        if response.get("failed_nodes"):
            print("\nFailed Nodes:")

            for node in response["failed_nodes"]:
                print(
                    f"  - {node.get('node_id')}: "
                    f"{node.get('error')}"
                )

        if response.get("repaired_nodes"):
            print("\nRead Repair Completed:")

            for node in response["repaired_nodes"]:
                print("  +", node)

        if response.get("inconsistent_nodes"):
            print("\nWarning: Different values found on:")

            for node in response["inconsistent_nodes"]:
                print("  -", node)

        print("=====================================\n")

    def show_help(self):

        print("""
Available Commands:

SET key value       Store a key-value pair
GET key             Retrieve a value
DELETE key          Delete a key-value pair
STATUS              Check storage node health
HELP                Display available commands
EXIT                Close the client

Examples:

SET name "Fizza tul Aisha"
GET name
DELETE name
STATUS
        """)

    def start(self):

        print("================================")
        print("   DISTRIBUTED KEY-VALUE STORE")
        print("================================")

        print("Coordinator address:")
        print(f"{self.host}:{self.port}")

        print("\nType HELP to see available commands.")
        print("Type EXIT to close the client.\n")

        while True:

            try:
                command = input("KV-Store> ")

                result = self.process_command(command)

                if result is False:
                    break

            except KeyboardInterrupt:
                print("\nClient interrupted. Exiting...")
                break

            except EOFError:
                print("\nInput ended. Exiting...")
                break


if __name__ == "__main__":
    client = Client()
    client.start()
