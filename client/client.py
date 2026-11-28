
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

    def send_request(self, operation, key, value=None):
        """
        Create a request and communicate with Coordinator.
        """

        request = {
            "request_id": str(uuid.uuid4()),
            "operation": operation,
            "key": key
        }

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
        """
        Interpret user commands and send requests.
        """

        try:
            parts = shlex.split(command)
        except ValueError:
            print("Invalid command syntax.")
            return

        if not parts:
            return

        operation = parts[0].upper()

        if operation in ["EXIT", "QUIT"]:
            print("Exiting client...")
            return False

        if operation == "HELP":
            self.show_help()
            return

        if operation == "SET":

            if len(parts) < 3:
                print('Usage: SET key "value"')
                return

            key = parts[1]
            value = " ".join(parts[2:])

        elif operation in ["GET", "DELETE"]:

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
        """
        Display Coordinator's response, including replication details.
        """

        print("\n========== SERVER RESPONSE ==========")

        status = response.get("status", "error")
        print("Status:", status.upper())
        print("Message:", response.get("message", ""))

        if "value" in response:
            print("Value:", response["value"])

        successful_nodes = response.get("successful_nodes", [])

        if successful_nodes:
            print("\nSuccessful Storage Nodes:")
            for node in successful_nodes:
                print(f"  + {node}")

        failed_nodes = response.get("failed_nodes", [])

        if failed_nodes:
            print("\nFailed Storage Nodes:")
            for node in failed_nodes:
                if isinstance(node, dict):
                    print(
                        f"  - {node.get('node_id')}: "
                        f"{node.get('error')}"
                    )
                else:
                    print(f"  - {node}")

        print("=====================================\n")

    def show_help(self):
        """
        Display available commands.
        """

        print("""
Available Commands:

SET key value       Store a key-value pair
GET key             Retrieve a value
DELETE key          Delete a key-value pair
HELP                Display available commands
EXIT                Close the client

Examples:

SET name "Fizza tul Aisha"
GET name
DELETE name
        """)

    def start(self):
        """
        Start the interactive command-line client.
        """

        print("================================")
        print("   DISTRIBUTED KEY-VALUE STORE")
        print("================================")

        print("Connected coordinator address:")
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
