
import json


MAX_MESSAGE_SIZE = 1024 * 1024  # 1 MB


def send_message(sock, message):
    """
    Convert a Python dictionary into JSON
    and send it through a TCP socket.
    """

    if not isinstance(message, dict):
        raise ValueError("Message must be a dictionary")

    json_data = json.dumps(message)
    encoded_data = json_data.encode("utf-8")

    if len(encoded_data) > MAX_MESSAGE_SIZE:
        raise ValueError("Message is too large")

    sock.sendall(encoded_data + b"\n")


def receive_message(sock):
    """
    Receive one newline-delimited JSON message
    from a TCP socket.
    """

    received_data = bytearray()

    while True:
        chunk = sock.recv(1)

        if not chunk:
            if received_data:
                raise ConnectionError(
                    "Connection closed before message was complete"
                )

            return None

        if chunk == b"\n":
            break

        received_data.extend(chunk)

        if len(received_data) > MAX_MESSAGE_SIZE:
            raise ValueError("Message is too large")

    try:
        message = json.loads(
            received_data.decode("utf-8")
        )

    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError("Invalid JSON message") from error

    if not isinstance(message, dict):
        raise ValueError("Message must be a JSON object")

    return message


def validate_request(message):
    """
    Validate client requests before processing.
    """

    if not isinstance(message, dict):
        return False

    request_id = message.get("request_id")

    if not isinstance(request_id, str) or not request_id.strip():
        return False

    operation = message.get("operation")

    if operation not in ["SET", "GET", "DELETE"]:
        return False

    key = message.get("key")

    if not isinstance(key, str) or not key.strip():
        return False

    if operation == "SET" and "value" not in message:
        return False

    return True
