
import json

MAX_MESSAGE_SIZE = 1024 * 1024


def send_message(sock, message):
    if not isinstance(message, dict):
        raise ValueError("Message must be a dictionary")

    encoded_data = json.dumps(message).encode("utf-8")

    if len(encoded_data) > MAX_MESSAGE_SIZE:
        raise ValueError("Message is too large")

    sock.sendall(encoded_data + b"\n")


def receive_message(sock):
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
        message = json.loads(received_data.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError("Invalid JSON message") from error

    if not isinstance(message, dict):
        raise ValueError("Message must be a JSON object")

    return message


def validate_request(message):
    if not isinstance(message, dict):
        return False

    request_id = message.get("request_id")

    if not isinstance(request_id, str) or not request_id.strip():
        return False

    operation = message.get("operation")

    allowed_operations = {
        "SET", "GET", "DELETE",
        "STATUS", "SNAPSHOT", "RESTORE"
    }

    if operation not in allowed_operations:
        return False

    if operation in ("STATUS", "SNAPSHOT"):
        return True

    if operation == "RESTORE":
        return isinstance(message.get("data"), dict)

    key = message.get("key")

    if not isinstance(key, str) or not key.strip():
        return False

    if operation == "SET" and "value" not in message:
        return False

    if operation in ("SET", "DELETE") and "version" in message:
        version = message["version"]

        if (
            not isinstance(version, int)
            or isinstance(version, bool)
            or version < 1
        ):
            return False

    return True
