
import socket
import json


def main():

    client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)

    client.connect(("127.0.0.1", 8001))

    file = client.makefile("r")

    # SET request
    request = {
        "request_id": "1",
        "operation": "SET",
        "key": "name",
        "value": "Haiqa"
    }

    client.sendall((json.dumps(request) + "\n").encode())
    print("SET Response:", file.readline())

    # GET request
    request = {
        "request_id": "2",
        "operation": "GET",
        "key": "name"
    }

    client.sendall((json.dumps(request) + "\n").encode())
    print("GET Response:", file.readline())

    # DELETE request
    request = {
        "request_id": "3",
        "operation": "DELETE",
        "key": "name"
    }

    client.sendall((json.dumps(request) + "\n").encode())
    print("DELETE Response:", file.readline())

    client.close()


if __name__ == "__main__":
    main()
