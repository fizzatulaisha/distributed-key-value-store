
import socket
import json


def main():

    nodes = [
        ("node1", 8001),
        ("node2", 8002),
        ("node3", 8003)
    ]

    for node_id, port in nodes:

        client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        client.connect(("127.0.0.1", port))

        file = client.makefile("r")

        # SET request
        request = {
            "request_id": "1",
            "operation": "SET",
            "key": "student",
            "value": node_id
        }

        client.sendall((json.dumps(request) + "\n").encode())
        print(node_id, "SET:", file.readline().strip())

        # GET request
        request = {
            "request_id": "2",
            "operation": "GET",
            "key": "student"
        }

        client.sendall((json.dumps(request) + "\n").encode())
        print(node_id, "GET:", file.readline().strip())

        client.close()


if __name__ == "__main__":
    main()
