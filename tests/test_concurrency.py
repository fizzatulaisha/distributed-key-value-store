
import socket
import json
import threading


results = []


def test_client(client_number):

    try:
        client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)

        client.connect(("127.0.0.1", 8001))

        file = client.makefile("r")

        key = "student" + str(client_number)
        value = "Haiqa" + str(client_number)

        # SET request
        request = {
            "request_id": str(client_number),
            "operation": "SET",
            "key": key,
            "value": value
        }

        client.sendall((json.dumps(request) + "\n").encode())

        set_response = json.loads(file.readline())

        # GET request
        request = {
            "request_id": str(client_number),
            "operation": "GET",
            "key": key
        }

        client.sendall((json.dumps(request) + "\n").encode())

        get_response = json.loads(file.readline())

        if (set_response["status"] == "success"
                and get_response["value"] == value):

            results.append(True)
            print("Client", client_number, "PASSED")

        else:
            results.append(False)
            print("Client", client_number, "FAILED")

        file.close()
        client.close()

    except Exception as e:
        results.append(False)
        print("Client", client_number, "Error:", e)


def main():

    threads = []

    # Create 10 clients
    for i in range(1, 11):

        t = threading.Thread(target=test_client, args=(i,))
        threads.append(t)

    # Start all clients
    for t in threads:
        t.start()

    # Wait for all clients
    for t in threads:
        t.join()

    print("\nTotal clients:", len(results))
    print("Successful clients:", results.count(True))
    print("Failed clients:", results.count(False))


if __name__ == "__main__":
    main()
