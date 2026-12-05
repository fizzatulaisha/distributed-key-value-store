
# Import required libraries
import threading
import unittest
import socket

# Import functions from the team's protocol module
from common.protocol import (
    send_message,
    receive_message,
    validate_request,
    MAX_MESSAGE_SIZE
)


# ==========================================
# TEST CLASS 1: REQUEST VALIDATION TESTS
# ==========================================

class TestRequestValidation(unittest.TestCase):

    # Test 1: Valid SET request should be accepted
    def test_valid_set_request(self):
        request = {
            "request_id": "abc123",
            "operation": "SET",
            "key": "name",
            "value": "Farwa"
        }

        self.assertTrue(validate_request(request))

    # Test 2: Valid GET request should be accepted
    def test_valid_get_request(self):
        request = {
            "request_id": "abc124",
            "operation": "GET",
            "key": "name"
        }

        self.assertTrue(validate_request(request))

    # Test 3: Valid DELETE request should be accepted
    def test_valid_delete_request(self):
        request = {
            "request_id": "abc125",
            "operation": "DELETE",
            "key": "name"
        }

        self.assertTrue(validate_request(request))

    # Test 4: Invalid operation should be rejected
    def test_invalid_operation(self):
        request = {
            "request_id": "abc126",
            "operation": "INVALID",
            "key": "name",
            "value": "Farwa"
        }

        self.assertFalse(validate_request(request))

    # Test 5: Missing request ID should be rejected
    def test_missing_request_id(self):
        request = {
            "operation": "GET",
            "key": "name"
        }

        self.assertFalse(validate_request(request))

    # Test 6: Empty request ID should be rejected
    def test_empty_request_id(self):
        request = {
            "request_id": "",
            "operation": "GET",
            "key": "name"
        }

        self.assertFalse(validate_request(request))

    # Test 7: Missing key should be rejected
    def test_missing_key(self):
        request = {
            "request_id": "abc127",
            "operation": "GET"
        }

        self.assertFalse(validate_request(request))

    # Test 8: Empty key should be rejected
    def test_empty_key(self):
        request = {
            "request_id": "abc128",
            "operation": "GET",
            "key": ""
        }

        self.assertFalse(validate_request(request))

    # Test 9: Non-string key should be rejected
    def test_non_string_key(self):
        request = {
            "request_id": "abc129",
            "operation": "GET",
            "key": 123
        }

        self.assertFalse(validate_request(request))

    # Test 10: SET request without value should be rejected
    def test_set_without_value(self):
        request = {
            "request_id": "abc130",
            "operation": "SET",
            "key": "name"
        }

        self.assertFalse(validate_request(request))

    # Test 11: Non-dictionary request should be rejected
    def test_non_dictionary_request(self):
        request = ["SET", "name", "Farwa"]

        self.assertFalse(validate_request(request))


# ==========================================
# TEST CLASS 2: MESSAGE SENDING AND RECEIVING
# ==========================================

class TestMessageCommunication(unittest.TestCase):

    # Test 12: Sent message should be received correctly
    def test_send_and_receive_message(self):
        sender, receiver = socket.socketpair()

        try:
            message = {
                "request_id": "abc123",
                "operation": "SET",
                "key": "name",
                "value": "Farwa"
            }

            send_message(sender, message)
            result = receive_message(receiver)

            self.assertEqual(result, message)

        finally:
            sender.close()
            receiver.close()

    # Test 13: Invalid JSON should raise a ValueError
    def test_invalid_json_message(self):
        sender, receiver = socket.socketpair()

        try:
            sender.sendall(b"{invalid json}\n")

            with self.assertRaises(ValueError):
                receive_message(receiver)

        finally:
            sender.close()
            receiver.close()

    # Test 14: JSON that is not an object should be rejected
    def test_non_dictionary_json_message(self):
        sender, receiver = socket.socketpair()

        try:
            sender.sendall(b'["SET", "name"]\n')

            with self.assertRaises(ValueError):
                receive_message(receiver)

        finally:
            sender.close()
            receiver.close()

    # Test 15: Incomplete message should raise ConnectionError
    def test_incomplete_message(self):
        sender, receiver = socket.socketpair()

        try:
            sender.sendall(b'{"request_id": "abc123"}')
            sender.shutdown(socket.SHUT_WR)

            with self.assertRaises(ConnectionError):
                receive_message(receiver)

        finally:
            sender.close()
            receiver.close()

    # Test 16: Closed connection without data should return None
    def test_connection_closed_without_message(self):
        sender, receiver = socket.socketpair()

        try:
            sender.shutdown(socket.SHUT_WR)

            result = receive_message(receiver)

            self.assertIsNone(result)

        finally:
            sender.close()
            receiver.close()


# ==========================================
# TEST CLASS 3: MESSAGE SIZE LIMIT
# ==========================================

class TestMessageSize(unittest.TestCase):

    def test_message_too_large(self):

        sender, receiver = socket.socketpair()

        errors = []

        def read_message():
            try:
                receive_message(receiver)
            except Exception as error:
                errors.append(error)

        try:
            receiver_thread = threading.Thread(
                target=read_message
            )

            receiver_thread.start()

            large_message = (
                b"a" * (MAX_MESSAGE_SIZE + 1)
                + b"\n"
            )

            sender.sendall(large_message)

            receiver_thread.join(timeout=5)

            self.assertFalse(
                receiver_thread.is_alive(),
                "Receiver thread timed out"
            )

            self.assertEqual(len(errors), 1)

            self.assertIsInstance(
                errors[0],
                ValueError
            )

        finally:
            sender.close()
            receiver.close()


# Run all test cases
if __name__ == "__main__":
    unittest.main()
