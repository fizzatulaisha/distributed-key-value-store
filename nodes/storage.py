
import threading


class KeyValueStore:
    def __init__(self):
        self.data = {}
        self.lock = threading.Lock()

    def set(self, key, value):
        with self.lock:
            self.data[key] = value

            return {
                "status": "success",
                "message": "Key stored successfully"
            }

    def get(self, key):
        with self.lock:
            if key in self.data:
                return {
                "status": "success",
                "message": "Key retrieved successfully",
                "value": self.data[key]
            }

        return {
            "status": "error",
            "message": "Key not found"
        }

    def delete(self, key):
        with self.lock:
            if key in self.data:
                del self.data[key]

                return {
                    "status": "success",
                    "message": "Key deleted successfully"
                }

            return {
                "status": "error",
                "message": "Key not found"
            }
