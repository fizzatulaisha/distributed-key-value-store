
import threading


class FailureHandler:

    def __init__(self):
        self.node_status = {}
        self.node_errors = {}
        self.lock = threading.Lock()

    def record_success(self, node_id):
        with self.lock:
            self.node_status[node_id] = "available"
            self.node_errors.pop(node_id, None)

    def record_failure(self, node_id, error):
        with self.lock:
            self.node_status[node_id] = "unavailable"
            self.node_errors[node_id] = str(error)

    def get_node_status(self, node_id):
        with self.lock:
            return {
                "node_id": node_id,
                "status": self.node_status.get(
                    node_id,
                    "unknown"
                ),
                "last_error": self.node_errors.get(node_id)
            }

    def get_all_statuses(self):
        with self.lock:
            return {
                node_id: {
                    "status": status,
                    "last_error": self.node_errors.get(node_id)
                }
                for node_id, status in self.node_status.items()
            }
