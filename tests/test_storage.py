
import unittest
from nodes.storage import KeyValueStore


class TestKeyValueStore(unittest.TestCase):

    def setUp(self):
        self.store = KeyValueStore()

    def test_set(self):
        result = self.store.set("name", "Haiqa")
        self.assertEqual(result["status"], "success")

    def test_get(self):
        self.store.set("name", "Haiqa")
        result = self.store.get("name")
        self.assertEqual(result["value"], "Haiqa")

    def test_get_missing_key(self):
        result = self.store.get("age")
        self.assertEqual(result["status"], "error")

    def test_delete(self):
        self.store.set("name", "Haiqa")
        result = self.store.delete("name")
        self.assertEqual(result["status"], "success")

    def test_delete_missing_key(self):
        result = self.store.delete("age")
        self.assertEqual(result["status"], "error")


if __name__ == "__main__":
    unittest.main()
