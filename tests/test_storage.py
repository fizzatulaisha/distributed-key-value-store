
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

    def test_delete_missing_key(self):
        result = self.store.delete("age")

        self.assertEqual(result["status"], "success")
        self.assertIn("age", self.store.tombstones)

        get_result = self.store.get("age")

        self.assertEqual(get_result["status"], "error")
        self.assertTrue(get_result["deleted"])

    def test_delete(self):
        self.store.set("name", "Haiqa")
        result = self.store.delete("name")
        self.assertEqual(result["status"], "success")


if __name__ == "__main__":
    unittest.main()
