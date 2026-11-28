
import threading
import json
import os


class KeyValueStore:

    def __init__(self, data_file=None):
        self.data = {}
        self.versions = {}
        self.tombstones = {}
        self.lock = threading.Lock()
        self.data_file = data_file

        if self.data_file is not None:
            if os.path.exists(self.data_file):
                with open(self.data_file, "r") as file:
                    saved_data = json.load(file)

                if (
                    isinstance(saved_data, dict)
                    and "data" in saved_data
                    and "versions" in saved_data
                ):
                    if not self.is_valid_snapshot(saved_data):
                        raise ValueError("Invalid saved storage data")

                    self.data = saved_data["data"].copy()
                    self.versions = saved_data["versions"].copy()
                    self.tombstones = saved_data.get(
                        "tombstones", {}
                    ).copy()

                else:
                    if not isinstance(saved_data, dict):
                        raise ValueError("Invalid saved storage data")

                    self.data = saved_data.copy()

                    for key in self.data:
                        self.versions[key] = 1

    def is_valid_snapshot(self, snapshot):

        if not isinstance(snapshot, dict):
            return False

        data = snapshot.get("data")
        versions = snapshot.get("versions")
        tombstones = snapshot.get("tombstones", {})

        if (
            not isinstance(data, dict)
            or not isinstance(versions, dict)
            or not isinstance(tombstones, dict)
        ):
            return False

        all_keys = set(data) | set(tombstones)

        if set(versions) != all_keys:
            return False

        for key in all_keys:

            if not isinstance(key, str) or not key.strip():
                return False

            version = versions.get(key)

            if (
                not isinstance(version, int)
                or isinstance(version, bool)
                or version < 1
            ):
                return False

        for key in tombstones:

            if key in data:
                return False

            if tombstones[key] != versions[key]:
                return False

            if (
                not isinstance(tombstones[key], int)
                or isinstance(tombstones[key], bool)
                or tombstones[key] < 1
            ):
                return False

        return True

    def save_data(self):

        if self.data_file is not None:

            folder = os.path.dirname(self.data_file)

            if folder:
                os.makedirs(folder, exist_ok=True)

            saved_data = {
                "data": self.data,
                "versions": self.versions,
                "tombstones": self.tombstones
            }

            temp_file = self.data_file + ".tmp"

            with open(temp_file, "w") as file:
                json.dump(saved_data, file)

            os.replace(temp_file, self.data_file)

    def set(self, key, value, version=None):

        with self.lock:

            if version is None:
                version = self.versions.get(key, 0) + 1

            if (
                not isinstance(version, int)
                or isinstance(version, bool)
                or version < 1
            ):
                return {
                    "status": "error",
                    "message": "Invalid version number"
                }

            current_version = self.versions.get(key, 0)

            if version < current_version:
                return {
                    "status": "success",
                    "message": "Older version ignored",
                    "version": current_version
                }

            if version == current_version:

                if key in self.tombstones:
                    return {
                        "status": "error",
                        "message": "Version conflict: key is already deleted",
                        "version": current_version
                    }

                if key in self.data and self.data[key] == value:
                    return {
                        "status": "success",
                        "message": "Same SET operation already applied",
                        "version": current_version
                    }

                return {
                    "status": "error",
                    "message": "Version conflict: different value at same version",
                    "version": current_version
                }

            self.data[key] = value
            self.versions[key] = version
            self.tombstones.pop(key, None)

            self.save_data()

            return {
                "status": "success",
                "message": "Key stored successfully",
                "version": version
            }

    def get(self, key):

        with self.lock:

            if key in self.data:
                return {
                    "status": "success",
                    "message": "Key retrieved successfully",
                    "value": self.data[key],
                    "version": self.versions.get(key, 1),
                    "deleted": False
                }

            return {
                "status": "error",
                "message": "Key not found",
                "version": self.tombstones.get(
                    key,
                    self.versions.get(key, 0)
                ),
                "deleted": key in self.tombstones
            }

    def delete(self, key, version=None):

        with self.lock:

            if version is None:
                version = self.versions.get(key, 0) + 1

            if (
                not isinstance(version, int)
                or isinstance(version, bool)
                or version < 1
            ):
                return {
                    "status": "error",
                    "message": "Invalid version number"
                }

            current_version = self.versions.get(key, 0)

            if version < current_version:
                return {
                    "status": "success",
                    "message": "Older delete ignored",
                    "version": current_version
                }

            if version == current_version:

                if self.tombstones.get(key) == version:
                    return {
                        "status": "success",
                        "message": "Same DELETE operation already applied",
                        "version": current_version
                    }

                return {
                    "status": "error",
                    "message": "Version conflict: key has a different state at same version",
                    "version": current_version
                }

            self.data.pop(key, None)
            self.versions[key] = version
            self.tombstones[key] = version

            self.save_data()

            return {
                "status": "success",
                "message": "Key deleted successfully",
                "version": version
            }

    def get_all_data(self):

        with self.lock:
            return self.data.copy()

    def get_snapshot(self):

        with self.lock:
            return {
                "data": self.data.copy(),
                "versions": self.versions.copy(),
                "tombstones": self.tombstones.copy()
            }

    def replace_all_data(self, new_data):

        if not self.is_valid_snapshot(new_data):
            return {
                "status": "error",
                "message": "Invalid or inconsistent snapshot data"
            }

        with self.lock:

            self.data = new_data["data"].copy()
            self.versions = new_data["versions"].copy()
            self.tombstones = new_data.get(
                "tombstones", {}
            ).copy()

            self.save_data()

            return {
                "status": "success",
                "message": "Storage data restored successfully"
            }
