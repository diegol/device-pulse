import json
from pathlib import Path

FIELDS = ("tenant_id", "device_id", "site_id", "device_type", "site_tag")


class DeviceRegistry:
    def __init__(self, devices: list[dict]):
        self.devices = {}
        for device in devices:
            if not isinstance(device, dict) or set(device) != set(FIELDS):
                raise ValueError("registry devices must contain exactly: " + ", ".join(FIELDS))
            if any(not isinstance(device[field], str) or not device[field].strip() for field in FIELDS):
                raise ValueError("registry fields must be nonblank strings")
            identity = (device["tenant_id"], device["device_id"])
            if identity in self.devices:
                raise ValueError("duplicate tenant/device in registry")
            self.devices[identity] = dict(device)
        if not self.devices:
            raise ValueError("device registry must not be empty")

    @classmethod
    def load(cls, path: str | Path):
        document = json.loads(Path(path).read_text())
        if not isinstance(document, dict) or document.get("version") != 1 or not isinstance(document.get("devices"), list):
            raise ValueError("expected a version 1 device registry with a devices array")
        return cls(document["devices"])

    def enrich(self, event) -> dict | None:
        if not isinstance(event, dict):
            return None
        tenant, device = event.get("tenant_id"), event.get("device_id")
        if not isinstance(tenant, str) or not isinstance(device, str):
            return None
        metadata = self.devices.get((tenant, device))
        return event | metadata if metadata else None
