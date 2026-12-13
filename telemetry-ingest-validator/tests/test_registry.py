from pathlib import Path

import pytest

from ingest_validator.registry import DeviceRegistry

DEVICE = dict(tenant_id="t-1", device_id="dev-1", site_id="s-0", device_type="opt", site_tag="outdoor")


def test_registry_overrides_untrusted_enrichment():
    registry = DeviceRegistry([DEVICE])
    event = DEVICE | {"site_tag": "spoofed", "device_type": "spoofed", "labels": {"app": "pos-service"}}
    enriched = registry.enrich(event)
    assert enriched == event | DEVICE
    assert event["site_tag"] == "spoofed"


def test_registry_tenant_isolation_and_unknown_devices():
    registry = DeviceRegistry([DEVICE])
    assert registry.enrich(DEVICE | {"tenant_id": "other"}) is None
    assert registry.enrich(DEVICE | {"device_id": "unknown"}) is None


@pytest.mark.parametrize("field", list(DEVICE))
def test_registry_rejects_blank_metadata(field):
    with pytest.raises(ValueError, match="nonblank"):
        DeviceRegistry([DEVICE | {field: " "}])


def test_registry_rejects_duplicate_identity():
    with pytest.raises(ValueError, match="duplicate"):
        DeviceRegistry([DEVICE, DEVICE])


def test_registry_does_not_invent_app():
    enriched = DeviceRegistry([DEVICE]).enrich(DEVICE)
    assert "labels" not in enriched


def test_load_exported_phase1_registry():
    path = Path(__file__).resolve().parents[2] / "fixtures/phase1-device-registry.json"
    registry = DeviceRegistry.load(path)
    assert len(registry.devices) == 3
    assert registry.enrich(dict(tenant_id="t-phase1", device_id="dev-00000"))["device_type"] == "opt"
