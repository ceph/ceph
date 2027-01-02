from unittest.mock import MagicMock, patch

import pytest

from ceph_node_proxy.atollon import AtollonRedfishProvider


@pytest.fixture
def atollon_redfish():
    with (
        patch("ceph_node_proxy.baseredfishsystem.RedFishClient", return_value=MagicMock()),
        patch("ceph_node_proxy.baseredfishsystem.EndpointMgr", return_value=MagicMock()),
    ):
        return AtollonRedfishProvider(
            host="testhost",
            port="443",
            username="user",
            password="secret",
            config={},
        )


class TestAtollonRedfishProviderStorageOverrides:
    def test_enrich_storage_from_controllers_by_serial(self, atollon_redfish):
        atollon_redfish._sys["storage"] = {
            "Self": {
                "nvme_device0_nsid1": {
                    "description": "NVMe_Device0_NSID1",
                    "model": "Micron_2550_MTFDKBK512TGE",
                    "serial_number": "24424BAA3C40",
                    "entity": "StorageUnit_0",
                    "physical_location": "unknown",
                },
            },
        }
        mock_storage = MagicMock()
        mock_storage.get_members_data.return_value = {
            "StorageUnit_0": {
                "StorageControllers": [
                    {
                        "MemberId": "0",
                        "SerialNumber": "24424BAA3C40",
                        "FirmwareVersion": "V6MA001",
                        "SpeedGbps": 63.02,
                    },
                ],
            },
        }
        member_endpoint = MagicMock()
        member_endpoint.__getitem__ = MagicMock(
            side_effect=lambda key: mock_storage if key == "Storage" else MagicMock()
        )
        systems_endpoint = MagicMock()
        systems_endpoint.get_members_names.return_value = ["Self"]
        systems_endpoint.__getitem__ = MagicMock(
            side_effect=lambda key: member_endpoint if key == "Self" else MagicMock()
        )
        atollon_redfish.endpoints = MagicMock()
        atollon_redfish.endpoints.__getitem__ = MagicMock(
            side_effect=lambda key: systems_endpoint if key == "systems" else MagicMock()
        )

        atollon_redfish.enrich_storage_from_controllers()

        drive = atollon_redfish._sys["storage"]["Self"]["nvme_device0_nsid1"]
        assert drive["firmware_version"] == "V6MA001"
        assert drive["slot"] == "0"
        assert drive["speed_gbps"] == 63.02
        assert drive["physical_location"]["partlocation"]["locationordinalvalue"] == 0

    def test_enrich_storage_from_controllers_by_device_index(self, atollon_redfish):
        atollon_redfish._sys["storage"] = {
            "Self": {
                "nvme_device2_nsid1": {
                    "description": "NVMe_Device2_NSID1",
                    "serial_number": "unknown",
                    "entity": "StorageUnit_0",
                },
            },
        }
        mock_storage = MagicMock()
        mock_storage.get_members_data.return_value = {
            "StorageUnit_0": {
                "StorageControllers": [
                    {
                        "MemberId": "2",
                        "SerialNumber": "03NK797YS344D57S056",
                        "FirmwareVersion": "000A5305",
                    },
                ],
            },
        }
        member_endpoint = MagicMock()
        member_endpoint.__getitem__ = MagicMock(
            side_effect=lambda key: mock_storage if key == "Storage" else MagicMock()
        )
        systems_endpoint = MagicMock()
        systems_endpoint.get_members_names.return_value = ["Self"]
        systems_endpoint.__getitem__ = MagicMock(
            side_effect=lambda key: member_endpoint if key == "Self" else MagicMock()
        )
        atollon_redfish.endpoints = MagicMock()
        atollon_redfish.endpoints.__getitem__ = MagicMock(
            side_effect=lambda key: systems_endpoint if key == "systems" else MagicMock()
        )

        atollon_redfish.enrich_storage_from_controllers()

        drive = atollon_redfish._sys["storage"]["Self"]["nvme_device2_nsid1"]
        assert drive["firmware_version"] == "000A5305"
        assert drive["slot"] == "2"


class TestAtollonRedfishProviderTemperatureOverrides:
    def test_fix_temperature_contexts(self, atollon_redfish):
        def sensor(name):
            return {"name": name, "physical_context": "Intake", "reading": 40}

        atollon_redfish._sys["temperatures"] = {
            "Self": {
                "6": sensor("C1_CPU_TEMP"),
                "33": sensor("C2_CPU_TEMP"),
                "60": sensor("NVME1_TEMP"),
                "79": sensor("NVME20_TEMP"),
                "19": sensor("C1_M2_B1_TEMP"),
                "54": sensor("PSU1_TEMP1"),
                "99": {"name": None, "physical_context": "Intake"},
            },
        }

        atollon_redfish.fix_temperature_contexts()

        contexts = {
            key: s["physical_context"]
            for key, s in atollon_redfish._sys["temperatures"]["Self"].items()
        }
        assert contexts == {
            "6": "CPU",
            "33": "CPU",
            "60": "StorageDevice",
            "79": "StorageDevice",
            "19": "Intake",
            "54": "Intake",
            "99": "Intake",
        }

    def test_update_temperatures_fixes_contexts(self, atollon_redfish):
        def fake_run_update(component):
            atollon_redfish._sys[component] = {
                "Self": {"6": {"name": "C1_CPU_TEMP", "physical_context": "Intake"}}
            }

        with patch.object(atollon_redfish, "_run_update", side_effect=fake_run_update):
            atollon_redfish._update_temperatures()

        sensor = atollon_redfish._sys["temperatures"]["Self"]["6"]
        assert sensor["physical_context"] == "CPU"
