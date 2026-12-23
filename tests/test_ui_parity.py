import asyncio
import json
import unittest
from unittest.mock import patch

from nifi_mcp_server.client import NiFiClient, NiFiError
from nifi_mcp_server.server import _redact_sensitive, create_server


class FakeResponse:
    def __init__(self, data=None, status=200):
        self._data = {} if data is None else data
        self.status_code = status
        self.ok = 200 <= status < 300
        self.reason = "OK" if self.ok else "Error"
        self.text = json.dumps(self._data)
        self.content = self.text.encode("utf-8")

    def json(self):
        return self._data


class FakeSession:
    def __init__(self, handler):
        self.handler = handler
        self.calls = []
        self.headers = {}

    def _call(self, method, url, **kwargs):
        path = url.split("/nifi-api/", 1)[1]
        self.calls.append((method, path, kwargs))
        result = self.handler(method, path, kwargs)
        return result if isinstance(result, FakeResponse) else FakeResponse(result)

    def get(self, url, params=None, timeout=None):
        return self._call("GET", url, params=params)

    def post(self, url, json=None, data=None, files=None, timeout=None):
        return self._call("POST", url, json=json, data=data, files=files)

    def put(self, url, json=None, timeout=None):
        return self._call("PUT", url, json=json)

    def delete(self, url, params=None, timeout=None):
        return self._call("DELETE", url, params=params)

    def find(self, method, path):
        return [c for c in self.calls if c[0] == method and c[1] == path]


class NiFiClientParityTests(unittest.TestCase):
    def setUp(self):
        self.session = FakeSession(self._default)
        self.client = NiFiClient("https://nifi.test/nifi-api", self.session)

    @staticmethod
    def _default(method, path, kwargs):
        return {}

    def test_flow_history_and_purge(self):
        self.session.handler = lambda m, p, k: {"history": {"total": 0, "actions": []}}
        self.client.get_flow_history(offset=5, count=10, source_id="src-1")
        method, path, kwargs = self.session.calls[-1]
        self.assertEqual((method, path), ("GET", "flow/history"))
        self.assertEqual(kwargs["params"], {"offset": 5, "count": 10, "sourceId": "src-1"})

        self.client.get_flow_history()
        self.assertEqual(self.session.calls[-1][2]["params"], {"offset": 0, "count": 20})

        self.client.purge_flow_history("01/01/2020 00:00:00")
        method, path, kwargs = self.session.calls[-1]
        self.assertEqual((method, path), ("DELETE", "controller/history"))
        self.assertEqual(kwargs["params"], {"endDate": "01/01/2020 00:00:00"})

    def test_extension_types(self):
        self.session.handler = lambda m, p, k: {"ok": p}
        cases = {
            "processor": "flow/processor-types",
            "controller_service": "flow/controller-service-types",
            "reporting_task": "flow/reporting-task-types",
            "flow_analysis_rule": "flow/flow-analysis-rule-types",
            "parameter_provider": "flow/parameter-provider-types",
            "connector": "flow/connector-types",
            "prioritizer": "flow/prioritizers",
            "registry_client": "controller/registry-types",
        }
        for kind, path in cases.items():
            self.assertEqual(self.client.get_extension_types(kind), {"ok": path})
        with self.assertRaises(NiFiError):
            self.client.get_extension_types("unknown")

    def test_controller_lists(self):
        self.session.handler = lambda m, p, k: {"path": p}
        self.assertEqual(self.client.list_reporting_tasks(), {"path": "flow/reporting-tasks"})
        self.assertEqual(self.client.list_flow_analysis_rules(), {"path": "controller/flow-analysis-rules"})
        self.assertEqual(self.client.list_registry_clients(), {"path": "controller/registry-clients"})
        self.assertEqual(self.client.list_parameter_providers(), {"path": "flow/parameter-providers"})
        self.assertEqual(self.client.list_counters(), {"path": "counters"})
        self.assertEqual(self.client.list_connectors(), {"path": "flow/connectors"})

    def test_reporting_task_payloads_and_property_merge(self):
        def handler(method, path, kwargs):
            if method == "GET":
                return {
                    "revision": {"version": 2},
                    "component": {"id": "rt1", "properties": {"a": "1", "secret": "x"}},
                }
            return {"ok": True}

        self.session.handler = handler
        self.client.create_reporting_task(
            "org.example.Report", "org.example", "bundle", "1.0.0", "RT", {"Interval": "5 mins"}
        )
        method, path, kwargs = self.session.calls[-1]
        self.assertEqual((method, path), ("POST", "controller/reporting-tasks"))
        self.assertEqual(kwargs["json"]["revision"], {"version": 0})
        self.assertFalse(kwargs["json"]["disconnectedNodeAcknowledged"])
        self.assertEqual(
            kwargs["json"]["component"],
            {
                "type": "org.example.Report",
                "name": "RT",
                "bundle": {"group": "org.example", "artifact": "bundle", "version": "1.0.0"},
                "properties": {"Interval": "5 mins"},
            },
        )

        self.client.update_reporting_task("rt1", {"name": "New", "properties": {"b": "2"}})
        method, path, kwargs = self.session.calls[-1]
        self.assertEqual((method, path), ("PUT", "reporting-tasks/rt1"))
        self.assertEqual(kwargs["json"]["revision"], {"version": 2})
        self.assertEqual(kwargs["json"]["component"]["name"], "New")
        self.assertEqual(kwargs["json"]["component"]["properties"], {"a": "1", "secret": "x", "b": "2"})

        self.client.set_reporting_task_state("rt1", "running", 7)
        method, path, kwargs = self.session.calls[-1]
        self.assertEqual((method, path), ("PUT", "reporting-tasks/rt1/run-status"))
        self.assertEqual(kwargs["json"], {"revision": {"version": 7}, "state": "RUNNING"})
        with self.assertRaises(NiFiError):
            self.client.set_reporting_task_state("rt1", "BOGUS", 7)

        self.client.delete_reporting_task("rt1", 9)
        method, path, kwargs = self.session.calls[-1]
        self.assertEqual((method, path), ("DELETE", "reporting-tasks/rt1"))
        self.assertEqual(kwargs["params"], {"version": 9, "disconnectedNodeAcknowledged": "false"})

    def test_flow_analysis_rule_payloads_and_property_merge(self):
        def handler(method, path, kwargs):
            if method == "GET":
                return {"revision": {"version": 3}, "component": {"id": "r1", "properties": {"limit": "10"}}}
            return {"ok": True}

        self.session.handler = handler
        self.client.create_flow_analysis_rule("org.example.Rule", "org.example", "rules", "2.0.0", name="R")
        method, path, kwargs = self.session.calls[-1]
        self.assertEqual((method, path), ("POST", "controller/flow-analysis-rules"))
        self.assertEqual(
            kwargs["json"]["component"],
            {
                "type": "org.example.Rule",
                "name": "R",
                "bundle": {"group": "org.example", "artifact": "rules", "version": "2.0.0"},
            },
        )

        self.client.update_flow_analysis_rule("r1", {"comments": "note", "properties": {"limit": "20"}})
        method, path, kwargs = self.session.calls[-1]
        self.assertEqual((method, path), ("PUT", "controller/flow-analysis-rules/r1"))
        self.assertEqual(kwargs["json"]["revision"], {"version": 3})
        self.assertEqual(kwargs["json"]["component"]["comments"], "note")
        self.assertEqual(kwargs["json"]["component"]["properties"], {"limit": "20"})

        self.client.set_flow_analysis_rule_enabled("r1", True, 4)
        method, path, kwargs = self.session.calls[-1]
        self.assertEqual((method, path), ("PUT", "controller/flow-analysis-rules/r1/run-status"))
        self.assertEqual(kwargs["json"], {"revision": {"version": 4}, "state": "ENABLED"})
        self.client.set_flow_analysis_rule_enabled("r1", False, 5)
        self.assertEqual(self.session.calls[-1][2]["json"], {"revision": {"version": 5}, "state": "DISABLED"})

        self.client.delete_flow_analysis_rule("r1", 6)
        method, path, kwargs = self.session.calls[-1]
        self.assertEqual((method, path), ("DELETE", "controller/flow-analysis-rules/r1"))
        self.assertEqual(kwargs["params"], {"version": 6, "disconnectedNodeAcknowledged": "false"})

    def test_reposition_component(self):
        def handler(method, path, kwargs):
            if method == "GET":
                return {"revision": {"version": 4}, "component": {"id": "p1", "name": "P", "position": {"x": 1, "y": 2}}}
            return kwargs["json"]

        self.session.handler = handler
        result = self.client.reposition_component("processor", "p1", 50.5, 60)
        method, path, kwargs = self.session.calls[-1]
        self.assertEqual((method, path), ("PUT", "processors/p1"))
        self.assertEqual(kwargs["json"]["revision"], {"version": 4})
        self.assertEqual(kwargs["json"]["component"]["position"], {"x": 50.5, "y": 60})
        self.assertEqual(kwargs["json"]["component"]["name"], "P")
        self.assertEqual(result["component"]["position"], {"x": 50.5, "y": 60})

        self.session.calls.clear()
        self.client.reposition_component("label", "l1", 0, 0)
        self.assertEqual(self.session.calls[0][:2], ("GET", "labels/l1"))
        with self.assertRaises(NiFiError):
            self.client.reposition_component("unknown", "x", 0, 0)

    def test_update_connection_merges_updates(self):
        def handler(method, path, kwargs):
            if method == "GET":
                return {
                    "revision": {"version": 2},
                    "component": {"id": "c1", "name": "old", "bends": [{"x": 1, "y": 2}]},
                }
            return kwargs["json"]

        self.session.handler = handler
        self.client.update_connection("c1", {"name": "new", "backPressureDataSizeThreshold": "2 GB"})
        method, path, kwargs = self.session.calls[-1]
        self.assertEqual((method, path), ("PUT", "connections/c1"))
        self.assertEqual(kwargs["json"]["revision"], {"version": 2})
        self.assertEqual(kwargs["json"]["component"]["name"], "new")
        self.assertEqual(kwargs["json"]["component"]["bends"], [{"x": 1, "y": 2}])
        self.assertEqual(kwargs["json"]["component"]["backPressureDataSizeThreshold"], "2 GB")

    def test_label_crud(self):
        self.client.create_label("pg1", "hello", 10, 20)
        method, path, kwargs = self.session.calls[-1]
        self.assertEqual((method, path), ("POST", "process-groups/pg1/labels"))
        self.assertEqual(
            kwargs["json"],
            {
                "revision": {"version": 0},
                "component": {
                    "parentGroupId": "pg1",
                    "label": "hello",
                    "position": {"x": 10, "y": 20},
                    "width": 200.0,
                    "height": 50.0,
                    "style": {"fontSize": "12px"},
                },
            },
        )

        def handler(method, path, kwargs):
            if method == "GET":
                return {
                    "revision": {"version": 7},
                    "component": {
                        "label": "old",
                        "position": {"x": 1, "y": 2},
                        "width": 100,
                        "height": 40,
                        "style": {"fontSize": "12px"},
                    },
                }
            return kwargs.get("json", {})

        self.session.handler = handler
        self.client.update_label("l1", text="new", x=55, style={"fontSize": "18px"})
        method, path, kwargs = self.session.calls[-1]
        self.assertEqual((method, path), ("PUT", "labels/l1"))
        component = kwargs["json"]["component"]
        self.assertEqual(kwargs["json"]["revision"], {"version": 7})
        self.assertEqual(component["label"], "new")
        self.assertEqual(component["position"], {"x": 55, "y": 2})
        self.assertEqual(component["width"], 100)
        self.assertEqual(component["style"], {"fontSize": "18px"})

        self.client.delete_label("l1")
        self.assertEqual(self.session.calls[-1][:2], ("DELETE", "labels/l1"))
        self.assertEqual(self.session.calls[-1][2]["params"], {"version": 7})

        self.client.list_labels("pg1")
        self.assertEqual(self.session.calls[-1][:2], ("GET", "process-groups/pg1/labels"))

    def test_funnel_crud(self):
        self.client.create_funnel("pg1", 5, 6)
        method, path, kwargs = self.session.calls[-1]
        self.assertEqual((method, path), ("POST", "process-groups/pg1/funnels"))
        self.assertEqual(
            kwargs["json"],
            {"revision": {"version": 0}, "component": {"parentGroupId": "pg1", "position": {"x": 5, "y": 6}}},
        )
        self.session.handler = lambda m, p, k: {"revision": {"version": 3}} if m == "GET" else {}
        self.client.delete_funnel("f1")
        self.assertEqual(self.session.calls[-1][:2], ("DELETE", "funnels/f1"))
        self.assertEqual(self.session.calls[-1][2]["params"], {"version": 3})
        self.client.list_funnels("pg1")
        self.assertEqual(self.session.calls[-1][:2], ("GET", "process-groups/pg1/funnels"))

    def test_update_process_group_details_preserves_unspecified_fields(self):
        def handler(method, path, kwargs):
            if method == "GET":
                return {
                    "revision": {"version": 5},
                    "component": {"id": "pg1", "name": "Old", "comments": "keep", "position": {"x": 1, "y": 2}},
                }
            return kwargs["json"]

        self.session.handler = handler
        self.client.update_process_group_details("pg1", name="New", y=99)
        method, path, kwargs = self.session.calls[-1]
        self.assertEqual((method, path), ("PUT", "process-groups/pg1"))
        self.assertEqual(kwargs["json"]["revision"], {"version": 5})
        self.assertEqual(kwargs["json"]["component"]["name"], "New")
        self.assertEqual(kwargs["json"]["component"]["comments"], "keep")
        self.assertEqual(kwargs["json"]["component"]["position"], {"x": 1, "y": 99})

    def test_export_and_import_process_group(self):
        self.client.export_process_group("pg1")
        method, path, kwargs = self.session.calls[-1]
        self.assertEqual((method, path), ("GET", "process-groups/pg1/download"))
        self.assertEqual(
            kwargs["params"],
            {"includeReferencedServices": "false", "includeComponentState": "false"},
        )
        self.client.export_process_group("pg1", True, True)
        self.assertEqual(
            self.session.calls[-1][2]["params"],
            {"includeReferencedServices": "true", "includeComponentState": "true"},
        )

        self.session.calls.clear()
        self.session.handler = lambda m, p, k: {"id": "newpg"}
        flow = {"flowContents": {"name": "Imported Name"}, "componentId": "x"}
        result = self.client.import_process_group("root", flow, x=12.5, y=34)
        self.assertEqual(result, {"id": "newpg"})
        method, path, kwargs = self.session.calls[-1]
        self.assertEqual((method, path), ("POST", "process-groups/root/process-groups/upload"))
        self.assertEqual(kwargs["data"]["groupName"], "Imported Name")
        self.assertEqual(kwargs["data"]["positionX"], "12.5")
        self.assertEqual(kwargs["data"]["positionY"], "34")
        self.assertEqual(kwargs["files"]["file"][0], "flow.json")
        self.assertEqual(json.loads(kwargs["files"]["file"][1].decode("utf-8")), flow)

        self.client.import_process_group("root", json.dumps(flow), group_name="Override")
        self.assertEqual(self.session.calls[-1][2]["data"]["groupName"], "Override")
        self.client.import_process_group("root", "{not json")
        self.assertEqual(self.session.calls[-1][2]["data"]["groupName"], "Imported Flow")

    def test_move_components_to_process_group(self):
        def handler(method, path, kwargs):
            if method == "GET":
                return {
                    "processGroupFlow": {
                        "flow": {
                            "processors": [{"id": "p1", "revision": {"version": 2, "clientId": "c1"}}],
                            "connections": [{"id": "k1", "revision": {"version": 4}}],
                        }
                    }
                }
            if method == "POST":
                return {"snippet": {"id": "s1"}}
            return {"snippet": {"id": "s1", "parentGroupId": "dst"}}

        self.session.handler = handler
        self.client.move_components_to_process_group("src", "dst", ["p1"], ["k1"])
        self.assertEqual(self.session.calls[0][:2], ("GET", "flow/process-groups/src"))
        post = self.session.find("POST", "snippets")[0][2]["json"]
        self.assertEqual(
            post,
            {
                "disconnectedNodeAcknowledged": False,
                "snippet": {
                    "parentGroupId": "src",
                    "processors": {"p1": {"clientId": "c1", "version": 2}},
                    "connections": {"k1": {"clientId": None, "version": 4}},
                    "funnels": {},
                    "inputPorts": {},
                    "outputPorts": {},
                    "remoteProcessGroups": {},
                    "processGroups": {},
                    "labels": {},
                },
            },
        )
        put = self.session.find("PUT", "snippets/s1")[0][2]["json"]
        self.assertEqual(put, {"disconnectedNodeAcknowledged": False, "snippet": {"id": "s1", "parentGroupId": "dst"}})

    @patch("nifi_mcp_server.client.time.sleep")
    def test_empty_connection_queue_waits_for_completion(self, _sleep):
        polls = {"n": 0}

        def handler(method, path, kwargs):
            if method == "POST":
                return {"dropRequest": {"id": "d1", "finished": False}}
            polls["n"] += 1
            return {"dropRequest": {"id": "d1", "finished": polls["n"] >= 2, "droppedCount": 3}}

        self.session.handler = handler
        result = self.client.empty_connection_queue("conn1")
        self.assertTrue(result["dropRequest"]["finished"])
        self.assertEqual(polls["n"], 2)
        self.assertEqual(self.session.calls[0][:2], ("POST", "flowfile-queues/conn1/drop-requests"))
        self.assertEqual(self.session.calls[0][2]["json"], {})
        self.assertEqual(self.session.calls[1][:2], ("GET", "flowfile-queues/conn1/drop-requests/d1"))

    @patch("nifi_mcp_server.client.time.sleep")
    def test_empty_all_queues_waits_for_completion(self, _sleep):
        polls = {"n": 0}

        def handler(method, path, kwargs):
            if method == "POST":
                return {"dropRequest": {"id": "d2", "finished": False}}
            polls["n"] += 1
            return {"dropRequest": {"id": "d2", "finished": polls["n"] >= 2, "droppedCount": 5}}

        self.session.handler = handler
        result = self.client.empty_all_queues_in_process_group("pg1")
        self.assertTrue(result["dropRequest"]["finished"])
        self.assertEqual(polls["n"], 2)
        self.assertEqual(self.session.calls[0][:2], ("POST", "process-groups/pg1/empty-all-connections-requests"))
        self.assertEqual(self.session.calls[1][:2], ("GET", "process-groups/pg1/empty-all-connections-requests/d2"))

    @patch("nifi_mcp_server.client.time.sleep")
    @patch("nifi_mcp_server.client.time.time")
    def test_empty_connection_queue_times_out_with_error(self, mock_time, _sleep):
        mock_time.side_effect = [0.0, 31.0]
        self.session.handler = lambda m, p, k: {"dropRequest": {"id": "d3", "finished": False}}
        with self.assertRaises(NiFiError):
            self.client.empty_connection_queue("conn2")


class DummyNiFi:
    pass


class ServerRegistrationTests(unittest.TestCase):
    READ_TOOLS = {
        "list_labels",
        "list_funnels",
        "export_process_group",
        "get_flow_history",
        "get_extension_types",
        "list_reporting_tasks",
        "list_flow_analysis_rules",
        "list_registry_clients",
        "list_parameter_providers",
        "list_counters",
        "list_connectors",
    }
    WRITE_TOOLS = {
        "reposition_component",
        "update_connection",
        "create_label",
        "update_label",
        "delete_label",
        "create_funnel",
        "delete_funnel",
        "update_process_group_details",
        "import_process_group",
        "move_components_to_process_group",
        "empty_connection_queue",
        "empty_all_queues_in_process_group",
        "purge_flow_history",
        "create_reporting_task",
        "update_reporting_task",
        "set_reporting_task_state",
        "delete_reporting_task",
        "create_flow_analysis_rule",
        "update_flow_analysis_rule",
        "set_flow_analysis_rule_enabled",
        "delete_flow_analysis_rule",
    }

    @staticmethod
    def tool_names(readonly):
        app = create_server(DummyNiFi(), readonly=readonly)
        return {tool.name for tool in asyncio.run(app.list_tools())}

    def test_readonly_mode_hides_write_tools(self):
        readonly_names = self.tool_names(True)
        self.assertTrue(self.READ_TOOLS.issubset(readonly_names))
        self.assertFalse(self.WRITE_TOOLS & readonly_names)

    def test_mutable_mode_registers_all_tools(self):
        names = self.tool_names(False)
        self.assertTrue((self.READ_TOOLS | self.WRITE_TOOLS).issubset(names))

    def test_redact_sensitive(self):
        payload = {
            "password": "p",
            "nested": {"token": "t", "keep": 1},
            "items": list(range(5)),
        }
        redacted = _redact_sensitive(payload, max_items=3)
        self.assertEqual(redacted["password"], "***REDACTED***")
        self.assertEqual(redacted["nested"]["token"], "***REDACTED***")
        self.assertEqual(redacted["nested"]["keep"], 1)
        self.assertEqual(redacted["items"][:3], [0, 1, 2])
        self.assertEqual(redacted["items"][3], {"truncated": True, "omitted_count": 2})


if __name__ == "__main__":
    unittest.main()
