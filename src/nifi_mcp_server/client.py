from __future__ import annotations

import json
import time
import uuid
from typing import Any, Dict, Optional, Tuple, List
from functools import lru_cache

import requests
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type


class NiFiError(Exception):
	"""Base exception for NiFi API errors with detailed error information."""
	def __init__(self, message: str, status_code: Optional[int] = None, response_body: Optional[str] = None):
		self.status_code = status_code
		self.response_body = response_body
		super().__init__(message)
	
	def __str__(self):
		msg = super().__str__()
		if self.status_code:
			msg = f"[{self.status_code}] {msg}"
		if self.response_body:
			msg = f"{msg}\n\nNiFi API Response:\n{self.response_body}"
		return msg


class NiFiClient:
	def __init__(self, base_url: str, session: requests.Session, timeout_seconds: int = 30, proxy_context_path: Optional[str] = None):
		self.base_url = base_url.rstrip("/")
		self.session = session
		self.timeout = timeout_seconds
		self._version_info: Optional[Tuple[int, int, int]] = None
		self.proxy_context_path = proxy_context_path
		
		# Add CDP proxy headers if configured
		if self.proxy_context_path:
			self.session.headers.update({'X-ProxyContextPath': self.proxy_context_path})

	def _url(self, path: str) -> str:
		return f"{self.base_url}/{path.lstrip('/')}"

	@retry(
		retry=retry_if_exception_type((NiFiError, requests.HTTPError, requests.ConnectionError, requests.Timeout)),
		wait=wait_exponential(multiplier=0.5, min=0.5, max=5),
		stop=stop_after_attempt(3),
		reraise=True,
	)
	def _get(self, path: str, params: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
		resp = self.session.get(self._url(path), params=params, timeout=self.timeout)
		if not resp.ok:
			# Capture detailed error information from NiFi API
			error_body = resp.text if resp.text else "(empty response)"
			raise NiFiError(
				f"GET {path} failed: {resp.reason}",
				status_code=resp.status_code,
				response_body=error_body
			)
		return resp.json()

	@retry(
		retry=retry_if_exception_type((NiFiError, requests.HTTPError, requests.ConnectionError, requests.Timeout)),
		wait=wait_exponential(multiplier=0.5, min=0.5, max=5),
		stop=stop_after_attempt(3),
		reraise=True,
	)
	def _put(self, path: str, data: Dict[str, Any]) -> Dict[str, Any]:
		resp = self.session.put(self._url(path), json=data, timeout=self.timeout)
		if not resp.ok:
			# Capture detailed error information from NiFi API
			error_body = resp.text if resp.text else "(empty response)"
			raise NiFiError(
				f"PUT {path} failed: {resp.reason}",
				status_code=resp.status_code,
				response_body=error_body
			)
		return resp.json()

	@retry(
		retry=retry_if_exception_type((NiFiError, requests.HTTPError, requests.ConnectionError, requests.Timeout)),
		wait=wait_exponential(multiplier=0.5, min=0.5, max=5),
		stop=stop_after_attempt(3),
		reraise=True,
	)
	def _post(self, path: str, data: Dict[str, Any]) -> Dict[str, Any]:
		resp = self.session.post(self._url(path), json=data, timeout=self.timeout)
		if not resp.ok:
			# Capture detailed error information from NiFi API
			error_body = resp.text if resp.text else "(empty response)"
			raise NiFiError(
				f"POST {path} failed: {resp.reason}",
				status_code=resp.status_code,
				response_body=error_body
			)
		return resp.json()

	@retry(
		retry=retry_if_exception_type((NiFiError, requests.HTTPError, requests.ConnectionError, requests.Timeout)),
		wait=wait_exponential(multiplier=0.5, min=0.5, max=5),
		stop=stop_after_attempt(3),
		reraise=True,
	)
	def _delete(self, path: str, params: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
		resp = self.session.delete(self._url(path), params=params, timeout=self.timeout)
		if not resp.ok:
			# Capture detailed error information from NiFi API
			error_body = resp.text if resp.text else "(empty response)"
			raise NiFiError(
				f"DELETE {path} failed: {resp.reason}",
				status_code=resp.status_code,
				response_body=error_body
			)
		return resp.json() if resp.content else {}

	def get_version_info(self) -> Dict[str, Any]:
		"""Get NiFi version and build information."""
		return self._get("flow/about")

	def get_version_tuple(self) -> Tuple[int, int, int]:
		"""Get NiFi version as (major, minor, patch) tuple for version detection."""
		if self._version_info is None:
			try:
				about = self.get_version_info()
				version_str = about.get("about", {}).get("version", "1.0.0")
				# Parse version string like "2.0.0" or "1.23.2"
				parts = version_str.split(".")[:3]
				self._version_info = tuple(int(p) for p in parts)
			except Exception:
				# Default to 1.x if detection fails
				self._version_info = (1, 0, 0)
		return self._version_info

	def is_nifi_2x(self) -> bool:
		"""Check if this is NiFi 2.x or later."""
		major, _, _ = self.get_version_tuple()
		return major >= 2

	def get_root_process_group(self) -> Dict[str, Any]:
		return self._get("flow/process-groups/root")

	def get_process_group(self, pg_id: str) -> Dict[str, Any]:
		return self._get(f"flow/process-groups/{pg_id}")

	def move_components_to_process_group(
		self,
		source_group_id: str,
		target_group_id: str,
		processor_ids: List[str],
		connection_ids: List[str]
	) -> Dict[str, Any]:
		"""Move existing components to another process group via the snippet API. Requires NIFI_READONLY=false.
		Every connection touching a moved component must be included or NiFi refuses the move."""
		flow = self.get_process_group(source_group_id)["processGroupFlow"]["flow"]
		processors = {p["id"]: p for p in flow.get("processors", [])}
		connections = {c["id"]: c for c in flow.get("connections", [])}
		snippet: Dict[str, Any] = {
			"parentGroupId": source_group_id,
			"processors": {},
			"connections": {},
			"funnels": {},
			"inputPorts": {},
			"outputPorts": {},
			"remoteProcessGroups": {},
			"processGroups": {},
			"labels": {},
		}
		for pid in processor_ids:
			rev = processors[pid]["revision"]
			snippet["processors"][pid] = {"clientId": rev.get("clientId"), "version": rev["version"]}
		for cid in connection_ids:
			rev = connections[cid]["revision"]
			snippet["connections"][cid] = {"clientId": rev.get("clientId"), "version": rev["version"]}
		created = self._post("snippets", {"disconnectedNodeAcknowledged": False, "snippet": snippet})
		snippet_id = created["snippet"]["id"]
		return self._put(
			f"snippets/{snippet_id}",
			{"disconnectedNodeAcknowledged": False, "snippet": {"id": snippet_id, "parentGroupId": target_group_id}}
		)

	def create_process_group(self, parent_id: str, name: str, position_x: float = 0.0, position_y: float = 0.0) -> Dict[str, Any]:
		"""Create a process group within a parent process group. Requires NIFI_READONLY=false."""
		return self._post(
			f"process-groups/{parent_id}/process-groups",
			{
				"revision": {"version": 0},
				"component": {
					"name": name,
					"position": {"x": position_x, "y": position_y}
				}
			}
		)
	
	def update_process_group(self, pg_id: str, version: int, name: str) -> Dict[str, Any]:
		"""Update process group name. Requires NIFI_READONLY=false."""
		return self._put(
			f"process-groups/{pg_id}",
			{
				"revision": {"version": version},
				"component": {
					"id": pg_id,
					"name": name
				}
			}
		)
	
	def delete_process_group(self, pg_id: str, version: int, disconnected_ack: bool = False) -> Dict[str, Any]:
		"""Delete a process group. Requires NIFI_READONLY=false.
		
		All components inside must be stopped and all connection queues emptied first.
		"""
		return self._delete(
			f"process-groups/{pg_id}",
			params={"version": version, "disconnectedNodeAcknowledged": str(disconnected_ack).lower()}
		)

	def list_processors(self, pg_id: str) -> Dict[str, Any]:
		return self._get(f"process-groups/{pg_id}/processors")

	def list_connections(self, pg_id: str) -> Dict[str, Any]:
		return self._get(f"process-groups/{pg_id}/connections")

	def get_processor(self, processor_id: str) -> Dict[str, Any]:
		return self._get(f"processors/{processor_id}")

	def get_bulletins(self, since_ms: Optional[int] = None) -> Dict[str, Any]:
		params = {"after": since_ms} if since_ms else None
		return self._get("flow/bulletin-board", params=params)

	def list_parameter_contexts(self) -> Dict[str, Any]:
		"""List parameter contexts (both 1.x and 2.x, schema may differ slightly)."""
		return self._get("flow/parameter-contexts")
	
	def get_parameter_context(self, context_id: str) -> Dict[str, Any]:
		"""Get a specific parameter context with its parameters."""
		return self._get(f"parameter-contexts/{context_id}")
	
	def create_parameter_context(self, name: str, description: str = "", parameters: List[Dict[str, Any]] = None) -> Dict[str, Any]:
		"""Create a parameter context. Requires NIFI_READONLY=false.
		
		Parameters should be a list of dicts with 'name', 'value', 'sensitive', and optional 'description'.
		Example: [{"name": "db.host", "value": "localhost", "sensitive": False}]
		"""
		param_list = []
		if parameters:
			for param in parameters:
				param_entry = {
					"parameter": {
						"name": param.get("name"),
						"value": param.get("value"),
						"sensitive": param.get("sensitive", False)
					}
				}
				if param.get("description"):
					param_entry["parameter"]["description"] = param["description"]
				param_list.append(param_entry)
		
		return self._post(
			"parameter-contexts",
			{
				"revision": {"version": 0},
				"component": {
					"name": name,
					"description": description,
					"parameters": param_list
				}
			}
		)
	
	def update_parameter_context(self, context_id: str, version: int, name: str = None, description: str = None, parameters: List[Dict[str, Any]] = None) -> Dict[str, Any]:
		"""Update a parameter context. Requires NIFI_READONLY=false."""
		component = {"id": context_id}
		if name:
			component["name"] = name
		if description is not None:
			component["description"] = description
		if parameters:
			param_list = []
			for param in parameters:
				param_entry = {
					"parameter": {
						"name": param.get("name"),
						"value": param.get("value"),
						"sensitive": param.get("sensitive", False)
					}
				}
				if param.get("description"):
					param_entry["parameter"]["description"] = param["description"]
				param_list.append(param_entry)
			component["parameters"] = param_list
		
		return self._put(
			f"parameter-contexts/{context_id}",
			{"revision": {"version": version}, "component": component}
		)
	
	def delete_parameter_context(self, context_id: str, version: int) -> Dict[str, Any]:
		"""Delete a parameter context. Requires NIFI_READONLY=false.
		
		Note: Context must not be referenced by any process groups.
		"""
		return self._delete(
			f"parameter-contexts/{context_id}",
			params={"version": version}
		)

	def get_controller_services(self, pg_id: Optional[str] = None) -> Dict[str, Any]:
		"""Get controller services. If pg_id is None, gets controller-level services."""
		if pg_id:
			return self._get(f"flow/process-groups/{pg_id}/controller-services")
		return self._get("flow/controller/controller-services")

	# ===== Additional Read-Only Methods =====
	
	def get_processor_types(self) -> Dict[str, Any]:
		"""Get available processor types."""
		return self._get("flow/processor-types")
	
	def search_flow(self, query: str) -> Dict[str, Any]:
		"""Search the flow for components matching a query."""
		return self._get("flow/search-results", params={"q": query})
	
	def get_connection(self, connection_id: str) -> Dict[str, Any]:
		"""Get details about a specific connection."""
		return self._get(f"connections/{connection_id}")
	
	def get_input_ports(self, pg_id: str) -> Dict[str, Any]:
		"""Get input ports for a process group."""
		return self._get(f"process-groups/{pg_id}/input-ports")
	
	def get_output_ports(self, pg_id: str) -> Dict[str, Any]:
		"""Get output ports for a process group."""
		return self._get(f"process-groups/{pg_id}/output-ports")
	
	def create_input_port(self, pg_id: str, name: str, position_x: float = 0.0, position_y: float = 0.0) -> Dict[str, Any]:
		"""Create an input port for receiving data from parent process group. Requires NIFI_READONLY=false."""
		return self._post(
			f"process-groups/{pg_id}/input-ports",
			{
				"revision": {"version": 0},
				"component": {
					"name": name,
					"position": {"x": position_x, "y": position_y}
				}
			}
		)
	
	def create_output_port(self, pg_id: str, name: str, position_x: float = 0.0, position_y: float = 0.0) -> Dict[str, Any]:
		"""Create an output port for sending data to parent process group. Requires NIFI_READONLY=false."""
		return self._post(
			f"process-groups/{pg_id}/output-ports",
			{
				"revision": {"version": 0},
				"component": {
					"name": name,
					"position": {"x": position_x, "y": position_y}
				}
			}
		)
	
	def update_input_port(self, port_id: str, version: int, name: str, state: str = None) -> Dict[str, Any]:
		"""Update input port. Requires NIFI_READONLY=false."""
		component = {"id": port_id, "name": name}
		if state:
			component["state"] = state
		return self._put(
			f"input-ports/{port_id}",
			{"revision": {"version": version}, "component": component}
		)
	
	def update_output_port(self, port_id: str, version: int, name: str, state: str = None) -> Dict[str, Any]:
		"""Update output port. Requires NIFI_READONLY=false."""
		component = {"id": port_id, "name": name}
		if state:
			component["state"] = state
		return self._put(
			f"output-ports/{port_id}",
			{"revision": {"version": version}, "component": component}
		)
	
	def delete_input_port(self, port_id: str, version: int, disconnected_ack: bool = False) -> Dict[str, Any]:
		"""Delete an input port. Requires NIFI_READONLY=false."""
		return self._delete(
			f"input-ports/{port_id}",
			params={"version": version, "disconnectedNodeAcknowledged": str(disconnected_ack).lower()}
		)
	
	def delete_output_port(self, port_id: str, version: int, disconnected_ack: bool = False) -> Dict[str, Any]:
		"""Delete an output port. Requires NIFI_READONLY=false."""
		return self._delete(
			f"output-ports/{port_id}",
			params={"version": version, "disconnectedNodeAcknowledged": str(disconnected_ack).lower()}
		)
	
	def start_input_port(self, port_id: str, version: int) -> Dict[str, Any]:
		"""Start an input port to enable data flow. Requires NIFI_READONLY=false."""
		return self._put(
			f"input-ports/{port_id}/run-status",
			{
				"revision": {"version": version},
				"state": "RUNNING"
			}
		)
	
	def stop_input_port(self, port_id: str, version: int) -> Dict[str, Any]:
		"""Stop an input port to disable data flow. Requires NIFI_READONLY=false."""
		return self._put(
			f"input-ports/{port_id}/run-status",
			{
				"revision": {"version": version},
				"state": "STOPPED"
			}
		)
	
	def start_output_port(self, port_id: str, version: int) -> Dict[str, Any]:
		"""Start an output port to enable data flow. Requires NIFI_READONLY=false."""
		return self._put(
			f"output-ports/{port_id}/run-status",
			{
				"revision": {"version": version},
				"state": "RUNNING"
			}
		)
	
	def stop_output_port(self, port_id: str, version: int) -> Dict[str, Any]:
		"""Stop an output port to disable data flow. Requires NIFI_READONLY=false."""
		return self._put(
			f"output-ports/{port_id}/run-status",
			{
				"revision": {"version": version},
				"state": "STOPPED"
			}
		)
	
	def apply_parameter_context_to_process_group(self, pg_id: str, pg_version: int, context_id: str) -> Dict[str, Any]:
		"""Apply a parameter context to a process group. Requires NIFI_READONLY=false.
		
		This enables the process group and its processors to use parameters from the context.
		"""
		return self._put(
			f"process-groups/{pg_id}",
			{
				"revision": {"version": pg_version},
				"component": {
					"id": pg_id,
					"parameterContext": {
						"id": context_id
					}
				}
			}
		)

	# ===== Write Methods (require NIFI_READONLY=false) =====
	
	def start_processor(self, processor_id: str, version: int) -> Dict[str, Any]:
		"""Start a processor. Requires NIFI_READONLY=false."""
		return self._put(
			f"processors/{processor_id}/run-status",
			{"revision": {"version": version}, "state": "RUNNING", "disconnectedNodeAcknowledged": False}
		)
	
	def stop_processor(self, processor_id: str, version: int) -> Dict[str, Any]:
		"""Stop a processor. Requires NIFI_READONLY=false."""
		return self._put(
			f"processors/{processor_id}/run-status",
			{"revision": {"version": version}, "state": "STOPPED", "disconnectedNodeAcknowledged": False}
		)
	
	def create_processor(
		self,
		pg_id: str,
		processor_type: str,
		name: str,
		position_x: float = 0.0,
		position_y: float = 0.0
	) -> Dict[str, Any]:
		"""Create a new processor. Requires NIFI_READONLY=false."""
		return self._post(
			f"process-groups/{pg_id}/processors",
			{
				"revision": {"version": 0},
				"component": {
					"type": processor_type,
					"name": name,
					"position": {"x": position_x, "y": position_y}
				}
			}
		)
	
	def update_processor(
		self,
		processor_id: str,
		version: int,
		config: Dict[str, Any]
	) -> Dict[str, Any]:
		"""Update processor configuration. Requires NIFI_READONLY=false."""
		return self._put(
			f"processors/{processor_id}",
			{
				"revision": {"version": version},
				"component": config
			}
		)
	
	def delete_processor(self, processor_id: str, version: int, disconnected_ack: bool = False) -> Dict[str, Any]:
		"""Delete a processor. Requires NIFI_READONLY=false."""
		return self._delete(
			f"processors/{processor_id}",
			params={"version": version, "disconnectedNodeAcknowledged": str(disconnected_ack).lower()}
		)
	
	def create_connection(
		self,
		pg_id: str,
		source_id: str,
		source_type: str,
		destination_id: str,
		destination_type: str,
		relationships: list[str]
	) -> Dict[str, Any]:
		"""Create a connection between components. Requires NIFI_READONLY=false."""
		return self._post(
			f"process-groups/{pg_id}/connections",
			{
				"revision": {"version": 0},
				"component": {
					"source": {"id": source_id, "groupId": pg_id, "type": source_type},
					"destination": {"id": destination_id, "groupId": pg_id, "type": destination_type},
					"selectedRelationships": relationships
				}
			}
		)
	
	def delete_connection(self, connection_id: str, version: int, disconnected_ack: bool = False) -> Dict[str, Any]:
		"""Delete a connection. Requires NIFI_READONLY=false.
		
		Note: Connections with flowfiles in the queue cannot be deleted.
		Use empty_connection_queue() first if needed.
		"""
		return self._delete(
			f"connections/{connection_id}",
			params={"version": version, "disconnectedNodeAcknowledged": str(disconnected_ack).lower()}
		)
	
	def empty_connection_queue(self, connection_id: str) -> Dict[str, Any]:
		"""Drop all flowfiles from a connection's queue and wait until the drop completes.
		
		Requires NIFI_READONLY=false. Warning: This permanently deletes flowfiles.
		"""
		created = self._post(
			f"flowfile-queues/{connection_id}/drop-requests",
			{}
		)
		drop_id = created["dropRequest"]["id"]
		return self._poll_until(
			f"flowfile-queues/{connection_id}/drop-requests/{drop_id}",
			lambda d: d.get("dropRequest", {}).get("finished", False),
		)
	
	def enable_controller_service(self, service_id: str, version: int) -> Dict[str, Any]:
		"""Enable a controller service. Requires NIFI_READONLY=false."""
		return self._put(
			f"controller-services/{service_id}/run-status",
			{"revision": {"version": version}, "state": "ENABLED"}
		)
	
	def disable_controller_service(self, service_id: str, version: int) -> Dict[str, Any]:
		"""Disable a controller service. Requires NIFI_READONLY=false."""
		return self._put(
			f"controller-services/{service_id}/run-status",
			{"revision": {"version": version}, "state": "DISABLED"}
		)
	
	def create_controller_service(self, pg_id: str, service_type: str, name: str) -> Dict[str, Any]:
		"""Create a controller service in a process group. Requires NIFI_READONLY=false."""
		return self._post(
			f"process-groups/{pg_id}/controller-services",
			{
				"revision": {"version": 0},
				"component": {
					"type": service_type,
					"name": name
				}
			}
		)
	
	def update_controller_service(self, service_id: str, version: int, properties: Dict[str, str]) -> Dict[str, Any]:
		"""Update controller service properties. Requires NIFI_READONLY=false."""
		return self._put(
			f"controller-services/{service_id}",
			{
				"revision": {"version": version},
				"component": {
					"id": service_id,
					"properties": properties
				}
			}
		)
	
	def get_controller_service(self, service_id: str) -> Dict[str, Any]:
		"""Get controller service details including properties and state."""
		return self._get(f"controller-services/{service_id}")
	
	def find_controller_services_by_type(self, pg_id: Optional[str], service_type: str) -> List[Dict[str, Any]]:
		"""Find all controller services of a specific type in a process group.
		
		Helps avoid 409 conflicts by checking if service already exists before creating.
		
		Args:
			pg_id: Process group ID (None for controller-level services)
			service_type: Fully qualified service type (e.g., "org.apache.nifi.distributed.cache.server.map.DistributedMapCacheServer")
		
		Returns:
			List of matching controller services with their details.
		"""
		services_response = self.get_controller_services(pg_id)
		services = services_response.get("controllerServices", [])
		
		matches = []
		for svc in services:
			component = svc.get("component", {})
			if component.get("type") == service_type:
				matches.append(svc)
		
		return matches
	
	def delete_controller_service(self, service_id: str, version: int, disconnected_ack: bool = False) -> Dict[str, Any]:
		"""Delete a controller service. Requires NIFI_READONLY=false.
		
		Note: Service must be disabled and not referenced by any processors.
		"""
		return self._delete(
			f"controller-services/{service_id}",
			params={"version": version, "disconnectedNodeAcknowledged": str(disconnected_ack).lower()}
		)
	
	# ===== Helper Methods for Common Patterns =====
	
	def get_processor_state(self, processor_id: str) -> str:
		"""Get just the state of a processor (RUNNING, STOPPED, etc.) without full details.
		
		Returns the state as a string: RUNNING, STOPPED, DISABLED, etc.
		"""
		proc = self.get_processor(processor_id)
		return proc['component']['state']
	
	def get_connection_queue_size(self, connection_id: str) -> Dict[str, int]:
		"""Get queue size for a connection (flowfile count and byte count).
		
		Returns dict with 'flowFilesQueued' and 'bytesQueued'.
		"""
		conn = self.get_connection(connection_id)
		snapshot = conn['status']['aggregateSnapshot']
		return {
			'flowFilesQueued': snapshot.get('flowFilesQueued', 0),
			'bytesQueued': snapshot.get('bytesQueued', 0)
		}
	
	def is_connection_empty(self, connection_id: str) -> bool:
		"""Check if a connection has an empty queue (safe to delete).
		
		Returns True if no flowfiles are queued, False otherwise.
		"""
		queue_size = self.get_connection_queue_size(connection_id)
		return queue_size['flowFilesQueued'] == 0
	
	def get_process_group_summary(self, pg_id: str) -> Dict[str, Any]:
		"""Get summary statistics for a process group.
		
		Returns counts of processors (by state), connections, and queued flowfiles.
		"""
		pg = self.get_process_group(pg_id)
		flow = pg['processGroupFlow']['flow']
		
		processors = flow.get('processors', [])
		connections = flow.get('connections', [])
		
		# Count processors by state
		state_counts = {}
		for proc in processors:
			state = proc.get('component', {}).get('state', 'UNKNOWN')
			state_counts[state] = state_counts.get(state, 0) + 1
		
		# Sum queued flowfiles
		total_queued = 0
		total_bytes = 0
		for conn in connections:
			snapshot = conn.get('status', {}).get('aggregateSnapshot', {})
			total_queued += snapshot.get('flowFilesQueued', 0)
			total_bytes += snapshot.get('bytesQueued', 0)
		
		return {
			'processorCount': len(processors),
			'processorStates': state_counts,
			'connectionCount': len(connections),
			'totalFlowFilesQueued': total_queued,
			'totalBytesQueued': total_bytes
		}
	
	def start_all_processors_in_group(self, pg_id: str) -> Dict[str, Any]:
		"""Start all processors in a process group. Requires NIFI_READONLY=false.
		
		This is a bulk operation that starts all processors at once, much faster than starting individually.
		"""
		processors = self.list_processors(pg_id)
		results = {"started": [], "failed": [], "already_running": []}
		
		for proc in processors.get("processors", []):
			proc_id = proc["id"]
			proc_state = proc.get("status", {}).get("runStatus", "STOPPED")
			version = proc.get("revision", {}).get("version", 0)
			
			if proc_state == "Running":
				results["already_running"].append({"id": proc_id, "name": proc.get("component", {}).get("name")})
			else:
				try:
					self.start_processor(proc_id, version)
					results["started"].append({"id": proc_id, "name": proc.get("component", {}).get("name")})
				except Exception as e:
					results["failed"].append({"id": proc_id, "name": proc.get("component", {}).get("name"), "error": str(e)})
		
		return results
	
	def stop_all_processors_in_group(self, pg_id: str) -> Dict[str, Any]:
		"""Stop all processors in a process group. Requires NIFI_READONLY=false.
		
		This is a bulk operation that stops all processors at once, much faster than stopping individually.
		"""
		processors = self.list_processors(pg_id)
		results = {"stopped": [], "failed": [], "already_stopped": []}
		
		for proc in processors.get("processors", []):
			proc_id = proc["id"]
			proc_state = proc.get("status", {}).get("runStatus", "STOPPED")
			version = proc.get("revision", {}).get("version", 0)
			
			if proc_state == "Stopped":
				results["already_stopped"].append({"id": proc_id, "name": proc.get("component", {}).get("name")})
			else:
				try:
					self.stop_processor(proc_id, version)
					results["stopped"].append({"id": proc_id, "name": proc.get("component", {}).get("name")})
				except Exception as e:
					results["failed"].append({"id": proc_id, "name": proc.get("component", {}).get("name"), "error": str(e)})
		
		return results
	
	def enable_all_controller_services_in_group(self, pg_id: str) -> Dict[str, Any]:
		"""Enable all controller services in a process group scope. Requires NIFI_READONLY=false.
		
		This is a bulk operation that enables all services at once.
		"""
		services = self.get_controller_services(pg_id)
		results = {"enabled": [], "failed": [], "already_enabled": []}
		
		for svc in services.get("controllerServices", []):
			svc_id = svc["id"]
			svc_state = svc.get("component", {}).get("state", "DISABLED")
			version = svc.get("revision", {}).get("version", 0)
			
			if svc_state == "ENABLED":
				results["already_enabled"].append({"id": svc_id, "name": svc.get("component", {}).get("name")})
			else:
				try:
					self.enable_controller_service(svc_id, version)
					results["enabled"].append({"id": svc_id, "name": svc.get("component", {}).get("name")})
				except Exception as e:
					results["failed"].append({"id": svc_id, "name": svc.get("component", {}).get("name"), "error": str(e)})
		
		return results
	
	def get_flow_health_status(self, pg_id: str) -> Dict[str, Any]:
		"""Get comprehensive health status of a process group and all its components.
		
		Returns detailed health information including:
		- Processor status (running/stopped/invalid)
		- Controller service status (enabled/disabled/invalid)
		- Connection queue status
		- Active bulletins/errors
		- Overall health assessment
		"""
		health = {
			"processGroupId": pg_id,
			"processors": {"total": 0, "running": 0, "stopped": 0, "invalid": 0, "disabled": 0},
			"controllerServices": {"total": 0, "enabled": 0, "disabled": 0, "invalid": 0},
			"connections": {"total": 0, "with_queued_data": 0, "backpressure": 0},
			"bulletins": [],
			"errors": [],
			"overallHealth": "HEALTHY"
		}
		
		# Get processors
		processors = self.list_processors(pg_id)
		for proc in processors.get("processors", []):
			health["processors"]["total"] += 1
			run_status = proc.get("status", {}).get("runStatus", "STOPPED")
			
			if run_status == "Running":
				health["processors"]["running"] += 1
			elif run_status == "Stopped":
				health["processors"]["stopped"] += 1
			elif run_status == "Invalid":
				health["processors"]["invalid"] += 1
				health["errors"].append(f"Processor '{proc.get('component', {}).get('name')}' is invalid")
			elif run_status == "Disabled":
				health["processors"]["disabled"] += 1
		
		# Get controller services
		try:
			services = self.get_controller_services(pg_id)
			for svc in services.get("controllerServices", []):
				health["controllerServices"]["total"] += 1
				state = svc.get("component", {}).get("state", "DISABLED")
				
				if state == "ENABLED":
					health["controllerServices"]["enabled"] += 1
				elif state == "DISABLED":
					health["controllerServices"]["disabled"] += 1
				elif "INVALID" in state or "ERROR" in state:
					health["controllerServices"]["invalid"] += 1
					health["errors"].append(f"Service '{svc.get('component', {}).get('name')}' is invalid")
		except Exception:
			pass  # Services might not be accessible at all levels
		
		# Get connections
		connections = self.list_connections(pg_id)
		for conn in connections.get("connections", []):
			health["connections"]["total"] += 1
			status = conn.get("status", {})
			queued_count = status.get("aggregateSnapshot", {}).get("flowFilesQueued", 0)
			
			if queued_count > 0:
				health["connections"]["with_queued_data"] += 1
			
			# Check backpressure
			if status.get("aggregateSnapshot", {}).get("percentUseCount", 0) > 80:
				health["connections"]["backpressure"] += 1
				health["errors"].append(f"Connection has backpressure (>80% full)")
		
		# Get recent bulletins
		try:
			bulletins_data = self.get_bulletins()
			recent_bulletins = bulletins_data.get("bulletinBoard", {}).get("bulletins", [])
			for bulletin in recent_bulletins[:10]:  # Last 10
				health["bulletins"].append({
					"level": bulletin.get("bulletin", {}).get("level"),
					"message": bulletin.get("bulletin", {}).get("message"),
					"timestamp": bulletin.get("bulletin", {}).get("timestamp")
				})
				if bulletin.get("bulletin", {}).get("level") in ["ERROR", "WARN"]:
					health["errors"].append(bulletin.get("bulletin", {}).get("message"))
		except Exception:
			pass
		
		# Determine overall health
		if health["processors"]["invalid"] > 0 or health["controllerServices"]["invalid"] > 0:
			health["overallHealth"] = "UNHEALTHY"
		elif health["connections"]["backpressure"] > 0 or len(health["errors"]) > 0:
			health["overallHealth"] = "DEGRADED"
		else:
			health["overallHealth"] = "HEALTHY"
		
		return health
	
	def terminate_processor(self, processor_id: str, version: int) -> Dict[str, Any]:
		"""Forcefully terminate all threads for a stuck processor. Requires NIFI_READONLY=false.
		
		⚠️ WARNING: This is a last-resort operation for processors that won't stop normally.
		Use only when a processor is stuck and not responding to normal stop commands.
		"""
		# First try to stop normally
		try:
			self.stop_processor(processor_id, version)
			return {"status": "stopped_normally", "message": "Processor stopped without needing termination"}
		except Exception:
			pass
		
		# If normal stop fails, terminate threads
		return self._delete(
			f"processors/{processor_id}/threads",
			params={"version": version}
		)

	# ===== UI-parity: layout, annotations, flow export/import, queues, provenance =====

	_COMPONENT_PATHS = {
		"processor": "processors/{id}",
		"input_port": "input-ports/{id}",
		"output_port": "output-ports/{id}",
		"label": "labels/{id}",
		"funnel": "funnels/{id}",
		"process_group": "process-groups/{id}",
	}

	def _poll_until(self, path, done, timeout=20.0, interval=0.3):
		deadline = time.time() + timeout
		while True:
			data = self._get(path)
			if done(data):
				return data
			if time.time() >= deadline:
				raise NiFiError(f"Timed out after {timeout}s waiting for {path}")
			time.sleep(interval)

	def reposition_component(self, component_type, component_id, x, y):
		"""Reposition any canvas component by fetching its current entity and moving it."""
		path = self._COMPONENT_PATHS.get(component_type)
		if not path:
			raise NiFiError(f"Unsupported component_type '{component_type}'. Use one of: {', '.join(self._COMPONENT_PATHS)}")
		entity = self._get(path.format(id=component_id))
		component = entity["component"]
		component["position"] = {"x": x, "y": y}
		return self._put(path.format(id=component_id), {"revision": entity["revision"], "component": component})

	def update_connection(self, connection_id, updates):
		"""Merge updates (name, bends, backpressure, load balancing...) into a connection."""
		entity = self._get(f"connections/{connection_id}")
		component = entity["component"]
		component.update(updates)
		return self._put(f"connections/{connection_id}", {"revision": entity["revision"], "component": component})

	def list_labels(self, pg_id):
		return self._get(f"process-groups/{pg_id}/labels")

	def create_label(self, pg_id, text, x, y, width=200.0, height=50.0, style=None):
		return self._post(f"process-groups/{pg_id}/labels", {
			"revision": {"version": 0},
			"component": {
				"parentGroupId": pg_id,
				"label": text,
				"position": {"x": x, "y": y},
				"width": width,
				"height": height,
				"style": style or {"fontSize": "12px"},
			},
		})

	def update_label(self, label_id, text=None, x=None, y=None, width=None, height=None, style=None):
		entity = self._get(f"labels/{label_id}")
		component = entity["component"]
		if text is not None:
			component["label"] = text
		if x is not None or y is not None:
			pos = component.get("position") or {}
			component["position"] = {"x": x if x is not None else pos.get("x", 0.0), "y": y if y is not None else pos.get("y", 0.0)}
		if width is not None:
			component["width"] = width
		if height is not None:
			component["height"] = height
		if style is not None:
			component["style"] = style
		return self._put(f"labels/{label_id}", {"revision": entity["revision"], "component": component})

	def delete_label(self, label_id):
		entity = self._get(f"labels/{label_id}")
		return self._delete(f"labels/{label_id}", params={"version": entity["revision"]["version"]})

	def list_funnels(self, pg_id):
		return self._get(f"process-groups/{pg_id}/funnels")

	def create_funnel(self, pg_id, x, y):
		return self._post(f"process-groups/{pg_id}/funnels", {
			"revision": {"version": 0},
			"component": {"parentGroupId": pg_id, "position": {"x": x, "y": y}},
		})

	def delete_funnel(self, funnel_id):
		entity = self._get(f"funnels/{funnel_id}")
		return self._delete(f"funnels/{funnel_id}", params={"version": entity["revision"]["version"]})

	def update_process_group_details(self, pg_id, name=None, comments=None, x=None, y=None):
		entity = self._get(f"process-groups/{pg_id}")
		component = entity["component"]
		if name is not None:
			component["name"] = name
		if comments is not None:
			component["comments"] = comments
		if x is not None or y is not None:
			pos = component.get("position") or {}
			component["position"] = {"x": x if x is not None else pos.get("x", 0.0), "y": y if y is not None else pos.get("y", 0.0)}
		return self._put(f"process-groups/{pg_id}", {"revision": entity["revision"], "component": component})

	def export_process_group(self, pg_id, include_referenced_services=False, include_component_state=False):
		"""Download a process group as a NiFi flow definition (replacement for removed Templates)."""
		return self._get(f"process-groups/{pg_id}/download", params={
			"includeReferencedServices": str(include_referenced_services).lower(),
			"includeComponentState": str(include_component_state).lower(),
		})

	def import_process_group(self, parent_id, flow_definition, group_name=None, x=0.0, y=0.0):
		"""Upload a flow definition as a new process group under parent_id."""
		content = flow_definition if isinstance(flow_definition, str) else json.dumps(flow_definition)
		if group_name is None:
			try:
				group_name = json.loads(content)["flowContents"]["name"]
			except Exception:
				group_name = "Imported Flow"
		resp = self.session.post(
			self._url(f"process-groups/{parent_id}/process-groups/upload"),
			data={"groupName": group_name, "positionX": str(x), "positionY": str(y), "clientId": str(uuid.uuid4())},
			files={"file": ("flow.json", content.encode("utf-8"), "application/json")},
			timeout=self.timeout,
		)
		if not resp.ok:
			raise NiFiError(
				f"POST process-groups/{parent_id}/process-groups/upload failed: {resp.reason}",
				status_code=resp.status_code,
				response_body=resp.text or "(empty response)",
			)
		return resp.json()

	def empty_all_queues_in_process_group(self, pg_id):
		created = self._post(f"process-groups/{pg_id}/empty-all-connections-requests", {})
		drop_id = created["dropRequest"]["id"]
		return self._poll_until(
			f"process-groups/{pg_id}/empty-all-connections-requests/{drop_id}",
			lambda d: d.get("dropRequest", {}).get("finished", False),
		)

	# ===== UI-parity batch 3: controller settings, reporting tasks, analysis rules, history =====

	_EXTENSION_TYPE_PATHS = {
		"processor": "flow/processor-types",
		"controller_service": "flow/controller-service-types",
		"reporting_task": "flow/reporting-task-types",
		"flow_analysis_rule": "flow/flow-analysis-rule-types",
		"parameter_provider": "flow/parameter-provider-types",
		"connector": "flow/connector-types",
		"prioritizer": "flow/prioritizers",
		"registry_client": "controller/registry-types",
	}

	def get_extension_types(self, kind):
		path = self._EXTENSION_TYPE_PATHS.get(kind)
		if not path:
			raise NiFiError(f"Unsupported kind '{kind}'. Use one of: {', '.join(self._EXTENSION_TYPE_PATHS)}")
		return self._get(path)

	def get_flow_history(self, offset=0, count=20, source_id=None):
		params = {"offset": offset, "count": count}
		if source_id:
			params["sourceId"] = source_id
		return self._get("flow/history", params=params)

	def purge_flow_history(self, end_date):
		return self._delete("controller/history", params={"endDate": end_date})

	def list_reporting_tasks(self):
		return self._get("flow/reporting-tasks")

	def create_reporting_task(self, task_type, bundle_group, bundle_artifact, bundle_version, name, properties=None):
		component = {
			"type": task_type,
			"name": name,
			"bundle": {"group": bundle_group, "artifact": bundle_artifact, "version": bundle_version},
		}
		if properties:
			component["properties"] = properties
		return self._post("controller/reporting-tasks", {
			"revision": {"version": 0},
			"disconnectedNodeAcknowledged": False,
			"component": component,
		})

	def update_reporting_task(self, task_id, updates):
		entity = self._get(f"reporting-tasks/{task_id}")
		component = entity["component"]
		if "properties" in updates and isinstance(updates["properties"], dict):
			merged = dict(component.get("properties") or {})
			merged.update(updates["properties"])
			updates = dict(updates, properties=merged)
		component.update(updates)
		return self._put(f"reporting-tasks/{task_id}", {"revision": entity["revision"], "component": component})

	def set_reporting_task_state(self, task_id, state, version):
		state = state.upper()
		if state not in ("RUNNING", "STOPPED", "DISABLED"):
			raise NiFiError("state must be RUNNING, STOPPED or DISABLED")
		return self._put(f"reporting-tasks/{task_id}/run-status", {"revision": {"version": version}, "state": state})

	def delete_reporting_task(self, task_id, version):
		return self._delete(f"reporting-tasks/{task_id}", params={"version": version, "disconnectedNodeAcknowledged": "false"})

	def list_flow_analysis_rules(self):
		return self._get("controller/flow-analysis-rules")

	def create_flow_analysis_rule(self, rule_type, bundle_group, bundle_artifact, bundle_version, name=None, properties=None):
		component = {
			"type": rule_type,
			"bundle": {"group": bundle_group, "artifact": bundle_artifact, "version": bundle_version},
		}
		if name:
			component["name"] = name
		if properties:
			component["properties"] = properties
		return self._post("controller/flow-analysis-rules", {
			"revision": {"version": 0},
			"disconnectedNodeAcknowledged": False,
			"component": component,
		})

	def update_flow_analysis_rule(self, rule_id, updates):
		entity = self._get(f"controller/flow-analysis-rules/{rule_id}")
		component = entity["component"]
		if "properties" in updates and isinstance(updates["properties"], dict):
			merged = dict(component.get("properties") or {})
			merged.update(updates["properties"])
			updates = dict(updates, properties=merged)
		component.update(updates)
		return self._put(f"controller/flow-analysis-rules/{rule_id}", {"revision": entity["revision"], "component": component})

	def set_flow_analysis_rule_enabled(self, rule_id, enabled, version):
		return self._put(f"controller/flow-analysis-rules/{rule_id}/run-status", {
			"revision": {"version": version},
			"state": "ENABLED" if enabled else "DISABLED",
		})

	def delete_flow_analysis_rule(self, rule_id, version):
		return self._delete(f"controller/flow-analysis-rules/{rule_id}", params={"version": version, "disconnectedNodeAcknowledged": "false"})

	def list_registry_clients(self):
		return self._get("controller/registry-clients")

	def list_parameter_providers(self):
		return self._get("flow/parameter-providers")

	def list_counters(self):
		return self._get("counters")

	def list_connectors(self):
		return self._get("flow/connectors")
