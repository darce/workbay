"""FastMCP adapters loaded only when publishing handoff tools."""

from __future__ import annotations

from typing import Any

from fastmcp.tools import FunctionTool, ToolResult
from pydantic import PrivateAttr

from . import api


class _UnknownArgumentFunctionTool(FunctionTool):
    """Return a typed hint when an MCP call includes an unknown argument."""

    _content_carrier: api.MCPContentCarrier = PrivateAttr(default=api._MCP_CONTENT_CARRIER_BOTH)

    async def run(self, arguments: dict[str, Any]) -> ToolResult:
        properties = self.parameters.get("properties", {})
        unknown = sorted(set(arguments) - set(properties))
        if unknown:
            payload = api._unknown_argument_envelope(
                tool=self.name,
                argument=unknown[0],
                allowed_arguments=properties,
                aliases={"include_archived": "exclude_archived"},
            )
            result = (
                api._structured_only_result(payload)
                if self._content_carrier == api._MCP_CONTENT_CARRIER_STRUCTURED
                else payload
            )
            return self.convert_result(result)
        return await super().run(arguments)


class _CancellableFunctionTool(FunctionTool):
    """FunctionTool whose MCP dispatch lets a cancelled request abandon the worker."""

    async def run(self, arguments: dict[str, Any]) -> ToolResult:
        token = api._MCP_CANCEL_BRIDGE_ACTIVE.set(True)
        try:
            return await super().run(arguments)
        finally:
            api._MCP_CANCEL_BRIDGE_ACTIVE.reset(token)
