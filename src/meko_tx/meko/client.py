"""Meko client abstraction.

Meko is the shared context layer (MCP/HTTP). Meko-Tx treats Meko as the
source of context/lessons but keeps version authority in YugabyteDB.

Live endpoints/shapes are marked [VERIFY] and isolated here.
"""

from __future__ import annotations

from typing import Any, Protocol

import httpx
import json

from meko_tx.config import settings
from meko_tx.logging import get_logger
from meko_tx.meko.models import MekoPublishedMemory, MekoSearchResult, MekoSource
from meko_tx.models.domain import SourceType

log = get_logger(__name__)


class MekoClient(Protocol):
    async def context_search(
        self, *, datapack_id: str, query: str, top_k: int = 8
    ) -> MekoSearchResult: ...

    async def publish_memory(
        self,
        *,
        datapack_id: str,
        content: str,
        metadata: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
    ) -> MekoPublishedMemory: ...

    async def publish_lesson(
        self,
        *,
        datapack_id: str,
        content: str,
        metadata: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
    ) -> MekoPublishedMemory: ...

    async def close(self) -> None: ...


class LiveMekoClient:
    """Live Meko adapter.

    Supports two modes:
    - MCP (preferred): JSON-RPC streamable-HTTP endpoint (real Meko MCP server).
    - REST (fallback): [VERIFY] hypothetical REST shape for local/dev gateways.

    The MCP mode is used when an MCP endpoint is configured (MEKO_MCP_ENDPOINT)
    or when the base URL looks like an MCP endpoint.
    """

    def __init__(
        self,
        *,
        base_url: str | None = None,
        api_key: str | None = None,
        mcp_endpoint: str | None = None,
        timeout_seconds: float = 30.0,
        agent_id: str = "meko-tx",
    ) -> None:
        self.base_url = (base_url or settings.MEKO_BASE_URL).rstrip("/")
        self.mcp_endpoint = (mcp_endpoint or settings.MEKO_MCP_ENDPOINT or "").rstrip("/")
        self.api_key = api_key if api_key is not None else settings.MEKO_API_KEY
        self.timeout_seconds = timeout_seconds
        self.agent_id = agent_id
        self._conversation_id: str | None = None
        self._mcp_session_id: str | None = None
        self._initialized = False

        headers = {"Accept": "application/json"}
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"
        self._http = httpx.AsyncClient(base_url=self.base_url, headers=headers, timeout=timeout_seconds)

        mcp_headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
        }
        if self.api_key:
            mcp_headers["Authorization"] = f"Bearer {self.api_key}"
        self._mcp_http = httpx.AsyncClient(headers=mcp_headers, timeout=timeout_seconds)

    @property
    def _use_mcp(self) -> bool:
        ep = self.mcp_endpoint or self.base_url
        return bool(self.mcp_endpoint) or ep.endswith("/mcp")

    @property
    def _mcp_url(self) -> str:
        return self.mcp_endpoint or self.base_url

    async def close(self) -> None:
        await self._http.aclose()
        await self._mcp_http.aclose()

    # ---- MCP JSON-RPC helpers ----

    async def _mcp_post(self, msg: dict[str, Any]) -> tuple[httpx.Response, list[dict[str, Any]]]:
        headers = {}
        if self._mcp_session_id:
            headers["Mcp-Session-Id"] = self._mcp_session_id
        resp = await self._mcp_http.post(self._mcp_url, json=msg, headers=headers)
        resp.raise_for_status()
        sid = resp.headers.get("Mcp-Session-Id")
        if sid:
            self._mcp_session_id = sid
        messages: list[dict[str, Any]] = []
        ct = resp.headers.get("content-type", "")
        if "text/event-stream" in ct:
            for line in resp.text.splitlines():
                if line.startswith("data: "):
                    try:
                        messages.append(json.loads(line[6:]))
                    except Exception:
                        pass
        else:
            try:
                messages.append(resp.json())
            except Exception:
                pass
        return resp, messages

    async def _mcp_ensure_initialized(self) -> None:
        if self._initialized:
            return
        _resp, _msgs = await self._mcp_post({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "meko-tx", "version": "0.1.0"},
            },
        })
        try:
            await self._mcp_post({"jsonrpc": "2.0", "method": "notifications/initialized", "params": {}})
        except Exception:
            pass
        self._initialized = True

    async def _mcp_call_tool(self, name: str, arguments: dict[str, Any]) -> Any:
        await self._mcp_ensure_initialized()
        _resp, msgs = await self._mcp_post({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {"name": name, "arguments": arguments},
        })
        for m in msgs:
            if not isinstance(m, dict):
                continue
            if "error" in m and m["error"]:
                raise RuntimeError(f"Meko MCP error calling {name}: {m['error']}")
            result = m.get("result")
            if not isinstance(result, dict):
                continue
            if result.get("isError"):
                texts = [c.get("text", "") for c in result.get("content", []) if isinstance(c, dict)]
                raise RuntimeError(f"Meko MCP tool {name} error: {' '.join(texts)[:500]}")
            sc = result.get("structuredContent")
            if sc is not None:
                return sc
            for c in result.get("content", []):
                if isinstance(c, dict) and c.get("type") == "text":
                    txt = c.get("text", "")
                    try:
                        return json.loads(txt)
                    except Exception:
                        return txt
        return None

    async def _mcp_ensure_conversation(self, datapack_id: str) -> str:
        if self._conversation_id:
            return self._conversation_id
        res = await self._mcp_call_tool("conversation_create", {
            "agent_id": self.agent_id,
            "title": "meko-tx session",
            "datapack_id": datapack_id,
        })
        conv_id = None
        if isinstance(res, dict):
            conv_id = res.get("id") or res.get("conversation_id")
        if not conv_id:
            raise RuntimeError(f"Meko conversation_create returned no id: {res}")
        self._conversation_id = str(conv_id)
        return self._conversation_id

    # ---- Public API ----

    async def context_search(self, *, datapack_id: str, query: str, top_k: int = 8) -> MekoSearchResult:
        if self._use_mcp:
            return await self._context_search_mcp(datapack_id=datapack_id, query=query, top_k=top_k)
        # [VERIFY] REST endpoint name / request shape.
        payload = {"datapack_id": datapack_id, "query": query, "top_k": top_k}
        resp = await self._http.post("/v1/context/search", json=payload)
        resp.raise_for_status()
        data = resp.json()
        sources = [self._normalize_source(item) for item in _extract_list(data, "results", "sources", "items")]
        return MekoSearchResult(query=query, sources=sources, raw=data)

    async def _context_search_mcp(self, *, datapack_id: str, query: str, top_k: int) -> MekoSearchResult:
        conv_id = await self._mcp_ensure_conversation(datapack_id)
        res = await self._mcp_call_tool("context_search", {
            "query": query,
            "conversation_id": conv_id,
            "agent_id": self.agent_id,
            "datapack_id": datapack_id,
            "limit": top_k,
        })
        raw = res if isinstance(res, dict) else {"raw": res}
        sources: list[MekoSource] = []
        buckets = (raw.get("results") or {}) if isinstance(raw, dict) else {}
        for item in (buckets.get("memory") or []):
            if isinstance(item, dict):
                sources.append(self._normalize_mcp_memory(item))
        for item in (buckets.get("knowledge_base") or []):
            if isinstance(item, dict):
                sources.append(self._normalize_mcp_knowledge(item))
        conv_bucket = buckets.get("conversation") or {}
        if isinstance(conv_bucket, dict):
            for item in (conv_bucket.get("hits") or []):
                if isinstance(item, dict):
                    sources.append(self._normalize_mcp_conversation(item))
        return MekoSearchResult(query=query, sources=sources[:top_k], raw=raw)

    async def publish_memory(
        self,
        *,
        datapack_id: str,
        content: str,
        metadata: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
    ) -> MekoPublishedMemory:
        if self._use_mcp:
            return await self._publish_memory_mcp(datapack_id=datapack_id, content=content, metadata=metadata, idempotency_key=idempotency_key)
        # [VERIFY] REST endpoint name / request shape / idempotency behavior.
        payload: dict[str, Any] = {
            "datapack_id": datapack_id,
            "content": content,
            "metadata": metadata or {},
        }
        if idempotency_key:
            payload["idempotency_key"] = idempotency_key
        resp = await self._http.post("/v1/memories", json=payload)
        resp.raise_for_status()
        data = resp.json()
        source_id = str(data.get("memory_id") or data.get("id") or data.get("source_id") or "")
        if not source_id:
            raise ValueError(f"Meko publish_memory response missing id: {data}")
        return MekoPublishedMemory(meko_source_id=source_id, source_type=SourceType.MEMORY, raw=data)

    async def _publish_memory_mcp(
        self,
        *,
        datapack_id: str,
        content: str,
        metadata: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
    ) -> MekoPublishedMemory:
        conv_id = await self._mcp_ensure_conversation(datapack_id)
        meta = dict(metadata or {})
        if idempotency_key:
            meta.setdefault("idempotency_key", idempotency_key)
        args: dict[str, Any] = {
            "text": content,
            "conversation_id": conv_id,
            "agent_id": self.agent_id,
            "datapack_id": datapack_id,
            "metadata": json.dumps(meta, ensure_ascii=False),
        }
        res = await self._mcp_call_tool("memory_add", args)
        source_id = ""
        if isinstance(res, dict):
            results = res.get("results") or []
            if isinstance(results, list) and results:
                first = results[0] if isinstance(results[0], dict) else {}
                source_id = str(first.get("id") or first.get("memory_id") or "")
            if not source_id:
                source_id = str(res.get("id") or res.get("memory_id") or "")
        if not source_id:
            source_id = f"mcp-mem-{_slug(idempotency_key or content)[:48]}"
            log.warning("meko.mcp.publish.no_id", fallback=source_id)
        return MekoPublishedMemory(meko_source_id=source_id, source_type=SourceType.MEMORY, raw=res if isinstance(res, dict) else {"raw": res})

    async def publish_lesson(
        self,
        *,
        datapack_id: str,
        content: str,
        metadata: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
    ) -> MekoPublishedMemory:
        meta = dict(metadata or {})
        meta.setdefault("kind", "corrective_lesson")
        return await self.publish_memory(
            datapack_id=datapack_id,
            content=content,
            metadata=meta,
            idempotency_key=idempotency_key,
        )

    @staticmethod
    def _normalize_mcp_memory(item: dict[str, Any]) -> MekoSource:
        metadata = item.get("metadata") if isinstance(item.get("metadata"), dict) else {}
        return MekoSource(
            source_type=SourceType.MEMORY,
            source_id=str(item.get("id") or item.get("memory_id") or ""),
            title=None,
            snippet=str(item.get("memory") or item.get("text") or item.get("content") or ""),
            score=_maybe_float(item.get("score") if item.get("score") is not None else item.get("raw_similarity_score")),
            uri=None,
            metadata=metadata,
        )

    @staticmethod
    def _normalize_mcp_knowledge(item: dict[str, Any]) -> MekoSource:
        metadata = item.get("metadata") if isinstance(item.get("metadata"), dict) else {}
        return MekoSource(
            source_type=SourceType.DOCUMENT,
            source_id=str(item.get("id") or item.get("document_id") or item.get("source_id") or ""),
            title=item.get("title") or item.get("filename"),
            snippet=str(item.get("content") or item.get("text") or item.get("snippet") or ""),
            score=_maybe_float(item.get("score")),
            uri=item.get("uri") or item.get("url"),
            metadata=metadata,
        )

    @staticmethod
    def _normalize_mcp_conversation(item: dict[str, Any]) -> MekoSource:
        metadata = item.get("metadata") if isinstance(item.get("metadata"), dict) else {}
        return MekoSource(
            source_type=SourceType.MESSAGE,
            source_id=str(item.get("id") or item.get("message_id") or item.get("conversation_id") or ""),
            title=item.get("title"),
            snippet=str(item.get("content") or item.get("text") or item.get("snippet") or item.get("message") or ""),
            score=_maybe_float(item.get("score")),
            uri=None,
            metadata=metadata,
        )

    @staticmethod
    def _normalize_source(item: dict[str, Any]) -> MekoSource:
        # [VERIFY] field names for REST mode.
        source_type_raw = str(item.get("source_type") or item.get("type") or "MEMORY").upper()
        if source_type_raw not in SourceType.__members__:
            mapping = {
                "MEMORY": SourceType.MEMORY,
                "KNOWLEDGE": SourceType.DOCUMENT,
                "DOCUMENT": SourceType.DOCUMENT,
                "DOC": SourceType.DOCUMENT,
                "MESSAGE": SourceType.MESSAGE,
                "CONVERSATION": SourceType.MESSAGE,
                "CHAT": SourceType.MESSAGE,
            }
            source_type = mapping.get(source_type_raw, SourceType.MEMORY)
        else:
            source_type = SourceType(source_type_raw)

        source_id = str(item.get("source_id") or item.get("id") or item.get("memory_id") or "")
        if not source_id:
            raise ValueError(f"Meko search result missing source_id: {item}")
        return MekoSource(
            source_type=source_type,
            source_id=source_id,
            title=item.get("title"),
            snippet=str(item.get("snippet") or item.get("content") or item.get("text") or ""),
            score=_maybe_float(item.get("score")),
            uri=item.get("uri") or item.get("url"),
            metadata=item.get("metadata") if isinstance(item.get("metadata"), dict) else {},
        )


class MockMekoClient:
    """Deterministic in-process mock (no network). Used when MEKO_MODE=mock."""

    async def context_search(self, *, datapack_id: str, query: str, top_k: int = 8) -> MekoSearchResult:
        return MekoSearchResult(query=query, sources=[])

    async def publish_memory(
        self,
        *,
        datapack_id: str,
        content: str,
        metadata: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
    ) -> MekoPublishedMemory:
        from uuid import uuid4

        mid = f"mock-{idempotency_key}" if idempotency_key else f"mock-{uuid4()}"
        return MekoPublishedMemory(meko_source_id=mid, source_type=SourceType.MEMORY, raw={"datapack_id": datapack_id, "metadata": metadata or {}})

    async def publish_lesson(
        self,
        *,
        datapack_id: str,
        content: str,
        metadata: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
    ) -> MekoPublishedMemory:
        return await self.publish_memory(datapack_id=datapack_id, content=content, metadata=metadata, idempotency_key=idempotency_key)

    async def close(self) -> None:
        return None


def build_meko_client() -> MekoClient:
    if settings.is_live_meko:
        log.info("meko.client.live", base_url=settings.MEKO_BASE_URL, mcp_endpoint=getattr(settings, "MEKO_MCP_ENDPOINT", None))
        return LiveMekoClient(mcp_endpoint=getattr(settings, "MEKO_MCP_ENDPOINT", None))
    log.info("meko.client.mock")
    return MockMekoClient()


def _extract_list(data: Any, *keys: str) -> list[dict[str, Any]]:
    if isinstance(data, list):
        return [x for x in data if isinstance(x, dict)]
    if isinstance(data, dict):
        for key in keys:
            value = data.get(key)
            if isinstance(value, list):
                return [x for x in value if isinstance(x, dict)]
    return []


def _maybe_float(value: Any) -> float | None:
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _slug(value: str) -> str:
    out = []
    for ch in value.lower():
        out.append(ch if ch.isalnum() else "-")
    slug = "".join(out).strip("-")
    while "--" in slug:
        slug = slug.replace("--", "-")
    return slug or "item"
