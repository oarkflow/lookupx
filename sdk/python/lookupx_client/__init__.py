"""LookupX Python client (urllib only, no dependencies).

See docs/http-api.md in the server repository for the full query DSL.
Queries are plain dicts in the wire JSON form, e.g.
{"type": "match", "field": "title", "text": "wireless", "verbose": True}.
"""

from __future__ import annotations

import json
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Dict, List, Mapping, Optional

__all__ = ["LookupXClient", "LookupXError"]
__version__ = "0.1.0"


class LookupXError(Exception):
    """Server error model: {ok:false,status,error:{code,message,request_id}}."""

    def __init__(self, status: int, code: str, message: str, request_id: str = ""):
        super().__init__(f"lookupx: {status} {code}: {message} (request_id {request_id})")
        self.status = status
        self.code = code
        self.message = message
        self.request_id = request_id


class LookupXClient:
    def __init__(self, base_url: str = "http://127.0.0.1:8089", api_key: str = "", timeout: float = 30.0):
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.timeout = timeout

    def _request(self, method: str, path: str, body: Any = None, content_type: str = "application/json") -> Any:
        data = None
        headers = {}
        if body is not None:
            data = body if isinstance(body, (bytes, str)) else json.dumps(body)
            if isinstance(data, str):
                data = data.encode("utf-8")
            headers["Content-Type"] = content_type
        if self.api_key:
            headers["X-API-Key"] = self.api_key
        req = urllib.request.Request(self.base_url + path, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                raw = resp.read()
        except urllib.error.HTTPError as e:
            raw = e.read()
            code, message, request_id = "", raw.decode("utf-8", "replace"), ""
            try:
                env = json.loads(raw)
                err = env.get("error") or {}
                code = err.get("code", "")
                message = err.get("message", message)
                request_id = err.get("request_id", "")
            except (ValueError, AttributeError):
                pass
            raise LookupXError(e.code, code, message, request_id) from None
        if not raw:
            return None
        return json.loads(raw)

    @staticmethod
    def _esc(value: str) -> str:
        return urllib.parse.quote(str(value), safe="")

    def health(self) -> None:
        self._request("GET", "/healthz")

    def create_index(self, index_id: str, fields: Optional[Mapping[str, Any]] = None,
                     replace: bool = False, schema: str = "") -> None:
        body: Dict[str, Any] = {"id": index_id}
        if replace:
            body["replace"] = True
        if fields:
            body["config"] = {"schema": {"fields": dict(fields)}}
        elif schema:
            body["schema"] = schema
        self._request("POST", "/v1/indexes", body)

    def delete_index(self, index_id: str) -> None:
        self._request("DELETE", f"/v1/indexes/{self._esc(index_id)}")

    def list_indexes(self) -> Dict[str, Any]:
        return self._request("GET", "/v1/indexes")

    def index_doc(self, index: str, doc_id: str, doc: Mapping[str, Any]) -> None:
        self._request("PUT", f"/v1/indexes/{self._esc(index)}/docs/{self._esc(doc_id)}", dict(doc))

    def get_doc(self, index: str, doc_id: str) -> Dict[str, Any]:
        out = self._request("GET", f"/v1/indexes/{self._esc(index)}/docs/{self._esc(doc_id)}")
        return out["doc"]

    def update_doc(self, index: str, doc_id: str, patch: Mapping[str, Any]) -> None:
        self._request("PATCH", f"/v1/indexes/{self._esc(index)}/docs/{self._esc(doc_id)}", dict(patch))

    def delete_doc(self, index: str, doc_id: str) -> None:
        self._request("DELETE", f"/v1/indexes/{self._esc(index)}/docs/{self._esc(doc_id)}")

    def bulk(self, index: str, docs: Mapping[str, Mapping[str, Any]]) -> Dict[str, Any]:
        ndjson = "\n".join(json.dumps({"_id": doc_id, "doc": dict(doc)}) for doc_id, doc in docs.items())
        return self._request("POST", f"/v1/indexes/{self._esc(index)}/bulk", ndjson, "application/x-ndjson")

    def search(self, index: str, query: Mapping[str, Any]) -> Dict[str, Any]:
        return self._request("POST", f"/v1/indexes/{self._esc(index)}/search", dict(query))

    def count(self, index: str, query: Mapping[str, Any]) -> int:
        return self._request("POST", f"/v1/indexes/{self._esc(index)}/count", dict(query))["count"]

    def delete_by_query(self, index: str, query: Mapping[str, Any]) -> int:
        return self._request("POST", f"/v1/indexes/{self._esc(index)}/delete-by-query", dict(query))["deleted"]

    def suggest(self, index: str, field: str, text: str, limit: int = 10) -> List[Dict[str, Any]]:
        out = self._request("POST", f"/v1/indexes/{self._esc(index)}/suggest",
                            {"field": field, "text": text, "limit": limit})
        return out["suggestions"]

    def analyze(self, index: str, field: str, text: str) -> List[Dict[str, Any]]:
        out = self._request("POST", f"/v1/indexes/{self._esc(index)}/analyze", {"field": field, "text": text})
        return out["tokens"]

    def register_percolator_query(self, index: str, query_id: str, query: Mapping[str, Any]) -> None:
        self._request("PUT", f"/v1/indexes/{self._esc(index)}/percolator/queries/{self._esc(query_id)}",
                      {"query": dict(query)})

    def delete_percolator_query(self, index: str, query_id: str) -> None:
        self._request("DELETE", f"/v1/indexes/{self._esc(index)}/percolator/queries/{self._esc(query_id)}")

    def percolator_match(self, index: str, doc: Mapping[str, Any]) -> List[str]:
        out = self._request("POST", f"/v1/indexes/{self._esc(index)}/percolator/match", {"doc": dict(doc)})
        return out["matches"]
