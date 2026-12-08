"""Template resources (sync + async)."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Mapping, Sequence
from typing import Any, Dict, List, Optional

from ._client import _AsyncHTTP, _SyncHTTP, compact, merge_body, merge_query
from .errors import TemplateBuildError, WaitTimeout
from .types import Grant, ListResult, Template, TemplateBuild

Extra = Optional[Mapping[str, Any]]
_BUILD_TIMEOUT = 120.0


def _build_body(
    name: Optional[str],
    image: Optional[str],
    dockerfile: Optional[str],
    cpu_count: int,
    memory_mb: int,
    disk_size_gb: int,
    start_cmd: Optional[str],
    ready_cmd: Optional[str],
    region: Optional[str],
    log_paths: Optional[Sequence[str]],
    description: Optional[str],
) -> Dict[str, Any]:
    if bool(image) == bool(dockerfile):
        raise ValueError("pass exactly one of image= or dockerfile=")
    if log_paths is not None and len(log_paths) > 8:
        raise ValueError("log_paths accepts at most 8 entries")
    return compact(
        {
            "name": name,
            "image": image,
            "dockerfile": dockerfile,
            "cpuCount": cpu_count,
            "memoryMB": memory_mb,
            "diskSizeGB": disk_size_gb,
            "startCmd": start_cmd,
            "readyCmd": ready_cmd,
            "region": region,
            "logPaths": list(log_paths) if log_paths is not None else None,
            "description": description,
        }
    )


def _grant_body(perm: str, expires_at: Optional[str], reason: Optional[str]) -> Dict[str, Any]:
    if perm not in ("read", "write"):
        raise ValueError("perm must be 'read' or 'write'")
    return compact({"perm": perm, "expires_at": expires_at, "reason": reason})


def _templates_of(data: Any) -> ListResult[Template]:
    rows = data.get("templates", []) if isinstance(data, dict) else (data or [])
    more = bool(data.get("hasMore", False)) if isinstance(data, dict) else False
    return ListResult((Template.from_dict(t) for t in rows), has_more=more, raw=data)


def _build_timeout(request_timeout: Optional[float]) -> float:
    return _BUILD_TIMEOUT if request_timeout is None else float(request_timeout)


def _settled(tpl: Template) -> bool:
    return tpl.status in ("ready", "error")


def _need_id(kind: str, value: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{kind} must be a non-empty string")
    return value


class Templates:
    def __init__(self, http: _SyncHTTP) -> None:
        self._http = http

    def build(
        self,
        *,
        name: Optional[str] = None,
        image: Optional[str] = None,
        dockerfile: Optional[str] = None,
        cpu_count: int = 1,
        memory_mb: int = 2048,
        disk_size_gb: int = 20,
        start_cmd: Optional[str] = None,
        ready_cmd: Optional[str] = None,
        region: Optional[str] = None,
        log_paths: Optional[Sequence[str]] = None,
        description: Optional[str] = None,
        request_timeout: Optional[float] = None,
        extra_body: Extra = None,
        extra_query: Extra = None,
    ) -> TemplateBuild:
        body = _build_body(
            name,
            image,
            dockerfile,
            cpu_count,
            memory_mb,
            disk_size_gb,
            start_cmd,
            ready_cmd,
            region,
            log_paths,
            description,
        )
        return TemplateBuild.from_dict(
            self._http.json(
                "POST",
                "/templates/build",
                body=merge_body(body, extra_body),
                params=merge_query(None, extra_query),
                timeout=_build_timeout(request_timeout),
            )
        )

    def wait_ready(self, template_id: str, *, timeout: float = 600, interval: float = 5) -> Template:
        template_id = _need_id("template_id", template_id)
        deadline = time.monotonic() + timeout
        while True:
            tpl = self.get(template_id)
            if tpl.status == "ready":
                return tpl
            if tpl.status == "error":
                raise TemplateBuildError(template_id, tpl.build_error, tpl)
            if time.monotonic() >= deadline:
                raise WaitTimeout(f"template {template_id} still {tpl.status} after {timeout:g}s")
            time.sleep(min(interval, max(0.0, deadline - time.monotonic())))

    def list(self, *, extra_query: Extra = None) -> ListResult[Template]:
        """The account's templates: a list that also carries ``.has_more`` and ``.raw``."""
        return _templates_of(
            self._http.json("GET", "/templates", params=merge_query(None, extra_query), retry=True)
        )

    def shared(self) -> List[Template]:
        return _templates_of(self._http.json("GET", "/templates/shared", retry=True))

    def get(self, template_id: str) -> Template:
        template_id = _need_id("template_id", template_id)
        return Template.from_dict(self._http.json("GET", f"/templates/{template_id}", retry=True))

    def delete(self, template_id: str) -> None:
        template_id = _need_id("template_id", template_id)
        self._http.json("DELETE", f"/templates/{template_id}")

    def grant(
        self,
        template_id: str,
        user_id: str,
        *,
        perm: str = "read",
        expires_at: Optional[str] = None,
        reason: Optional[str] = None,
        extra_body: Extra = None,
        extra_query: Extra = None,
    ) -> Grant:
        template_id = _need_id("template_id", template_id)
        body = _grant_body(perm, expires_at, reason)
        return Grant.from_dict(
            self._http.json(
                "PUT",
                f"/templates/{template_id}/grants/{user_id}",
                body=merge_body(body, extra_body),
                params=merge_query(None, extra_query),
            )
        )

    def grants(self, template_id: str) -> List[Grant]:
        template_id = _need_id("template_id", template_id)
        return [
            Grant.from_dict(g)
            for g in (self._http.json("GET", f"/templates/{template_id}/grants", retry=True) or [])
        ]

    def revoke(self, template_id: str, user_id: str) -> None:
        template_id = _need_id("template_id", template_id)
        self._http.json("DELETE", f"/templates/{template_id}/grants/{user_id}")


class AsyncTemplates:
    def __init__(self, http: _AsyncHTTP) -> None:
        self._http = http

    async def build(
        self,
        *,
        name: Optional[str] = None,
        image: Optional[str] = None,
        dockerfile: Optional[str] = None,
        cpu_count: int = 1,
        memory_mb: int = 2048,
        disk_size_gb: int = 20,
        start_cmd: Optional[str] = None,
        ready_cmd: Optional[str] = None,
        region: Optional[str] = None,
        log_paths: Optional[Sequence[str]] = None,
        description: Optional[str] = None,
        request_timeout: Optional[float] = None,
        extra_body: Extra = None,
        extra_query: Extra = None,
    ) -> TemplateBuild:
        body = _build_body(
            name,
            image,
            dockerfile,
            cpu_count,
            memory_mb,
            disk_size_gb,
            start_cmd,
            ready_cmd,
            region,
            log_paths,
            description,
        )
        return TemplateBuild.from_dict(
            await self._http.json(
                "POST",
                "/templates/build",
                body=merge_body(body, extra_body),
                params=merge_query(None, extra_query),
                timeout=_build_timeout(request_timeout),
            )
        )

    async def wait_ready(self, template_id: str, *, timeout: float = 600, interval: float = 5) -> Template:
        template_id = _need_id("template_id", template_id)
        deadline = time.monotonic() + timeout
        while True:
            tpl = await self.get(template_id)
            if tpl.status == "ready":
                return tpl
            if tpl.status == "error":
                raise TemplateBuildError(template_id, tpl.build_error, tpl)
            if time.monotonic() >= deadline:
                raise WaitTimeout(f"template {template_id} still {tpl.status} after {timeout:g}s")
            await asyncio.sleep(min(interval, max(0.0, deadline - time.monotonic())))

    async def list(self, *, extra_query: Extra = None) -> ListResult[Template]:
        """The account's templates: a list that also carries ``.has_more`` and ``.raw``."""
        return _templates_of(
            await self._http.json("GET", "/templates", params=merge_query(None, extra_query), retry=True)
        )

    async def shared(self) -> List[Template]:
        return _templates_of(await self._http.json("GET", "/templates/shared", retry=True))

    async def get(self, template_id: str) -> Template:
        template_id = _need_id("template_id", template_id)
        return Template.from_dict(await self._http.json("GET", f"/templates/{template_id}", retry=True))

    async def delete(self, template_id: str) -> None:
        template_id = _need_id("template_id", template_id)
        await self._http.json("DELETE", f"/templates/{template_id}")

    async def grant(
        self,
        template_id: str,
        user_id: str,
        *,
        perm: str = "read",
        expires_at: Optional[str] = None,
        reason: Optional[str] = None,
        extra_body: Extra = None,
        extra_query: Extra = None,
    ) -> Grant:
        template_id = _need_id("template_id", template_id)
        body = _grant_body(perm, expires_at, reason)
        return Grant.from_dict(
            await self._http.json(
                "PUT",
                f"/templates/{template_id}/grants/{user_id}",
                body=merge_body(body, extra_body),
                params=merge_query(None, extra_query),
            )
        )

    async def grants(self, template_id: str) -> List[Grant]:
        template_id = _need_id("template_id", template_id)
        rows = await self._http.json("GET", f"/templates/{template_id}/grants", retry=True)
        return [Grant.from_dict(g) for g in (rows or [])]

    async def revoke(self, template_id: str, user_id: str) -> None:
        template_id = _need_id("template_id", template_id)
        await self._http.json("DELETE", f"/templates/{template_id}/grants/{user_id}")
