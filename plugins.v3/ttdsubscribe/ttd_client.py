"""
TgtoDrive (TTD) OpenAPI 客户端。

接口依据 TTD 官方 OpenAPI 文档（「实用工具 → OpenAPI」）：
- 认证：``Authorization: Bearer <OpenAPI 令牌>``，业务路径保持 ``/api/...``
- ``GET  /api/media/capabilities``        当前可用来源
- ``POST /api/media/resources/search``    检索影视资源
- ``POST /api/media/resources/transfer``  转存分享 / 解锁 resolve 资源
- ``POST /api/media/resources/offline``   提交磁力 / ED2K 离线

仅使用标准库 urllib，不引入额外依赖。
"""

from __future__ import annotations

import json
import socket
import urllib.error
import urllib.request
from typing import Any, Optional


class TtdApiError(Exception):
    """TTD 接口调用失败（网络错误、HTTP 错误或业务 success=false）。"""

    def __init__(
        self,
        message: str,
        *,
        status: Optional[int] = None,
        code: Optional[str] = None,
        retry_after: Optional[int] = None,
        payload: Optional[dict] = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.status = status
        self.code = code
        self.retry_after = retry_after
        self.payload = payload or {}

    def __str__(self) -> str:
        extras = []
        if self.code:
            extras.append(f"code={self.code}")
        if self.status:
            extras.append(f"HTTP {self.status}")
        if not extras:
            return self.message
        return f"{self.message}（{'，'.join(extras)}）"


def _loads(raw: str) -> Optional[dict]:
    if not raw:
        return None
    try:
        data = json.loads(raw)
    except ValueError:
        return None
    return data if isinstance(data, dict) else None


class TtdClient:
    """TgtoDrive OpenAPI 的最小同步客户端。"""

    CAPABILITIES_PATH = "/api/media/capabilities"
    SEARCH_PATH = "/api/media/resources/search"
    TRANSFER_PATH = "/api/media/resources/transfer"
    OFFLINE_PATH = "/api/media/resources/offline"

    def __init__(self, base_url: str, token: str, timeout: float = 30) -> None:
        base = str(base_url or "").strip().rstrip("/")
        if not base:
            raise ValueError("TTD 地址不能为空")
        if not base.lower().startswith(("http://", "https://")):
            base = "http://" + base
        self.base_url = base
        self.token = str(token or "").strip()
        self.timeout = float(timeout or 30)

    # ------------------------------------------------------------------ 基础请求
    def _error_from(self, status: Optional[int], payload: Optional[dict], headers: Any = None) -> TtdApiError:
        payload = payload or {}
        message = str(payload.get("error") or payload.get("message") or f"TTD 返回 HTTP {status}")
        code = payload.get("code")
        retry_after = payload.get("retry_after")
        if retry_after is None and headers is not None:
            try:
                header_value = headers.get("Retry-After")
                if header_value is not None:
                    retry_after = int(str(header_value).strip())
            except (TypeError, ValueError):
                retry_after = None
        return TtdApiError(
            message,
            status=status,
            code=str(code) if code is not None else None,
            retry_after=int(retry_after) if retry_after is not None else None,
            payload=payload,
        )

    def _request(self, method: str, path: str, body: Optional[dict] = None) -> dict:
        url = self.base_url + path
        headers = {
            "Authorization": f"Bearer {self.token}",
            "Accept": "application/json",
        }
        data = None
        if body is not None:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
        request = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                status = response.status
                raw = response.read().decode("utf-8", errors="replace")
        except urllib.error.HTTPError as exc:
            status = exc.code
            try:
                raw = exc.read().decode("utf-8", errors="replace") if exc.fp else ""
            except Exception:  # noqa: BLE001 - 读取错误体失败不影响错误构造
                raw = ""
            raise self._error_from(status, _loads(raw), exc.headers) from exc
        except (urllib.error.URLError, socket.timeout, TimeoutError, OSError) as exc:
            reason = getattr(exc, "reason", exc)
            raise TtdApiError(f"无法连接 TTD（{self.base_url}）：{reason}") from exc

        payload = _loads(raw)
        if payload is None:
            raise TtdApiError(f"TTD 返回了非 JSON 响应（HTTP {status}）", status=status)
        if payload.get("success") is False:
            raise self._error_from(status, payload)
        return payload

    # ------------------------------------------------------------------ 业务接口
    def capabilities(self) -> dict:
        """获取当前可用的影视来源与能力（``data`` 部分）。"""
        payload = self._request("GET", self.CAPABILITIES_PATH)
        data = payload.get("data")
        return data if isinstance(data, dict) else {}

    def search(
        self,
        *,
        title: str,
        media_type: str = "movie",
        year: Optional[str] = None,
        season: Optional[int] = None,
        episode: Optional[int] = None,
        tmdb_id: Optional[int] = None,
        aliases: Optional[list[str]] = None,
        provider: Optional[str] = None,
        sources: Optional[list[str]] = None,
    ) -> dict:
        """检索影视资源，返回 ``data``（含 ``items`` 与 ``errors``）。"""
        body: dict[str, Any] = {
            "title": str(title),
            "media_type": "tv" if str(media_type).lower() == "tv" else "movie",
        }
        if year:
            body["year"] = str(year)
        if season is not None:
            body["season"] = int(season)
        if episode is not None:
            body["episode"] = int(episode)
        if tmdb_id:
            body["tmdb_id"] = int(tmdb_id)
        if aliases:
            body["aliases"] = [str(alias) for alias in aliases][:10]
        if provider:
            body["provider"] = str(provider).lower()
        if sources:
            body["sources"] = [str(source) for source in sources]
        payload = self._request("POST", self.SEARCH_PATH, body)
        data = payload.get("data")
        return data if isinstance(data, dict) else {"items": data or []}

    def transfer_share(self, *, source: str, provider: str, share_url: str) -> dict:
        """转存普通分享链接（含磁力/ED2K 的兼容入口）。"""
        body = {"source": str(source), "provider": str(provider).lower(), "share_url": str(share_url)}
        payload = self._request("POST", self.TRANSFER_PATH, body)
        data = payload.get("data")
        return data if isinstance(data, dict) else {}

    def transfer_resolve(
        self,
        *,
        source: str,
        provider: str,
        resolve_id: str,
        max_points: int,
    ) -> dict:
        """解锁并转存 resolve 资源；``confirmed=True`` 表示用户已授权自动解锁。"""
        body = {
            "source": str(source),
            "provider": str(provider).lower(),
            "resolve_id": str(resolve_id),
            "max_points": int(max_points),
            "confirmed": True,
        }
        payload = self._request("POST", self.TRANSFER_PATH, body)
        data = payload.get("data")
        return data if isinstance(data, dict) else {}

    def offline(self, *, source: str, provider: str, link: str) -> dict:
        """提交磁力 / ED2K 离线下载到目标网盘。"""
        body = {"source": str(source), "provider": str(provider).lower(), "link": str(link)}
        payload = self._request("POST", self.OFFLINE_PATH, body)
        data = payload.get("data")
        return data if isinstance(data, dict) else {}
