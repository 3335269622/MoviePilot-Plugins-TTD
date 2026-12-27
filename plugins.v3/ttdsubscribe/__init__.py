"""
TTD 搜索转存（MoviePilot V3 插件）。

通过 TgtoDrive (TTD) OpenAPI 按关键词搜索网盘资源（默认全部可用来源：REO / 观影 /
插件影视站点，也可在配置里限定来源），把候选列表回复到微信等 MoviePilot 渠道或远程
命令，由用户回复序号后再转存到目标网盘（115 / 123 / 光鸭）。本插件不包含订阅自动
追更功能，只做「关键词搜索 → 选择 → 转存」。
"""

from __future__ import annotations

import re
import threading
import time
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

from fastapi import Body

from app.schemas.types import EventType, MessageType
from app.sdk.events import Event, eventmanager
from app.sdk.logging import logger
from app.sdk.plugin import _PluginBase

from .matcher import (
    Candidate,
    as_int,
    effective_link_type,
    flatten_items,
    format_episodes,
    item_complete,
    item_coverage,
    parse_list,
    rank_candidates,
)
from .ttd_client import TtdApiError, TtdClient

HISTORY_LIMIT = 100
DISPLAY_HISTORY_ROWS = 15
PROVIDER_LABELS = {"115": "115网盘", "123": "123云盘", "guangya": "光鸭云盘"}
# 渠道关键词搜索：默认不响应这些网页/推送渠道的纯文本，避免干扰 Web 端交互
CHAT_IGNORED_CHANNELS = {"Web", "WebAgent", "WebPush", "AppPush"}
CHAT_CANCEL_WORDS = {"取消", "取消搜索", "不存了", "算了"}


class TtdSubscribe(_PluginBase):
    """TTD 关键词搜索转存。"""

    plugin_name = "TTD 搜索转存"
    plugin_desc = (
        "通过 TgtoDrive (TTD) OpenAPI 按关键词搜索网盘资源并转存到 115/123/光鸭："
        "在微信等 MoviePilot 渠道直接发片名（或 /ttd 片名）即可搜索 TTD 全部可用来源"
        "（REO/观影/插件站点），回复候选列表后按序号转存或取消；同时提供搜索/转存/历史 API。"
        "不做订阅自动追更。"
    )
    plugin_icon = "clouddisk.png"
    plugin_color = "#7B61FF"
    plugin_version = "2.0.0"
    plugin_author = "local"
    author_url = ""
    plugin_config_prefix = "ttdsubscribe_"
    plugin_order = 60
    auth_level = 1

    defaults: Dict[str, Any] = {
        "enabled": False,
        "ttd_url": "",
        "ttd_token": "",
        "provider": "115",
        "sources": "",
        "auto_unlock": False,
        "max_points": 0,
        "prefer_keywords": "4K,2160p,REMUX,杜比",
        "chat_search": True,
        "chat_channels": "",
        "chat_result_count": 5,
        "chat_media_type": "auto",
        "chat_timeout": 10,
    }

    def __init__(self) -> None:
        super().__init__()
        self._cfg: Dict[str, Any] = dict(self.defaults)
        self._quota_block_until = 0.0
        self._chat_sessions: Dict[str, Dict[str, Any]] = {}
        self._chat_lock = threading.Lock()

    # ================================================================== 生命周期
    def init_plugin(self, config: Optional[Dict[str, Any]] = None) -> None:
        """加载配置（忽略旧版本遗留的订阅相关字段）。"""
        merged: Dict[str, Any] = dict(self.defaults)
        if config:
            for key, value in config.items():
                if value is not None and key in merged:
                    merged[key] = value

        for key in ("enabled", "auto_unlock", "chat_search"):
            merged[key] = bool(merged.get(key))
        merged["max_points"] = max(0, self._safe_int(merged.get("max_points"), 0))
        merged["chat_result_count"] = min(10, max(1, self._safe_int(merged.get("chat_result_count"), 5)))
        merged["chat_timeout"] = min(120, max(1, self._safe_int(merged.get("chat_timeout"), 10)))
        chat_media_type = str(merged.get("chat_media_type") or "auto").strip().lower()
        merged["chat_media_type"] = chat_media_type if chat_media_type in ("auto", "movie", "tv") else "auto"
        merged["chat_channels"] = ",".join(parse_list(merged.get("chat_channels")))
        merged["ttd_url"] = str(merged.get("ttd_url") or "").strip().rstrip("/")
        merged["ttd_token"] = str(merged.get("ttd_token") or "").strip()
        provider = str(merged.get("provider") or "115").strip().lower()
        merged["provider"] = provider if provider in PROVIDER_LABELS else "115"
        merged["sources"] = ",".join(parse_list(merged.get("sources")))
        merged["prefer_keywords"] = ",".join(parse_list(merged.get("prefer_keywords")))
        self._cfg = merged
        self._quota_block_until = 0.0
        logger.info(
            f"TTD 搜索转存 配置已加载：启用={self._cfg['enabled']}，"
            f"TTD={self._cfg['ttd_url'] or '未配置'}，目标网盘={self._cfg['provider']}"
        )

    def get_state(self) -> bool:
        """返回插件是否启用。"""
        return bool(self._cfg.get("enabled"))

    def stop_service(self) -> None:
        """停止插件时清理未完成的搜索会话。"""
        with self._chat_lock:
            self._chat_sessions.clear()

    def get_service(self) -> List[Dict[str, Any]]:
        """本插件不做订阅自动追更，不注册任何定时任务。"""
        return []

    @staticmethod
    def get_command() -> List[Dict[str, Any]]:
        """注册远程命令：/ttd 片名 搜索，/ttd 序号 转存。"""
        return [
            {
                "cmd": "/ttd",
                "event": EventType.PluginAction,
                "desc": "TTD 搜索：/ttd 片名 搜索资源，/ttd 序号 转存，/ttd 取消 放弃",
                "category": "搜索",
                "data": {"action": "ttd_chat"},
            },
        ]

    # ================================================================== 远程命令
    @eventmanager.register(EventType.PluginAction)
    def on_plugin_action(self, event: Event) -> None:
        """处理 ``/ttd 片名`` / ``/ttd 序号`` / ``/ttd 取消`` 远程命令。"""
        event_data = getattr(event, "event_data", None) or {}
        if not isinstance(event_data, dict):
            dump = getattr(event_data, "model_dump", None)
            event_data = dump() if callable(dump) else {}
        if event_data.get("action") != "ttd_chat":
            return
        channel = event_data.get("channel")
        userid = event_data.get("user")
        arg = str(event_data.get("arg_str") or "").strip()
        source = event_data.get("source")
        chat_id = event_data.get("original_chat_id") or event_data.get("chat_id")
        if not arg:
            self._chat_reply(
                channel, source, userid, chat_id, "TTD 搜索",
                "用法：/ttd 片名（如 /ttd 剑来）；搜索后回复 /ttd 序号 转存，/ttd 取消 放弃。",
            )
            return
        threading.Thread(
            target=self._handle_chat_text,
            args=(arg, channel, source, userid, chat_id),
            name="TtdChatSearch",
            daemon=True,
        ).start()

    # ================================================================== 渠道关键词搜索（微信等）
    @eventmanager.register(EventType.UserMessage)
    def on_user_message(self, event: Event) -> None:
        """监听渠道纯文本消息：发送片名关键词即搜索 TTD，回复序号即转存。"""
        data = getattr(event, "event_data", None) or {}
        if not isinstance(data, dict):
            dump = getattr(data, "model_dump", None)
            data = dump() if callable(dump) else {}
        text = str(data.get("text") or "").strip()
        if not text or text.startswith("/"):
            return
        if not self.get_state() or not self._cfg.get("chat_search"):
            return
        channel = data.get("channel")
        userid = data.get("userid")
        channel_name = self._channel_name(channel)
        if not channel_name or userid is None:
            return
        if not self._chat_channel_allowed(channel_name):
            return
        if (
            len(text) > 60
            or "\n" in text
            or "\r" in text
            or "http://" in text
            or "https://" in text
        ):
            return
        threading.Thread(
            target=self._handle_chat_text,
            args=(text, channel, data.get("source"), userid, data.get("chat_id")),
            name="TtdChatSearch",
            daemon=True,
        ).start()

    @staticmethod
    def _channel_name(channel: Any) -> str:
        """把渠道枚举或字符串统一为渠道值文本。"""
        if channel is None:
            return ""
        return str(getattr(channel, "value", channel) or "").strip()

    def _chat_channel_allowed(self, channel_name: str) -> bool:
        """判断渠道是否允许触发关键词搜索。"""
        configured = parse_list(self._cfg.get("chat_channels"))
        if configured:
            return channel_name.lower() in {name.lower() for name in configured}
        return channel_name not in CHAT_IGNORED_CHANNELS

    def _chat_get_session(self, key: str) -> Optional[Dict[str, Any]]:
        """读取未过期的搜索结果会话。"""
        ttl = min(120, max(1, self._safe_int(self._cfg.get("chat_timeout"), 10))) * 60
        with self._chat_lock:
            session = self._chat_sessions.get(key)
            if not session:
                return None
            if time.time() - float(session.get("created") or 0) > ttl:
                self._chat_sessions.pop(key, None)
                return None
            return session

    def _chat_drop_session(self, key: str) -> None:
        with self._chat_lock:
            self._chat_sessions.pop(key, None)

    def _chat_reply(
        self,
        channel: Any,
        source: Any,
        userid: Any,
        chat_id: Any,
        title: str,
        text: str,
    ) -> None:
        """把搜索结果/转存结果回复到发起消息的原渠道会话。"""
        try:
            kwargs: Dict[str, Any] = {
                "mtype": MessageType.Plugin,
                "title": title,
                "text": text,
                "delivery_kind": "reply",
            }
            if channel is not None:
                kwargs["channel"] = channel
            if userid is not None:
                kwargs["userid"] = userid
            if source:
                kwargs["source"] = source
            if chat_id not in (None, ""):
                kwargs["original_chat_id"] = str(chat_id)
            self.post_message(**kwargs)
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"TTD 搜索转存 发送关键词搜索回复失败：{exc}")

    def _handle_chat_text(
        self,
        text: str,
        channel: Any,
        source: Any,
        userid: Any,
        chat_id: Any,
    ) -> None:
        """处理一条渠道文本：取消 / 回复序号转存 / 片名关键词搜索。"""
        text = str(text or "").strip()
        if not text:
            return
        channel_name = self._channel_name(channel)
        key = f"{channel_name}|{source or ''}|{userid}"
        session = self._chat_get_session(key)
        if text in CHAT_CANCEL_WORDS:
            if session:
                self._chat_drop_session(key)
                self._chat_reply(channel, source, userid, chat_id, "TTD 搜索", "已取消本次搜索结果。")
            return
        if session:
            match = re.match(r"^(?:转存|存|选|#)?\s*(\d{1,2})\s*(?:个|条|集)?$", text)
            if match:
                self._chat_select(key, int(match.group(1)), channel, source, userid, chat_id)
                return
        if not self.get_state():
            self._chat_reply(channel, source, userid, chat_id, "TTD 搜索", "插件未启用，请先在插件配置中启用。")
            return
        if not (self._cfg.get("ttd_url") and self._cfg.get("ttd_token")):
            self._chat_reply(channel, source, userid, chat_id, "TTD 搜索", "TTD 地址或 OpenAPI 令牌尚未配置。")
            return
        self._chat_search(text, channel, source, userid, chat_id, key)

    def _chat_search(
        self,
        keyword: str,
        channel: Any,
        source: Any,
        userid: Any,
        chat_id: Any,
        key: str,
    ) -> None:
        """按关键词搜索 TTD，保存候选并把前 N 条回复到渠道。"""
        provider = str(self._cfg.get("provider") or "115")
        label = PROVIDER_LABELS.get(provider, provider)
        try:
            client = self._client()
        except TtdApiError as exc:
            self._chat_reply(channel, source, userid, chat_id, "TTD 搜索", f"TTD 配置错误：{exc}")
            return
        mode = str(self._cfg.get("chat_media_type") or "auto")
        queries = ["movie", "tv"] if mode == "auto" else [mode]
        sources = parse_list(self._cfg.get("sources")) or None
        items: List[Dict[str, Any]] = []
        errors: List[str] = []
        for media_type in queries:
            try:
                data = client.search(title=keyword, media_type=media_type, provider=provider, sources=sources)
            except TtdApiError as exc:
                self._handle_api_error(exc)
                errors.append(f"{media_type}: {exc}")
                continue
            except Exception as exc:  # noqa: BLE001
                errors.append(f"{media_type}: {exc}")
                continue
            items.extend(flatten_items(data))
        if not items:
            hint = f"（{'；'.join(errors)[:120]}）" if errors else ""
            self._chat_reply(
                channel, source, userid, chat_id, "TTD 搜索",
                f"「{keyword}」未找到可转存到{label}的资源{hint}",
            )
            return
        ranked = rank_candidates(
            items,
            provider=provider,
            media_type="movie" if mode == "auto" else mode,
            prefer_keywords=parse_list(self._cfg.get("prefer_keywords")),
            allow_unlock=True,
            max_points=10 ** 9,
        )
        limit = min(10, max(1, self._safe_int(self._cfg.get("chat_result_count"), 5)))
        top = ranked[:limit]
        if not top:
            self._chat_reply(
                channel, source, userid, chat_id, "TTD 搜索",
                f"「{keyword}」共 {len(items)} 条结果，但都不支持转存到{label}或缺少链接。",
            )
            return
        entries: List[Dict[str, Any]] = []
        lines = [f"🔍「{keyword}」找到 {len(top)} 条资源（TTD 共返回 {len(items)} 条，目标：{label}）："]
        for idx, cand in enumerate(top, 1):
            item = dict(cand.item)
            # 自动模式按电影排序时不会计算 coverage，这里按条目自身的集数信息补算展示用区间
            coverage = cand.coverage if cand.coverage is not None else item_coverage(item)
            coverage_text = format_episodes(sorted(coverage)) if coverage else None
            complete = item_complete(item)
            entries.append(
                {
                    "item": item,
                    "link_type": cand.link_type,
                    "unlock_points": cand.unlock_points,
                    "coverage": coverage_text,
                    "complete": complete,
                }
            )
            lines.append(
                self._chat_result_line(idx, item, cand.link_type, cand.unlock_points, coverage_text, complete, provider)
            )
        timeout_min = min(120, max(1, self._safe_int(self._cfg.get("chat_timeout"), 10)))
        lines.append(f"回复序号（如 1）转存到{label}，回复「取消」放弃；{timeout_min} 分钟内有效。")
        with self._chat_lock:
            now = time.time()
            for stale in [k for k, v in self._chat_sessions.items() if now - float(v.get("created") or 0) > 7200]:
                self._chat_sessions.pop(stale, None)
            self._chat_sessions[key] = {
                "keyword": keyword,
                "created": now,
                "provider": provider,
                "entries": entries,
            }
        self._chat_reply(channel, source, userid, chat_id, f"TTD 搜索：{keyword}", "\n".join(lines))

    @staticmethod
    def _chat_result_line(
        index: int,
        item: Dict[str, Any],
        link_type: str,
        unlock_points: int,
        coverage: Optional[str],
        complete: bool,
        provider: str,
    ) -> str:
        """格式化单条搜索结果。"""
        title = str(item.get("title") or "未命名资源").strip()
        if len(title) > 46:
            title = title[:45] + "…"
        tags: List[str] = [f"{item.get('source') or '-'} → {PROVIDER_LABELS.get(provider, provider)}"]
        if link_type == "share":
            tags.append("分享直存")
        elif link_type == "resolve":
            tags.append(f"需解锁 {unlock_points} 积分")
        elif link_type == "magnet":
            tags.append("磁力离线")
        elif link_type == "ed2k":
            tags.append("ED2K 离线")
        size = str(item.get("size") or "").strip()
        if size:
            tags.append(size)
        if coverage:
            tags.append(coverage)
        elif complete:
            tags.append("完结")
        line = f"{index}. {title}\n   {' · '.join(tags)}"
        url = str(item.get("share_url") or "").strip()
        if url and link_type in ("share", "magnet", "ed2k"):
            if len(url) > 100:
                url = url[:97] + "..."
            line += f"\n   {url}"
        return line

    def _chat_select(
        self,
        key: str,
        index: int,
        channel: Any,
        source: Any,
        userid: Any,
        chat_id: Any,
    ) -> None:
        """按序号转存会话中的候选资源。"""
        with self._chat_lock:
            session = self._chat_sessions.get(key)
        if not session:
            self._chat_reply(channel, source, userid, chat_id, "TTD 搜索", "搜索结果已过期，请重新发送片名搜索。")
            return
        if time.time() < self._quota_block_until:
            self._chat_reply(channel, source, userid, chat_id, "TTD 搜索", "TTD 接口额度受限，请稍后再试。")
            return
        entries: List[Dict[str, Any]] = list(session.get("entries") or [])
        if index < 1 or index > len(entries):
            self._chat_reply(
                channel, source, userid, chat_id, "TTD 搜索",
                f"序号超出范围，请回复 1-{len(entries)} 之间的数字，或回复「取消」。",
            )
            return
        entry = entries[index - 1]
        item = dict(entry.get("item") or {})
        link_type = str(entry.get("link_type") or "")
        unlock_points = int(entry.get("unlock_points") or 0)
        provider = str(session.get("provider") or self._cfg.get("provider") or "115")
        label = PROVIDER_LABELS.get(provider, provider)
        title = str(item.get("title") or "资源")
        keyword = str(session.get("keyword") or "")
        if link_type == "resolve":
            if not item.get("points_known"):
                self._chat_reply(channel, source, userid, chat_id, "TTD 搜索", "该资源积分未知，已拒绝解锁。")
                return
            if not self._cfg.get("auto_unlock"):
                self._chat_reply(
                    channel, source, userid, chat_id, "TTD 搜索",
                    f"该资源需要解锁 {unlock_points} 积分；如需转存，请在插件配置开启"
                    "「允许自动解锁 resolve 资源」并设置积分上限后重试。",
                )
                return
            max_points = int(self._cfg.get("max_points") or 0)
            if unlock_points > max_points:
                self._chat_reply(
                    channel, source, userid, chat_id, "TTD 搜索",
                    f"该资源需要 {unlock_points} 积分，超过插件上限 {max_points}，未转存。",
                )
                return
        if link_type in ("share", "magnet", "ed2k") and not str(item.get("share_url") or "").strip():
            self._chat_reply(channel, source, userid, chat_id, "TTD 搜索", "该资源缺少可转存链接。")
            return
        try:
            client = self._client()
        except TtdApiError as exc:
            self._chat_reply(channel, source, userid, chat_id, "TTD 搜索", f"TTD 配置错误：{exc}")
            return
        candidate = Candidate(item=item, link_type=link_type, coverage=None, score=(), unlock_points=unlock_points)
        ok, message = self._transfer(client, candidate, provider)
        self._record_history(
            keyword=keyword or "关键词搜索",
            kind="关键词",
            item=item,
            provider=provider,
            link_type=link_type,
            ok=ok,
            message=message,
        )
        if ok:
            with self._chat_lock:
                current = self._chat_sessions.get(key)
                if current is session:
                    remaining = list(current.get("entries") or [])
                    if 0 <= index - 1 < len(remaining):
                        remaining.pop(index - 1)
                    current["entries"] = remaining
                    if not remaining:
                        self._chat_sessions.pop(key, None)
            left = len(entries) - 1
            tail = f"还有 {left} 条结果，可继续回复序号；回复「取消」结束。" if left else "没有其他结果了。"
            self._chat_reply(
                channel, source, userid, chat_id, f"TTD 转存：{keyword}",
                f"✅ 已转存到{label}：{title}\n{message}\n{tail}",
            )
        else:
            self._chat_reply(
                channel, source, userid, chat_id, f"TTD 转存：{keyword}",
                f"❌ 转存失败：{title}\n{message}\n可回复其他序号重试，或回复「取消」结束。",
            )

    # ================================================================== 插件 API
    def get_api(self) -> List[Dict[str, Any]]:
        """注册插件 API。"""
        return [
            {
                "path": "/status",
                "endpoint": self.api_status,
                "methods": ["GET"],
                "auth": "bear",
                "summary": "查询 TTD 搜索转存状态",
            },
            {
                "path": "/search",
                "endpoint": self.api_search,
                "methods": ["POST"],
                "auth": "bear",
                "summary": "搜索 TTD 资源",
            },
            {
                "path": "/transfer",
                "endpoint": self.api_transfer,
                "methods": ["POST"],
                "auth": "bear",
                "summary": "转存 TTD 资源",
            },
            {
                "path": "/history",
                "endpoint": self.api_history,
                "methods": ["GET"],
                "auth": "bear",
                "summary": "查询转存历史",
            },
        ]

    def api_status(self) -> Dict[str, Any]:
        """接口：查询插件状态与统计。"""
        stats = self._load_stats()
        return {
            "success": True,
            "message": "",
            "data": {
                "enabled": self.get_state(),
                "configured": bool(self._cfg.get("ttd_url") and self._cfg.get("ttd_token")),
                "ttd_url": self._cfg.get("ttd_url") or "",
                "provider": self._cfg.get("provider"),
                "sources": parse_list(self._cfg.get("sources")),
                "auto_unlock": bool(self._cfg.get("auto_unlock")),
                "max_points": int(self._cfg.get("max_points") or 0),
                "chat_search": bool(self._cfg.get("chat_search")),
                "chat_channels": parse_list(self._cfg.get("chat_channels")),
                "chat_result_count": int(self._cfg.get("chat_result_count") or 5),
                "chat_media_type": self._cfg.get("chat_media_type"),
                "chat_timeout": int(self._cfg.get("chat_timeout") or 10),
                "success_total": int(stats.get("success_total") or 0),
                "fail_total": int(stats.get("fail_total") or 0),
                "last_time": stats.get("last_time") or "",
                "history_count": len(self._load_history()),
            },
        }

    def api_search(self, payload: Optional[Dict[str, Any]] = Body(default=None)) -> Dict[str, Any]:
        """接口：手动搜索 TTD 资源（返回排序后的可用条目）。"""
        if not self.get_state():
            return {"success": False, "message": "插件未启用", "data": None}
        payload = payload or {}
        title = str(payload.get("title") or "").strip()
        if not title:
            return {"success": False, "message": "title 不能为空", "data": None}
        try:
            client = self._client()
        except TtdApiError as exc:
            return {"success": False, "message": str(exc), "data": None}
        raw_type = str(payload.get("media_type") or "movie").strip().lower()
        media_type = "tv" if raw_type in ("tv", "series", "电视剧", "剧集") else "movie"
        provider = str(payload.get("provider") or self._cfg.get("provider") or "115").strip().lower()
        if provider not in PROVIDER_LABELS:
            provider = str(self._cfg.get("provider") or "115")
        season = as_int(payload.get("season")) if media_type == "tv" else None
        sources = parse_list(payload.get("sources")) or parse_list(self._cfg.get("sources"))
        try:
            data = client.search(
                title=title,
                media_type=media_type,
                year=payload.get("year") or None,
                season=season,
                episode=as_int(payload.get("episode")),
                tmdb_id=as_int(payload.get("tmdb_id")),
                aliases=parse_list(payload.get("aliases")) or None,
                provider=provider,
                sources=sources or None,
            )
        except TtdApiError as exc:
            self._handle_api_error(exc)
            return {"success": False, "message": f"TTD 搜索失败：{exc}", "data": None}
        items = flatten_items(data)
        candidates = rank_candidates(
            items,
            provider=provider,
            media_type=media_type,
            season=season,
            prefer_keywords=parse_list(self._cfg.get("prefer_keywords")),
            allow_unlock=True,
            max_points=10 ** 9,
        )
        ranked: List[Dict[str, Any]] = []
        for candidate in candidates:
            item = dict(candidate.item)
            item["link_type"] = candidate.link_type
            item["unlock_points"] = candidate.unlock_points
            item["coverage"] = format_episodes(sorted(candidate.coverage)) if candidate.coverage else None
            ranked.append(item)
        return {
            "success": True,
            "message": f"TTD 返回 {len(items)} 条结果，其中 {len(ranked)} 条可转存到 {PROVIDER_LABELS.get(provider, provider)}",
            "data": {"items": ranked, "errors": data.get("errors") or [], "total": len(items), "provider": provider},
        }

    def api_transfer(self, payload: Optional[Dict[str, Any]] = Body(default=None)) -> Dict[str, Any]:
        """接口：手动转存一条资源（resolve 资源必须显式 confirmed=true 且不超过 max_points）。"""
        if not self.get_state():
            return {"success": False, "message": "插件未启用", "data": None}
        payload = payload or {}
        raw_item = payload.get("item") if isinstance(payload.get("item"), dict) else payload
        item = dict(raw_item)
        title = str(item.get("title") or "").strip()
        if not title:
            return {"success": False, "message": "缺少资源标题（title）", "data": None}
        provider = str(payload.get("provider") or self._cfg.get("provider") or "115").strip().lower()
        if provider not in PROVIDER_LABELS:
            return {"success": False, "message": f"不支持的网盘：{provider}", "data": None}
        link_type = effective_link_type(item)
        unlock_points = 0
        if link_type == "resolve":
            if payload.get("confirmed") is not True:
                return {
                    "success": False,
                    "message": "resolve 资源会消耗积分，需要显式传入 confirmed=true 与 max_points",
                    "data": None,
                }
            if not item.get("points_known"):
                return {"success": False, "message": "该资源积分未知，禁止解锁", "data": None}
            if not item.get("resolve_id"):
                return {"success": False, "message": "缺少 resolve_id", "data": None}
            unlock_points = as_int(item.get("unlock_points")) or 0
            max_points = as_int(payload.get("max_points"))
            if max_points is None or unlock_points > max_points:
                return {
                    "success": False,
                    "message": f"解锁需要 {unlock_points} 积分，超过允许的 max_points={payload.get('max_points')}",
                    "data": None,
                }
        elif link_type in ("share", "magnet", "ed2k"):
            if not str(item.get("share_url") or "").strip():
                return {"success": False, "message": "缺少 share_url / link", "data": None}
        else:
            return {"success": False, "message": f"不支持的链接类型：{item.get('link_type') or '未知'}", "data": None}
        try:
            client = self._client()
        except TtdApiError as exc:
            return {"success": False, "message": str(exc), "data": None}
        candidate = Candidate(item=item, link_type=link_type, coverage=None, score=(), unlock_points=unlock_points)
        ok, message = self._transfer(client, candidate, provider)
        self._record_history(
            keyword="手动转存",
            kind="手动",
            item=item,
            provider=provider,
            link_type=link_type,
            ok=ok,
            message=message,
        )
        return {
            "success": ok,
            "message": message,
            "data": {"provider": provider, "link_type": link_type, "title": title, "source": item.get("source") or ""},
        }

    def api_history(self) -> Dict[str, Any]:
        """接口：查询转存历史（新→旧）。"""
        return {"success": True, "message": "", "data": {"items": self._load_history()}}

    # ================================================================== 转存
    def _transfer(self, client: TtdClient, candidate: Candidate, provider: str) -> Tuple[bool, str]:
        """调用 TTD 转存/离线接口，返回 (是否成功, 说明)。"""
        item = candidate.item
        source = str(item.get("source") or "")
        try:
            if candidate.link_type == "share":
                data = client.transfer_share(source=source, provider=provider, share_url=str(item.get("share_url")))
            elif candidate.link_type == "resolve":
                data = client.transfer_resolve(
                    source=source,
                    provider=provider,
                    resolve_id=str(item.get("resolve_id")),
                    max_points=candidate.unlock_points,
                )
            elif candidate.link_type in ("magnet", "ed2k"):
                data = client.offline(source=source, provider=provider, link=str(item.get("share_url")))
            else:
                return False, f"不支持的链接类型：{candidate.link_type}"
        except TtdApiError as exc:
            self._handle_api_error(exc)
            return False, f"TTD 接口错误：{exc}"
        except Exception as exc:  # noqa: BLE001
            return False, f"转存异常：{exc}"

        parts: List[str] = []
        if data.get("message"):
            parts.append(str(data["message"]))
        if data.get("mode"):
            parts.append(f"模式 {data['mode']}")
        if data.get("submitted_count") is not None:
            parts.append(f"提交 {data['submitted_count']} 项")
        if data.get("points_spent"):
            parts.append(f"消耗 {data['points_spent']} 积分")
        if data.get("reused"):
            parts.append("已复用")
        return True, "，".join(parts) or "已提交"

    # ================================================================== 历史/统计
    def _load_history(self) -> List[Dict[str, Any]]:
        history = self.get_data("history")
        return history if isinstance(history, list) else []

    def _append_history(self, records: List[Dict[str, Any]]) -> None:
        if not records:
            return
        history = list(records) + self._load_history()
        try:
            self.save_data("history", history[:HISTORY_LIMIT])
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"TTD 搜索转存 保存历史失败：{exc}")

    def _load_stats(self) -> Dict[str, Any]:
        stats = self.get_data("stats")
        return stats if isinstance(stats, dict) else {}

    def _record_history(
        self,
        *,
        keyword: str,
        kind: str,
        item: Dict[str, Any],
        provider: str,
        link_type: str,
        ok: bool,
        message: str,
    ) -> None:
        """写入一条转存历史并累加成功/失败计数。"""
        now = datetime.now()
        self._append_history(
            [
                {
                    "time": now.strftime("%Y-%m-%d %H:%M:%S"),
                    "keyword": keyword,
                    "type": kind,
                    "resource": str(item.get("title") or "")[:120],
                    "source": str(item.get("source") or ""),
                    "provider": provider,
                    "link_type": link_type,
                    "status": "成功" if ok else "失败",
                    "message": (message or "")[:200],
                }
            ]
        )
        stats = self._load_stats()
        stats["success_total"] = int(stats.get("success_total") or 0) + (1 if ok else 0)
        stats["fail_total"] = int(stats.get("fail_total") or 0) + (0 if ok else 1)
        stats["last_time"] = now.strftime("%Y-%m-%d %H:%M:%S")
        try:
            self.save_data("stats", stats)
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"TTD 搜索转存 保存统计失败：{exc}")

    # ================================================================== 工具
    @staticmethod
    def _safe_int(value: Any, default: int) -> int:
        number = as_int(value)
        return default if number is None else number

    def _client(self) -> TtdClient:
        url = str(self._cfg.get("ttd_url") or "").strip()
        token = str(self._cfg.get("ttd_token") or "").strip()
        if not url or not token:
            raise TtdApiError("请先在插件配置中填写 TTD 地址与 OpenAPI 令牌")
        return TtdClient(url, token, timeout=30)

    def _handle_api_error(self, error: TtdApiError) -> None:
        """遇到 429 额度限制时记录冷却截止时间，避免短时间内继续触发。"""
        if error.status == 429 and error.retry_after:
            wait = max(1, min(int(error.retry_after), 3600))
            self._quota_block_until = time.time() + wait
            logger.warning(f"TTD 搜索转存 触发额度限制，暂停 {wait} 秒")

    # ================================================================== 配置表单
    def get_form(self) -> Tuple[List[dict], Dict[str, Any]]:
        """返回插件配置页面与默认配置。"""

        def field(kind: str, key: str, label: str, **props: Any) -> Dict[str, Any]:
            return {"component": kind, "props": dict(model=key, label=label, **props)}

        def row(*cols: Dict[str, Any]) -> Dict[str, Any]:
            width = max(1, 12 // max(1, len(cols)))
            return {
                "component": "VRow",
                "content": [
                    {"component": "VCol", "props": {"cols": 12, "md": width}, "content": [col]} for col in cols
                ],
            }

        content = [
            row(
                field("VSwitch", "enabled", "启用插件", color="primary"),
                field("VSwitch", "chat_search", "启用渠道关键词搜索（收到纯文本自动搜索 TTD）", color="primary"),
            ),
            {
                "component": "VAlert",
                "props": {"type": "info", "variant": "tonal"},
                "text": (
                    "工作流程：在微信等已接入 MoviePilot 的渠道发片名（如「剑来」）或发 /ttd 剑来 → "
                    "插件调用 TTD 搜索资源（来源留空=全部可用来源）→ 回复前 N 条候选 → "
                    "回复序号（如 1）转存到目标网盘，回复「取消」放弃。"
                    "本插件不做订阅自动追更，转存只进入 TTD 的网盘保存目录，不下载本地文件。"
                ),
            },
            row(
                field("VTextField", "ttd_url", "TTD 地址（如 http://192.168.1.10:12366）"),
                field("VTextField", "ttd_token", "TTD OpenAPI 令牌（实用工具 → OpenAPI 创建）", type="password"),
                field(
                    "VSelect",
                    "provider",
                    "转存目标网盘",
                    items=[
                        {"title": "115网盘", "value": "115"},
                        {"title": "123云盘", "value": "123"},
                        {"title": "光鸭云盘", "value": "guangya"},
                    ],
                    **{"item-title": "title", "item-value": "value"},
                ),
            ),
            row(
                field("VTextField", "sources", "搜索来源（逗号分隔 key，留空=全部可用，如 re0,guanying）"),
                field("VTextField", "prefer_keywords", "画质偏好关键词（逗号分隔，排序加权，如 4K,2160p,REMUX,杜比）"),
            ),
            row(
                field("VSwitch", "auto_unlock", "允许解锁 resolve 资源（消耗积分，仅在微信/命令选序号时生效）", color="primary"),
                field("VTextField", "max_points", "单次解锁积分上限（auto_unlock 开启时生效）", type="number"),
            ),
            row(
                field("VTextField", "chat_channels", "允许触发的渠道（逗号分隔，留空=除网页外全部，如 微信,微信ClawBot）"),
                field("VTextField", "chat_result_count", "回复结果条数（1-10，默认 5）", type="number"),
            ),
            row(
                field(
                    "VSelect",
                    "chat_media_type",
                    "关键词搜索类型",
                    items=[
                        {"title": "自动（电影+剧集）", "value": "auto"},
                        {"title": "仅电影", "value": "movie"},
                        {"title": "仅剧集", "value": "tv"},
                    ],
                    **{"item-title": "title", "item-value": "value"},
                ),
                field("VTextField", "chat_timeout", "搜索结果选择有效期（分钟，默认 10）", type="number"),
            ),
            {
                "component": "VAlert",
                "props": {"type": "warning", "variant": "tonal"},
                "text": (
                    "说明：① resolve 资源会消耗 TTD 来源积分，默认关闭解锁；开启后仅解锁「积分已知且不超过上限」的资源；"
                    "② 插件只负责转存到网盘，不下载本地文件；③ 关键词搜索默认对纯文本生效，"
                    "若全局 AI 助手会接管普通消息，请改用 /ttd 片名 触发。"
                ),
            },
        ]
        return [{"component": "VForm", "content": content}], dict(self.defaults)

    # ================================================================== 详情页
    @staticmethod
    def _table(headers: List[str], rows: List[List[str]]) -> Dict[str, Any]:
        head = {
            "component": "thead",
            "content": [{"component": "tr", "content": [{"component": "th", "text": header} for header in headers]}],
        }
        body_rows = [
            {
                "component": "tr",
                "content": [{"component": "td", "text": str(cell)} for cell in row],
            }
            for row in rows
        ]
        return {
            "component": "VTable",
            "props": {"density": "compact", "hover": True},
            "content": [head, {"component": "tbody", "content": body_rows}],
        }

    def get_page(self) -> Optional[List[dict]]:
        """构建插件详情页：状态摘要、转存历史与使用说明。"""
        stats = self._load_stats()
        provider = str(self._cfg.get("provider") or "115")
        configured = bool(self._cfg.get("ttd_url") and self._cfg.get("ttd_token"))
        status_text = "已启用" if self.get_state() else "未启用"
        sources_text = self._cfg.get("sources") or "全部可用来源"
        unlock_text = (
            f"开启（单次上限 {int(self._cfg.get('max_points') or 0)} 积分）"
            if self._cfg.get("auto_unlock")
            else "关闭"
        )
        chat_text = "开启" if self._cfg.get("chat_search") else "关闭"
        summary = (
            f"状态：{status_text}｜TTD：{self._cfg.get('ttd_url') or '未配置'}"
            f"{'' if configured else '（未配置令牌）'}｜目标网盘：{PROVIDER_LABELS.get(provider, provider)}｜"
            f"搜索来源：{sources_text}｜关键词搜索：{chat_text}｜自动解锁：{unlock_text}"
        )
        last_time = stats.get("last_time") or "-"
        summary2 = (
            f"累计转存成功 {int(stats.get('success_total') or 0)} 项，失败 {int(stats.get('fail_total') or 0)} 项"
            f"｜最近转存：{last_time}｜微信发片名或 /ttd 片名 即可搜索，回复序号转存。"
        )

        history = self._load_history()
        rows: List[List[str]] = []
        for entry in history[:DISPLAY_HISTORY_ROWS]:
            rows.append(
                [
                    str(entry.get("time") or "-"),
                    str(entry.get("keyword") or entry.get("title") or "-"),
                    str(entry.get("type") or "-"),
                    str(entry.get("resource") or "-")[:40],
                    f"{entry.get('source') or '-'} → {PROVIDER_LABELS.get(str(entry.get('provider') or ''), entry.get('provider') or '-')}",
                    str(entry.get("status") or "-"),
                    str(entry.get("message") or "-")[:60],
                ]
            )
        if not rows:
            rows = [["-", "-", "-", "-", "-", "-", "暂无转存记录"]]

        return [
            {"component": "VAlert", "props": {"type": "info", "variant": "tonal"}, "text": summary},
            {"component": "VAlert", "props": {"type": "info", "variant": "tonal"}, "text": summary2},
            {"component": "VAlert", "props": {"type": "info", "variant": "tonal"}, "text": (
                f"最近转存记录（共 {len(history)} 条，最多保留 {HISTORY_LIMIT} 条，显示最近 {DISPLAY_HISTORY_ROWS} 条）"
            )},
            {
                "component": "VRow",
                "content": [
                    {
                        "component": "VCol",
                        "props": {"cols": 12},
                        "content": [
                            self._table(
                                ["时间", "关键词", "方式", "资源", "来源 → 网盘", "结果", "说明"],
                                rows,
                            )
                        ],
                    }
                ],
            },
        ]
