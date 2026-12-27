"""
TTD 搜索转存订阅（MoviePilot V3 插件）。

通过 TgtoDrive (TTD) OpenAPI 为 MoviePilot 的活跃订阅检索网盘资源，并按配置的
目标网盘（115 / 123 / 光鸭）转存；转存成功后回写订阅进度（note / lack_episode），
补齐后调用宿主订阅链完成订阅。支持电影、剧集整季包与单集包、多包补齐缺集、
可选的 resolve 资源自动解锁（带积分上限）。另支持在微信等 MoviePilot 渠道直接发送
片名关键词（或 /ttd 片名）搜索 TTD，回复结果列表后按序号转存。
"""

from __future__ import annotations

import re
import threading
import time
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

from apscheduler.triggers.cron import CronTrigger
from fastapi import Body

from app.chain.media import MediaChain
from app.chain.subscribe import SubscribeChain
from app.db.oper.subscribe import SubscribeOper
from app.schemas.types import EventType, MediaType, MessageType
from app.sdk.config import settings
from app.sdk.events import Event, eventmanager
from app.sdk.logging import logger
from app.sdk.media import MediaInfo, MetaInfo
from app.sdk.plugin import _PluginBase
from app.sdk.queries import get_subscription, list_subscriptions
from app.sdk.scheduler import add_plugin_once_job, remove_plugin_once_job

from .matcher import (
    Candidate,
    as_int,
    covered_episodes,
    effective_link_type,
    flatten_items,
    format_episodes,
    item_complete,
    item_coverage,
    missing_episodes,
    parse_int_list,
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
    """TTD 搜索转存订阅。"""

    plugin_name = "TTD 搜索转存订阅"
    plugin_desc = (
        "通过 TgtoDrive (TTD) OpenAPI 为 MoviePilot 订阅搜索网盘资源并转存到 115/123/光鸭："
        "支持电影与剧集（整季包/单集包、多包补齐缺集）、自动回写订阅进度并在补齐后完成订阅，"
        "可选按积分上限自动解锁 resolve 资源；提供定时同步、详情页立即同步、搜索/转存 API、远程命令 /ttd_sync，"
        "并支持在微信等渠道直接发片名（或 /ttd 片名）搜索 TTD、回复序号转存。"
    )
    plugin_icon = "clouddisk.png"
    plugin_color = "#7B61FF"
    plugin_version = "1.1.0"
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
        "cron": "0 */2 * * *",
        "run_now": False,
        "notify": True,
        "auto_finish": True,
        "auto_unlock": False,
        "max_points": 0,
        "max_subscribes": 20,
        "max_transfers": 3,
        "exclude_subscribes": "",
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
        self._sync_lock = threading.Lock()
        self._running = False
        self._stop_event = threading.Event()
        self._quota_block_until = 0.0
        self._chat_sessions: Dict[str, Dict[str, Any]] = {}
        self._chat_lock = threading.Lock()

    # ================================================================== 生命周期
    def init_plugin(self, config: Optional[Dict[str, Any]] = None) -> None:
        """加载配置；如有需要则安排一次“立即运行”。"""
        # 通知上一轮同步尽快退出，并换用新的事件对象避免影响新配置
        self._stop_event.set()
        self._stop_event = threading.Event()
        try:
            remove_plugin_once_job(self.__class__.__name__, "TtdSubscribeManualOnce")
        except Exception as exc:  # noqa: BLE001 - 清理失败只记录
            logger.debug(f"TTD 搜索转存订阅 清理一次性任务失败：{exc}")

        merged: Dict[str, Any] = dict(self.defaults)
        if config:
            for key, value in config.items():
                if value is not None:
                    merged[key] = value

        for key in ("enabled", "run_now", "notify", "auto_finish", "auto_unlock", "chat_search"):
            merged[key] = bool(merged.get(key))
        merged["max_points"] = max(0, self._safe_int(merged.get("max_points"), 0))
        merged["max_subscribes"] = max(1, self._safe_int(merged.get("max_subscribes"), 20))
        merged["max_transfers"] = max(1, self._safe_int(merged.get("max_transfers"), 3))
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
        merged["cron"] = str(merged.get("cron") or "0 */2 * * *").strip() or "0 */2 * * *"
        merged["exclude_subscribes"] = ",".join(str(i) for i in parse_int_list(merged.get("exclude_subscribes")))
        merged["prefer_keywords"] = ",".join(parse_list(merged.get("prefer_keywords")))
        self._cfg = merged

        if merged["run_now"]:
            self._cfg["run_now"] = False
            try:
                self.update_config(self._cfg)
            except Exception as exc:  # noqa: BLE001 - 回写失败不影响本次运行
                logger.warning(f"TTD 搜索转存订阅 复位“立即运行”开关失败：{exc}")
            queued = add_plugin_once_job(
                self.__class__.__name__,
                "TtdSubscribeManualOnce",
                self._run_sync_job,
                "TTD 搜索转存订阅 立即运行",
                delay_seconds=3,
                func_kwargs={"trigger": "立即运行"},
            )
            logger.info(f"TTD 搜索转存订阅 已安排立即运行：{queued}")

        logger.info(
            f"TTD 搜索转存订阅 配置已加载：启用={self._cfg['enabled']}，"
            f"TTD={self._cfg['ttd_url'] or '未配置'}，目标网盘={self._cfg['provider']}"
        )

    def get_state(self) -> bool:
        """返回插件是否启用。"""
        return bool(self._cfg.get("enabled"))

    def stop_service(self) -> None:
        """停止插件时终止同步并清理一次性任务。"""
        self._stop_event.set()
        try:
            remove_plugin_once_job(self.__class__.__name__, "TtdSubscribeManualOnce")
        except Exception as exc:  # noqa: BLE001
            logger.debug(f"TTD 搜索转存订阅 清理一次性任务失败：{exc}")

    @staticmethod
    def get_command() -> List[Dict[str, Any]]:
        """注册远程命令。"""
        return [
            {
                "cmd": "/ttd_sync",
                "event": EventType.PluginAction,
                "desc": "TTD 搜索转存订阅：立即同步订阅",
                "category": "订阅",
                "data": {"action": "ttd_sync"},
            },
            {
                "cmd": "/ttd",
                "event": EventType.PluginAction,
                "desc": "TTD 搜索：/ttd 片名 搜索资源，/ttd 序号 转存",
                "category": "订阅",
                "data": {"action": "ttd_chat"},
            },
        ]

    def get_service(self) -> List[Dict[str, Any]]:
        """注册定时同步服务。"""
        if not self.get_state():
            return []
        cron = str(self._cfg.get("cron") or "").strip()
        if not cron:
            return []
        try:
            trigger = CronTrigger.from_crontab(cron, timezone=settings.TZ)
        except ValueError as exc:
            logger.warning(f"TTD 搜索转存订阅 Cron 表达式无效，已跳过定时任务：{cron}（{exc}）")
            return []
        return [
            {
                "id": "TtdSubscribeSync",
                "name": "TTD 搜索转存订阅 · 定时同步",
                "trigger": trigger,
                "func": self._run_sync_job,
                "func_kwargs": {"trigger": f"定时 {cron}"},
            }
        ]

    # ================================================================== 远程命令
    @eventmanager.register(EventType.PluginAction)
    def remote_sync(self, event: Event) -> None:
        """处理 ``/ttd_sync`` 与 ``/ttd 片名`` 远程命令。"""
        event_data = getattr(event, "event_data", None) or {}
        if not isinstance(event_data, dict):
            dump = getattr(event_data, "model_dump", None)
            event_data = dump() if callable(dump) else {}
        action = event_data.get("action")
        channel = event_data.get("channel")
        userid = event_data.get("user")
        if action == "ttd_sync":
            if not self.get_state():
                self._notify(channel, "TTD 搜索转存订阅", "插件未启用，请先在插件配置中启用。", userid)
                return
            started = self._start_sync_thread(trigger="远程命令")
            text = "已开始同步订阅，完成后会通知结果。" if started else "同步任务正在运行中，请稍后再试。"
            self._notify(channel, "TTD 搜索转存订阅", text, userid)
            return
        if action == "ttd_chat":
            arg = str(event_data.get("arg_str") or "").strip()
            source = event_data.get("source")
            chat_id = event_data.get("original_chat_id") or event_data.get("chat_id")
            if not arg:
                self._chat_reply(
                    channel, source, userid, chat_id, "TTD 搜索",
                    "用法：/ttd 片名（如 /ttd 剑来）；搜索后回复 /ttd 序号 转存。",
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
            logger.warning(f"TTD 搜索转存订阅 发送关键词搜索回复失败：{exc}")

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
        self._append_history(
            [
                {
                    "time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    "subscribe_id": 0,
                    "title": keyword or "关键词搜索",
                    "type": "关键词",
                    "season": None,
                    "episodes": "-",
                    "resource": title[:120],
                    "source": str(item.get("source") or ""),
                    "provider": provider,
                    "link_type": link_type,
                    "status": "成功" if ok else "失败",
                    "message": message[:200],
                }
            ]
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
                "summary": "查询 TTD 搜索转存订阅状态",
            },
            {
                "path": "/sync",
                "endpoint": self.api_sync,
                "methods": ["POST"],
                "auth": "bear",
                "summary": "立即同步订阅",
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
        """接口：查询插件运行状态与统计。"""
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
                "cron": self._cfg.get("cron"),
                "auto_finish": bool(self._cfg.get("auto_finish")),
                "auto_unlock": bool(self._cfg.get("auto_unlock")),
                "max_points": int(self._cfg.get("max_points") or 0),
                "running": self._running,
                "last_run": stats.get("last_run") or {},
                "success_total": int(stats.get("success_total") or 0),
                "fail_total": int(stats.get("fail_total") or 0),
                "done_total": int(stats.get("done_total") or 0),
                "history_count": len(self._load_history()),
            },
        }

    def api_sync(self, payload: Optional[Dict[str, Any]] = Body(default=None)) -> Dict[str, Any]:
        """接口：立即在后台执行一次同步。"""
        if not self.get_state():
            return {"success": False, "message": "插件未启用", "data": None}
        if not (self._cfg.get("ttd_url") and self._cfg.get("ttd_token")):
            return {"success": False, "message": "请先配置 TTD 地址与 OpenAPI 令牌", "data": None}
        started = self._start_sync_thread(trigger="手动触发")
        if not started:
            return {"success": False, "message": "同步任务正在运行中，请稍后再试", "data": None}
        return {"success": True, "message": "已开始同步订阅，完成后可在详情页查看结果", "data": {"running": True}}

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
        self._append_history(
            [
                {
                    "time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    "subscribe_id": 0,
                    "title": "手动转存",
                    "type": "手动",
                    "season": None,
                    "episodes": "-",
                    "resource": title[:120],
                    "source": str(item.get("source") or ""),
                    "provider": provider,
                    "link_type": link_type,
                    "status": "成功" if ok else "失败",
                    "message": message[:200],
                }
            ]
        )
        return {
            "success": ok,
            "message": message,
            "data": {"provider": provider, "link_type": link_type, "title": title, "source": item.get("source") or ""},
        }

    def api_history(self) -> Dict[str, Any]:
        """接口：查询转存历史（新→旧）。"""
        return {"success": True, "message": "", "data": {"items": self._load_history()}}

    # ================================================================== 同步主流程
    def _run_sync_job(self, trigger: str = "定时") -> None:
        """定时/一次性任务入口。"""
        self._start_sync_thread(trigger=trigger)

    def _start_sync_thread(self, trigger: str) -> bool:
        """在后台线程中启动一次同步；已有任务运行时返回 False。"""
        if not self._sync_lock.acquire(blocking=False):
            return False
        self._running = True

        def _runner() -> None:
            try:
                self._do_sync(trigger)
            except Exception as exc:  # noqa: BLE001 - 兜底避免线程静默死亡
                logger.error(f"TTD 搜索转存订阅 同步任务异常：{exc}", exc_info=True)
            finally:
                self._running = False
                self._sync_lock.release()

        threading.Thread(target=_runner, name="TtdSubscribeSync", daemon=True).start()
        return True

    def _do_sync(self, trigger: str) -> None:
        """执行一轮同步：读取订阅 → 搜索 → 转存 → 回写进度 → 通知。"""
        stop_event = self._stop_event
        started = datetime.now()
        self._quota_block_until = 0.0
        stats = self._load_stats()
        record: Dict[str, Any] = {
            "time": started.strftime("%Y-%m-%d %H:%M:%S"),
            "trigger": trigger,
            "result": "",
            "error": "",
        }
        summary = {"subs": 0, "success": 0, "fail": 0, "done": 0, "skipped": 0}
        messages: List[str] = []
        try:
            if not (self._cfg.get("ttd_url") and self._cfg.get("ttd_token")):
                record["error"] = "未配置 TTD 地址或 OpenAPI 令牌"
                logger.warning(f"TTD 搜索转存订阅：{record['error']}")
                return
            provider = str(self._cfg.get("provider") or "115")
            client = TtdClient(self._cfg["ttd_url"], self._cfg["ttd_token"], timeout=30)

            sources = parse_list(self._cfg.get("sources"))
            if sources:
                try:
                    capabilities = client.capabilities()
                    available = [
                        str(entry.get("key"))
                        for entry in (capabilities.get("resource_sources") or [])
                        if isinstance(entry, dict) and entry.get("key")
                    ]
                    if available:
                        valid = [source for source in sources if source in available]
                        if not valid:
                            record["error"] = (
                                f"配置的搜索来源均不可用：{','.join(sources)}（当前可用：{','.join(available)}）"
                            )
                            logger.warning(f"TTD 搜索转存订阅：{record['error']}")
                            return
                        sources = valid
                except TtdApiError as exc:
                    logger.warning(f"TTD 搜索转存订阅 读取可用来源失败，按配置来源继续：{exc}")

            subscriptions = self._load_subscriptions()
            if subscriptions is None:
                record["error"] = "读取 MoviePilot 订阅失败"
                return

            exclude_ids = set(parse_int_list(self._cfg.get("exclude_subscribes")))
            targets = [
                sub
                for sub in subscriptions
                if sub.type in (MediaType.MOVIE.value, MediaType.TV.value)
                and (not exclude_ids or int(sub.id) not in exclude_ids)
            ]
            limit = int(self._cfg.get("max_subscribes") or 20)
            targets = targets[:limit]

            logger.info(
                f"TTD 搜索转存订阅 开始同步（{trigger}）：待处理订阅 {len(targets)} 个，目标网盘 {provider}"
            )
            for sub in targets:
                if stop_event.is_set():
                    logger.info("TTD 搜索转存订阅 收到停止信号，本轮提前结束")
                    break
                if time.time() < self._quota_block_until:
                    logger.warning("TTD 搜索转存订阅 接口额度受限，本轮提前结束")
                    break
                summary["subs"] += 1
                try:
                    result = self._process_subscription(client, sub, provider, sources, stop_event)
                except Exception as exc:  # noqa: BLE001 - 单个订阅异常不影响其他订阅
                    logger.error(f"TTD 搜索转存订阅 处理订阅《{sub.name}》(#{sub.id}) 出错：{exc}", exc_info=True)
                    summary["fail"] += 1
                    messages.append(f"✗ 《{sub.name}》处理异常：{exc}")
                    continue
                summary["success"] += int(result.get("success") or 0)
                summary["fail"] += int(result.get("fail") or 0)
                if result.get("done"):
                    summary["done"] += 1
                if result.get("skipped"):
                    summary["skipped"] += 1
                messages.extend(result.get("messages") or [])
                if stop_event.is_set():
                    break
                time.sleep(0.3)

            record["result"] = (
                f"处理订阅 {summary['subs']} 个：转存成功 {summary['success']} 项，失败 {summary['fail']} 项，"
                f"完成订阅 {summary['done']} 个"
            )
        except Exception as exc:  # noqa: BLE001
            record["error"] = str(exc)
            logger.error(f"TTD 搜索转存订阅 同步失败：{exc}", exc_info=True)
        finally:
            stats["last_run"] = record
            stats["success_total"] = int(stats.get("success_total") or 0) + summary["success"]
            stats["fail_total"] = int(stats.get("fail_total") or 0) + summary["fail"]
            stats["done_total"] = int(stats.get("done_total") or 0) + summary["done"]
            try:
                self.save_data("stats", stats)
            except Exception as exc:  # noqa: BLE001
                logger.warning(f"TTD 搜索转存订阅 保存统计失败：{exc}")
            logger.info(f"TTD 搜索转存订阅 本轮结束（{trigger}）：{record['result'] or record['error']}")
            if self._cfg.get("notify") and (summary["success"] or summary["fail"] or record["error"]):
                lines = []
                if record["error"]:
                    lines.append(f"❌ 错误：{record['error']}")
                if record["result"]:
                    lines.append(f"📊 {record['result']}")
                if messages:
                    lines.append("")
                    lines.extend(messages[:20])
                    if len(messages) > 20:
                        lines.append(f"…… 另有 {len(messages) - 20} 条记录，详见插件详情页")
                self._notify(None, f"TTD 搜索转存订阅（{trigger}）", "\n".join(lines), None)

    def _process_subscription(
        self,
        client: TtdClient,
        sub: Any,
        provider: str,
        sources: List[str],
        stop_event: threading.Event,
    ) -> Dict[str, Any]:
        """处理单个订阅，返回统计与消息。"""
        result: Dict[str, Any] = {"success": 0, "fail": 0, "done": False, "skipped": False, "messages": []}
        sid = int(sub.id)
        name = str(sub.name or "")
        is_tv = sub.type == MediaType.TV.value
        mtype = MediaType.TV if is_tv else MediaType.MOVIE
        season = int(sub.season or 1) if is_tv else None
        start_ep = int(sub.start_episode or 1)
        total_ep = int(sub.total_episode or 0)
        note = list(sub.note or [])

        if is_tv:
            missing, known_total = missing_episodes(note, start_ep, total_ep)
            if known_total and not missing:
                logger.info(f"TTD 搜索转存订阅 《{name}》 第 {season} 季无缺失集，尝试完成订阅")
                if self._cfg.get("auto_finish"):
                    result["done"] = self._finish_subscription(sub, None, None)
                result["skipped"] = True
                return result
        else:
            missing, known_total = [], True

        meta, mediainfo = self._recognize(sub, mtype)
        title = (getattr(mediainfo, "title", None) if mediainfo else None) or name
        year = str((getattr(mediainfo, "year", None) if mediainfo else None) or sub.year or "")
        tmdb_id = as_int(getattr(mediainfo, "tmdb_id", None)) if mediainfo else None
        aliases = self._aliases(mediainfo, title)

        try:
            data = client.search(
                title=title,
                media_type="tv" if is_tv else "movie",
                year=year or None,
                season=season,
                tmdb_id=tmdb_id,
                aliases=aliases or None,
                provider=provider,
                sources=sources or None,
            )
        except TtdApiError as exc:
            self._handle_api_error(exc)
            logger.warning(f"TTD 搜索转存订阅 《{name}》 搜索失败：{exc}")
            result["fail"] += 1
            result["messages"].append(f"✗ 《{name}》搜索失败：{exc}")
            return result

        for error in data.get("errors") or []:
            if isinstance(error, dict):
                logger.warning(
                    f"TTD 搜索转存订阅 《{name}》 来源 {error.get('source') or '-'} 检索异常："
                    f"{error.get('error') or '-'}（{error.get('code') or '-'}）"
                )

        items = flatten_items(data)
        if not items:
            logger.info(f"TTD 搜索转存订阅 《{name}》 未搜索到资源")
            result["skipped"] = True
            return result

        candidates = rank_candidates(
            items,
            provider=provider,
            media_type="tv" if is_tv else "movie",
            missing=missing if is_tv else None,
            total_episode=total_ep or None,
            season=season,
            prefer_keywords=parse_list(self._cfg.get("prefer_keywords")),
            allow_unlock=bool(self._cfg.get("auto_unlock")),
            max_points=int(self._cfg.get("max_points") or 0),
        )
        if not candidates:
            logger.info(
                f"TTD 搜索转存订阅 《{name}》 共 {len(items)} 条结果，但无匹配目标网盘/集数/积分上限的可用资源"
            )
            result["skipped"] = True
            return result

        max_transfers = max(1, int(self._cfg.get("max_transfers") or 3))
        if not is_tv:
            return self._transfer_movie(client, sub, meta, mediainfo, candidates, provider, max_transfers, result)
        return self._transfer_tv(
            client,
            sub,
            meta,
            mediainfo,
            candidates,
            provider,
            season,
            start_ep,
            total_ep,
            missing,
            known_total,
            max_transfers,
            stop_event,
            result,
        )

    def _transfer_movie(
        self,
        client: TtdClient,
        sub: Any,
        meta: MetaInfo,
        mediainfo: Optional[MediaInfo],
        candidates: List[Candidate],
        provider: str,
        max_transfers: int,
        result: Dict[str, Any],
    ) -> Dict[str, Any]:
        """电影订阅：按排序依次尝试，直到有一条转存成功。"""
        for candidate in candidates[:max_transfers]:
            if time.time() < self._quota_block_until or self._stop_event.is_set():
                break
            ok, message = self._transfer(client, candidate, provider)
            self._record_history(sub, False, None, [1], candidate, provider, ok, message)
            if not ok:
                result["fail"] += 1
                result["messages"].append(f"✗ 《{sub.name}》转存失败：{message}")
                continue
            result["success"] += 1
            result["messages"].append(self._success_line(sub.name, None, [1], candidate, provider, message))
            if self._cfg.get("auto_finish"):
                result["done"] = self._apply_progress(
                    sub, mediainfo, meta, [1], movie=True, total_ep=0, start_ep=1, known_total=True
                )
            return result
        return result

    def _transfer_tv(
        self,
        client: TtdClient,
        sub: Any,
        meta: MetaInfo,
        mediainfo: Optional[MediaInfo],
        candidates: List[Candidate],
        provider: str,
        season: int,
        start_ep: int,
        total_ep: int,
        missing: List[int],
        known_total: bool,
        max_transfers: int,
        stop_event: threading.Event,
        result: Dict[str, Any],
    ) -> Dict[str, Any]:
        """剧集订阅：贪心选择能补齐缺集的候选，最多成功转存 max_transfers 个包。"""
        remaining = set(missing) if known_total else None
        transferred: set[int] = set()
        attempts = 0
        max_attempts = max_transfers * 2
        for candidate in candidates:
            if stop_event.is_set() or time.time() < self._quota_block_until:
                break
            if attempts >= max_attempts or result["success"] >= max_transfers:
                break
            covered = covered_episodes(candidate, missing if known_total else None, start_ep, total_ep)
            if covered and known_total and total_ep >= start_ep:
                covered = {ep for ep in covered if start_ep <= ep <= total_ep}
            if remaining is not None:
                fresh = (covered or set()) & remaining
                if not fresh:
                    continue
            attempts += 1
            ok, message = self._transfer(client, candidate, provider)
            mark = sorted(covered) if covered else []
            self._record_history(sub, True, season, mark, candidate, provider, ok, message)
            if not ok:
                result["fail"] += 1
                result["messages"].append(f"✗ 《{sub.name}》第 {season} 季转存失败：{message}")
                continue
            result["success"] += 1
            result["messages"].append(self._success_line(sub.name, season, mark, candidate, provider, message))
            if covered:
                transferred |= covered
            if remaining is not None and covered:
                remaining -= covered
                if not remaining:
                    break
        if transferred and self._cfg.get("auto_finish"):
            result["done"] = self._apply_progress(
                sub,
                mediainfo,
                meta,
                sorted(transferred),
                movie=False,
                total_ep=total_ep,
                start_ep=start_ep,
                known_total=known_total,
            )
        return result

    # ================================================================== 转存与进度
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

    def _apply_progress(
        self,
        sub: Any,
        mediainfo: Optional[MediaInfo],
        meta: Optional[MetaInfo],
        episodes: List[int],
        *,
        movie: bool,
        total_ep: int,
        start_ep: int,
        known_total: bool,
    ) -> bool:
        """回写订阅进度（note / lack_episode），补齐后完成订阅；返回是否完成。"""
        sid = int(sub.id)
        current_note = sorted({n for n in (as_int(x) for x in (sub.note or [])) if n is not None and n > 0})
        new_episodes = {int(e) for e in episodes if int(e) > 0}
        new_note = sorted(set(current_note) | new_episodes)
        current_lack = int(sub.lack_episode or 0)
        finishable = False
        if movie:
            new_lack = 0
            finishable = True
        elif known_total and total_ep >= start_ep and total_ep > 0:
            expected = set(range(start_ep, total_ep + 1))
            new_lack = len(expected - set(new_note))
            finishable = True
        else:
            new_lack = max(0, current_lack - len(new_episodes))
        update: Dict[str, Any] = {}
        if new_note != current_note:
            update["note"] = new_note
        if new_lack != current_lack:
            update["lack_episode"] = new_lack
        if update:
            try:
                SubscribeOper().update(sid, update)
                logger.info(f"TTD 搜索转存订阅 已更新订阅《{sub.name}》(#{sid}) 进度：{update}")
            except Exception as exc:  # noqa: BLE001
                logger.error(f"TTD 搜索转存订阅 更新订阅《{sub.name}》(#{sid}) 进度失败：{exc}")
                return False
        if finishable and new_lack == 0:
            return self._finish_subscription(sub, mediainfo, meta)
        return False

    def _finish_subscription(
        self,
        sub: Any,
        mediainfo: Optional[MediaInfo],
        meta: Optional[MetaInfo],
    ) -> bool:
        """调用宿主订阅链将订阅移入历史。"""
        sid = int(sub.id)
        try:
            snapshot = get_subscription(sid)
            if snapshot is None:
                logger.warning(f"TTD 搜索转存订阅 完成订阅失败：订阅 #{sid} 已不存在")
                return False
            if snapshot.state == "P":
                logger.info(f"TTD 搜索转存订阅 订阅《{sub.name}》处于待定状态，跳过完成")
                return False
            if meta is None:
                meta = MetaInfo(title=str(snapshot.name or ""))
                meta.year = snapshot.year
                meta.type = MediaType(snapshot.type) if snapshot.type else None
                if snapshot.type == MediaType.TV.value:
                    meta.begin_season = int(snapshot.season or 1)
            if mediainfo is None:
                mediainfo = MediaInfo(
                    title=snapshot.name,
                    year=snapshot.year,
                    type=MediaType(snapshot.type) if snapshot.type else None,
                    media_source=snapshot.media_source,
                    media_id=snapshot.media_id,
                )
            SubscribeChain().finish_subscribe_or_not(
                subscribe=snapshot,
                meta=meta,
                mediainfo=mediainfo,
                lefts={},
                force=True,
            )
            logger.info(f"TTD 搜索转存订阅 《{snapshot.name}》(#{sid}) 已补齐并完成订阅")
            return True
        except Exception as exc:  # noqa: BLE001
            logger.error(f"TTD 搜索转存订阅 完成订阅《{sub.name}》(#{sid}) 失败：{exc}", exc_info=True)
            return False

    # ================================================================== 宿主数据访问
    @staticmethod
    def _load_subscriptions() -> Optional[List[Any]]:
        """读取活跃订阅（新建/订阅中）快照列表。"""
        try:
            page = list_subscriptions(
                filters={"states": ("N", "R")},
                page={"page": 1, "count": 200},
            )
            items = list(getattr(page, "items", None) or [])
            return items
        except Exception as exc:  # noqa: BLE001
            logger.error(f"TTD 搜索转存订阅 读取订阅列表失败：{exc}", exc_info=True)
            return None

    @staticmethod
    def _recognize(sub: Any, mtype: MediaType) -> Tuple[MetaInfo, Optional[MediaInfo]]:
        """识别订阅对应的媒体信息；失败时返回基础 MetaInfo 与 None。"""
        meta = MetaInfo(title=str(sub.name or ""))
        meta.year = sub.year
        meta.type = mtype
        if mtype == MediaType.TV:
            meta.begin_season = int(sub.season or 1)
        mediainfo: Optional[MediaInfo] = None
        try:
            chain = MediaChain()
            media_source = getattr(sub, "media_source", None)
            media_id = getattr(sub, "media_id", None)
            if media_source and media_id:
                try:
                    mediainfo = chain.recognize_media(
                        meta=meta,
                        mtype=mtype,
                        media_source=media_source,
                        media_id=str(media_id),
                        cache=True,
                    )
                except Exception as exc:  # noqa: BLE001 - 按来源识别失败时回退通用识别
                    logger.debug(f"TTD 搜索转存订阅 按订阅来源识别《{sub.name}》失败：{exc}")
            if not mediainfo:
                mediainfo = chain.recognize_media(meta=meta, mtype=mtype, cache=True)
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"TTD 搜索转存订阅 识别媒体信息《{sub.name}》失败：{exc}")
        return meta, mediainfo

    @staticmethod
    def _aliases(mediainfo: Optional[MediaInfo], title: str) -> List[str]:
        """收集作品别名（最多 10 个，不含主标题）。"""
        if not mediainfo:
            return []
        names: List[str] = []
        for attr in ("title", "en_title", "original_title", "hk_title", "tw_title", "sg_title"):
            value = getattr(mediainfo, attr, None)
            if value:
                names.append(str(value))
        for value in getattr(mediainfo, "names", None) or []:
            if isinstance(value, str):
                names.append(value)
        result: List[str] = []
        for value in names:
            text = value.strip()
            if text and text != title and text not in result:
                result.append(text)
        return result[:10]

    # ================================================================== 历史/统计/通知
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
            logger.warning(f"TTD 搜索转存订阅 保存历史失败：{exc}")

    def _load_stats(self) -> Dict[str, Any]:
        stats = self.get_data("stats")
        return stats if isinstance(stats, dict) else {}

    def _record_history(
        self,
        sub: Any,
        is_tv: bool,
        season: Optional[int],
        episodes: List[int],
        candidate: Candidate,
        provider: str,
        ok: bool,
        message: str,
    ) -> None:
        item = candidate.item
        self._append_history(
            [
                {
                    "time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    "subscribe_id": int(sub.id),
                    "title": str(sub.name or ""),
                    "type": "剧集" if is_tv else "电影",
                    "season": season if is_tv else None,
                    "episodes": format_episodes(episodes) if is_tv and episodes else ("正片" if not is_tv else "-"),
                    "resource": str(item.get("title") or "")[:120],
                    "source": str(item.get("source") or ""),
                    "provider": provider,
                    "link_type": candidate.link_type,
                    "status": "成功" if ok else "失败",
                    "message": (message or "")[:200],
                }
            ]
        )

    @staticmethod
    def _success_line(
        name: str,
        season: Optional[int],
        episodes: List[int],
        candidate: Candidate,
        provider: str,
        message: str,
    ) -> str:
        season_text = f" 第 {season} 季" if season else ""
        episode_text = f" {format_episodes(episodes)}" if season and episodes else ""
        label = PROVIDER_LABELS.get(provider, provider)
        return (
            f"✓ 《{name}》{season_text}{episode_text} ← {str(candidate.item.get('title') or '')[:60]}"
            f"（{candidate.item.get('source') or '-'} → {label}）{message}"
        )

    def _notify(
        self,
        channel: Any,
        title: str,
        text: str,
        userid: Any,
    ) -> None:
        try:
            kwargs: Dict[str, Any] = {"mtype": MessageType.Plugin, "title": title, "text": text}
            if channel is not None:
                kwargs["channel"] = channel
            if userid is not None:
                kwargs["userid"] = userid
            self.post_message(**kwargs)
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"TTD 搜索转存订阅 发送通知失败：{exc}")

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
        """遇到 429 额度限制时记录冷却截止时间，避免本轮继续触发。"""
        if error.status == 429 and error.retry_after:
            wait = max(1, min(int(error.retry_after), 3600))
            self._quota_block_until = time.time() + wait
            logger.warning(f"TTD 搜索转存订阅 触发额度限制，暂停 {wait} 秒")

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
                field("VSwitch", "run_now", "保存后立即运行一次", color="primary"),
                field("VSwitch", "notify", "发送同步结果通知", color="primary"),
            ),
            {
                "component": "VAlert",
                "props": {"type": "info", "variant": "tonal"},
                "text": (
                    "工作流程：MoviePilot 订阅（新建/订阅中，电影或电视剧）→ 本插件按 Cron 调用 TTD 搜索资源 → "
                    "按集数覆盖、画质偏好与链接类型排序 → 转存到配置的目标网盘 → 回写订阅已下载集数 → "
                    "缺集补齐后自动完成订阅。TTD 端需已登录对应网盘并在「影视发现 → 基础配置」选好该网盘的保存目录。"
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
                field("VTextField", "cron", "定时同步 Cron（默认 0 */2 * * *，每 2 小时一次）"),
            ),
            row(
                field("VSwitch", "auto_finish", "转存成功后回写进度并完成订阅", color="primary"),
                field("VSwitch", "auto_unlock", "允许自动解锁 resolve 资源（消耗积分）", color="primary"),
                field("VTextField", "max_points", "单次解锁积分上限（auto_unlock 开启时生效）", type="number"),
            ),
            row(
                field("VTextField", "max_subscribes", "每轮最多处理订阅数（默认 20）", type="number"),
                field("VTextField", "max_transfers", "单个订阅每轮最多成功转存包数（默认 3）", type="number"),
                field("VTextField", "exclude_subscribes", "排除的订阅 ID（逗号分隔）"),
            ),
            row(
                field("VTextField", "prefer_keywords", "画质偏好关键词（逗号分隔，排序加权，如 4K,2160p,REMUX,杜比）"),
            ),
            {
                "component": "VAlert",
                "props": {"type": "info", "variant": "tonal"},
                "text": (
                    "渠道关键词搜索：在微信等已接入 MoviePilot 的渠道直接发送片名（如「剑来」），或发送命令 /ttd 剑来，"
                    "插件会搜索 TTD 并回复前 N 条结果；再回复序号（如 1）即转存到上面的目标网盘，回复「取消」放弃。"
                    "若开启了全局 AI 助手，纯文本可能先被 AI 接管，此时请用 /ttd 剑来。"
                ),
            },
            row(
                field("VSwitch", "chat_search", "启用渠道关键词搜索（收到纯文本自动搜索 TTD）", color="primary"),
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
                    "说明：① 只处理状态为「新建/订阅中」的电影、电视剧订阅，音乐与暂停/待定订阅会跳过；"
                    "② 剧集按订阅的缺失集计算，整季包优先，其次单集/区间包，可用多个包补齐；"
                    "③ resolve 资源会消耗 TTD 来源积分，默认关闭自动解锁；开启后仅解锁「积分已知且不超过上限」的资源；"
                    "④ 插件只负责转存与订阅进度，不下载本地文件；若同一订阅仍被 MP 站点搜索下载，请在订阅中移除站点或暂停系统搜索；"
                    "⑤ 关键词搜索默认对纯文本生效，若全局 AI 助手会接管普通消息，请改用 /ttd 片名 触发。"
                ),
            },
        ]
        return [{"component": "VForm", "content": content}], dict(self.defaults)

    # ================================================================== 详情页
    @staticmethod
    def _table(headers: List[str], rows: List[List[str]]) -> Dict[str, Any]:
        head = {
            "component": "thead",
            "content": [
                {"component": "tr", "content": [{"component": "th", "text": header} for header in headers]}
            ],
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

    def _api_event(self, endpoint: str) -> Dict[str, Any]:
        """生成宿主页面按钮可识别的 API 点击事件。"""
        return {
            "click": {
                "api": f"plugin/{self.__class__.__name__}/{endpoint}",
                "method": "post",
                "params": {},
            }
        }

    def get_page(self) -> Optional[List[dict]]:
        """构建插件详情页：状态摘要、立即同步按钮、转存历史与使用说明。"""
        stats = self._load_stats()
        last_run = stats.get("last_run") or {}
        provider = str(self._cfg.get("provider") or "115")
        configured = bool(self._cfg.get("ttd_url") and self._cfg.get("ttd_token"))
        status_text = "已启用" if self.get_state() else "未启用"
        running_text = "同步中…" if self._running else "空闲"
        sources_text = self._cfg.get("sources") or "全部可用来源"
        unlock_text = (
            f"开启（单次上限 {int(self._cfg.get('max_points') or 0)} 积分）"
            if self._cfg.get("auto_unlock")
            else "关闭"
        )
        summary = (
            f"状态：{status_text}｜{running_text}｜TTD：{self._cfg.get('ttd_url') or '未配置'}"
            f"{'' if configured else '（未配置令牌）'}｜目标网盘：{PROVIDER_LABELS.get(provider, provider)}｜"
            f"搜索来源：{sources_text}｜自动完成订阅：{'开启' if self._cfg.get('auto_finish') else '关闭'}｜"
            f"自动解锁：{unlock_text}"
        )
        last_text = "暂无运行记录"
        if last_run:
            last_text = (
                f"{last_run.get('time') or '-'}（{last_run.get('trigger') or '-'}）："
                f"{last_run.get('result') or last_run.get('error') or '-'}"
            )
        chat_text = "开启" if self._cfg.get("chat_search") else "关闭"
        summary2 = (
            f"累计转存成功 {int(stats.get('success_total') or 0)} 项，失败 {int(stats.get('fail_total') or 0)} 项，"
            f"完成订阅 {int(stats.get('done_total') or 0)} 个｜关键词搜索：{chat_text}｜上次运行：{last_text}"
        )

        history = self._load_history()
        rows: List[List[str]] = []
        for entry in history[:DISPLAY_HISTORY_ROWS]:
            season_text = f"S{entry.get('season')}" if entry.get("season") else "-"
            rows.append(
                [
                    str(entry.get("time") or "-"),
                    str(entry.get("title") or "-"),
                    f"{entry.get('type') or '-'} {season_text}".strip(),
                    str(entry.get("episodes") or "-"),
                    str(entry.get("resource") or "-")[:40],
                    f"{entry.get('source') or '-'} → {PROVIDER_LABELS.get(str(entry.get('provider') or ''), entry.get('provider') or '-')}",
                    str(entry.get("status") or "-"),
                    str(entry.get("message") or "-")[:60],
                ]
            )
        if not rows:
            rows = [["-", "-", "-", "-", "-", "-", "-", "暂无转存记录"]]

        actions = {
            "component": "VRow",
            "content": [
                {
                    "component": "VCol",
                    "props": {"cols": 12, "md": 4},
                    "content": [
                        {
                            "component": "VBtn",
                            "props": {
                                "color": "primary",
                                "variant": "tonal",
                                "block": True,
                                "prepend-icon": "mdi-sync",
                            },
                            "text": "立即同步订阅",
                            "events": self._api_event("sync"),
                        }
                    ],
                }
            ],
        }
        return [
            {"component": "VAlert", "props": {"type": "info", "variant": "tonal"}, "text": summary},
            {"component": "VAlert", "props": {"type": "info", "variant": "tonal"}, "text": summary2},
            actions,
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
                                ["时间", "订阅", "类型", "集数", "资源", "来源 → 网盘", "结果", "说明"],
                                rows,
                            )
                        ],
                    }
                ],
            },
        ]
