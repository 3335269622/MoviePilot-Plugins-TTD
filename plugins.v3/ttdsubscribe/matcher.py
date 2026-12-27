"""
TTD 资源结果解析、集数覆盖计算与候选排序（纯逻辑，不依赖 MoviePilot 宿主）。

TTD 搜索接口 ``POST /api/media/resources/search`` 返回的 ``data.items`` 是
按来源分组的二维数组，单个条目的主要字段（来自 TTD OpenAPI 规范）::

    {
      "title": "...", "source": "re0|guanying|plugin:<id>:<sid>",
      "provider": "115|123|guangya|offline|web",
      "link_type": "share|magnet|ed2k|page|resolve",
      "share_url": "...", "resolve_id": "...", "slug": "...",
      "season": 1, "episode_start": 1, "episode_end": 10, "is_complete": true,
      "is_unlocked": false, "points_known": true, "unlock_points": 0,
      "supported_targets": ["115", "123"], "size": "12.3 GB", "remark": "...",
      "episode": {"season_num": 1, "episode_num": 1, "end_episode_num": 10,
                   "total_episode_num": 10, "is_complete": true}
    }
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any, Iterable, Optional

SHARE = "share"
RESOLVE = "resolve"
MAGNET = "magnet"
ED2K = "ed2k"
PAGE = "page"

SUPPORTED_LINK_TYPES = (SHARE, RESOLVE, MAGNET, ED2K)
DRIVE_PROVIDERS = ("115", "123", "guangya")

_SIZE_RE = re.compile(r"([\d.]+)\s*([KMGT]?i?B)?", re.IGNORECASE)


def as_int(value: Any) -> Optional[int]:
    """把任意值安全转换为整数，失败返回 None。"""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value) if value == value else None
    text = str(value).strip()
    if not text:
        return None
    try:
        return int(float(text))
    except ValueError:
        return None


def parse_list(value: Any) -> list[str]:
    """把逗号/中文逗号/换行分隔的文本（或列表）解析为去重后的字符串列表。"""
    if value is None:
        return []
    if isinstance(value, (list, tuple, set)):
        raw: Iterable[Any] = value
    else:
        raw = str(value).replace("，", ",").replace("\n", ",").split(",")
    result: list[str] = []
    for entry in raw:
        text = str(entry).strip()
        if text and text not in result:
            result.append(text)
    return result


def parse_int_list(value: Any) -> list[int]:
    """解析逗号分隔的整数列表，忽略非法项。"""
    result: list[int] = []
    for text in parse_list(value):
        number = as_int(text)
        if number is not None and number > 0 and number not in result:
            result.append(number)
    return result


def parse_size(value: Any) -> int:
    """把 ``12.5 GB`` 之类的体积文本换算为字节数，无法解析时返回 0。"""
    if value is None or isinstance(value, bool):
        return 0
    if isinstance(value, (int, float)):
        return max(0, int(value))
    text = str(value).strip().upper().replace(",", "")
    match = _SIZE_RE.search(text)
    if not match:
        return 0
    try:
        number = float(match.group(1))
    except ValueError:
        return 0
    unit = (match.group(2) or "B").upper()
    multipliers = {
        "B": 1,
        "KB": 1024,
        "KIB": 1024,
        "MB": 1024 ** 2,
        "MIB": 1024 ** 2,
        "GB": 1024 ** 3,
        "GIB": 1024 ** 3,
        "TB": 1024 ** 4,
        "TIB": 1024 ** 4,
    }
    return int(number * multipliers.get(unit, 1))


def flatten_items(data: Any) -> list[dict[str, Any]]:
    """把搜索响应中的 ``items``（按来源分组的二维数组/对象）扁平化并去重。"""
    if not isinstance(data, dict):
        return []
    raw = data.get("items")
    collected: list[dict[str, Any]] = []

    def _walk(node: Any) -> None:
        if isinstance(node, dict):
            if "title" in node or "share_url" in node or "link_type" in node or "resolve_id" in node:
                collected.append(dict(node))
                return
            for value in node.values():
                _walk(value)
            return
        if isinstance(node, (list, tuple)):
            for entry in node:
                _walk(entry)

    _walk(raw)
    seen: set[tuple[Any, ...]] = set()
    result: list[dict[str, Any]] = []
    for item in collected:
        key = (
            item.get("item_key")
            or (
                item.get("source"),
                item.get("link_type"),
                item.get("share_url"),
                item.get("resolve_id"),
                item.get("slug"),
                item.get("title"),
                item.get("episode_start"),
            )
        )
        if key in seen:
            continue
        seen.add(key)
        result.append(item)
    return result


def effective_link_type(item: dict[str, Any]) -> str:
    """根据链接内容校正 link_type（resolve 已带 share_url 时按普通分享处理）。"""
    link_type = str(item.get("link_type") or "").strip().lower()
    url = str(item.get("share_url") or "").strip()
    lowered = url.lower()
    if lowered.startswith("magnet:"):
        return MAGNET
    if lowered.startswith("ed2k://"):
        return ED2K
    if link_type == RESOLVE and url:
        return SHARE
    if not link_type and url:
        return SHARE
    return link_type


def item_complete(item: dict[str, Any]) -> bool:
    """条目是否标记为整季完结（顶层或嵌套 episode 字段）。"""
    nested = item.get("episode") if isinstance(item.get("episode"), dict) else {}
    return bool(item.get("is_complete")) or bool(nested.get("is_complete"))


def item_coverage(item: dict[str, Any], total_episode: Optional[int] = None) -> Optional[set[int]]:
    """
    计算条目覆盖的集号集合。

    - 能解析出起止集号时返回该区间；
    - 标记整季完结但集数未知时返回 None（调用方按“覆盖全部缺集”处理）；
    - 其余情况返回 None。
    """
    nested = item.get("episode") if isinstance(item.get("episode"), dict) else {}
    start = as_int(item.get("episode_start"))
    end = as_int(item.get("episode_end"))
    if not start or start <= 0:
        start = as_int(nested.get("episode_num"))
    if not end or end <= 0:
        end = as_int(nested.get("end_episode_num"))
    if start and start > 0:
        if not end or end < start:
            end = start
        return set(range(start, end + 1))
    if item_complete(item):
        total = as_int(nested.get("total_episode_num")) or as_int(total_episode)
        if total and total > 0:
            return set(range(1, total + 1))
        return None
    return None


def expected_episodes(start_episode: Optional[int], total_episode: Optional[int]) -> set[int]:
    """根据起始集与总集数计算应下载的集号集合；总集数未知时返回空集合。"""
    start = as_int(start_episode) or 1
    total = as_int(total_episode) or 0
    if total >= start and total > 0:
        return set(range(start, total + 1))
    return set()


def missing_episodes(
    note: Any,
    start_episode: Optional[int],
    total_episode: Optional[int],
) -> tuple[list[int], bool]:
    """
    计算订阅缺失的集号。

    :return: (缺失集号列表, 总集数是否已知)
    """
    downloaded: set[int] = set()
    for entry in note or []:
        number = as_int(entry)
        if number is not None and number > 0:
            downloaded.add(number)
    expected = expected_episodes(start_episode, total_episode)
    if not expected:
        return [], False
    return sorted(expected - downloaded), True


def format_episodes(episodes: Iterable[int]) -> str:
    """把集号集合压缩为 ``E01-E03,E05`` 形式。"""
    numbers = sorted({n for n in (as_int(e) for e in episodes) if n is not None and n > 0})
    if not numbers:
        return ""
    parts: list[str] = []
    start = prev = numbers[0]
    for number in numbers[1:]:
        if number == prev + 1:
            prev = number
            continue
        parts.append(f"E{start:02d}" if start == prev else f"E{start:02d}-E{prev:02d}")
        start = prev = number
    parts.append(f"E{start:02d}" if start == prev else f"E{start:02d}-E{prev:02d}")
    return ",".join(parts)


@dataclass
class Candidate:
    """排序后的候选资源。"""

    item: dict[str, Any]
    link_type: str
    coverage: Optional[set[int]] = None
    score: tuple = field(default_factory=tuple)
    unlock_points: int = 0


def target_allowed(item: dict[str, Any], provider: str) -> bool:
    """判断条目是否支持转存到目标网盘。"""
    provider = (provider or "").strip().lower()
    if not provider:
        return False
    targets = [str(t).strip().lower() for t in (item.get("supported_targets") or []) if str(t).strip()]
    if targets:
        return provider in targets
    # 未声明 supported_targets 时，普通分享/离线按其所属网盘判断
    item_provider = str(item.get("provider") or "").strip().lower()
    if item_provider in DRIVE_PROVIDERS:
        return item_provider == provider
    return True


def rank_candidates(
    items: Iterable[dict[str, Any]],
    *,
    provider: str,
    media_type: str = "movie",
    missing: Optional[Iterable[int]] = None,
    total_episode: Optional[int] = None,
    season: Optional[int] = None,
    prefer_keywords: Optional[Iterable[str]] = None,
    allow_unlock: bool = False,
    max_points: int = 0,
) -> list[Candidate]:
    """
    过滤并按优先级排序候选资源。

    排序权重（从高到低）：可覆盖的缺集数量 → 剧集整季完结 → 画质偏好命中数 →
    链接类型（直存分享 > 磁力/ED2K > 需解锁 resolve）→ 解锁积分少 → 体积大。
    """
    provider = (provider or "").strip().lower()
    is_tv = str(media_type or "").lower() == "tv"
    missing_set = {n for n in (as_int(m) for m in (missing or [])) if n is not None and n > 0}
    missing_known = bool(missing_set)
    keywords = [k.strip().lower() for k in (prefer_keywords or []) if k and k.strip()]
    link_rank = {SHARE: 3, MAGNET: 2, ED2K: 2, RESOLVE: 1}

    result: list[Candidate] = []
    for raw in items:
        if not isinstance(raw, dict):
            continue
        item = dict(raw)
        link_type = effective_link_type(item)
        if link_type not in SUPPORTED_LINK_TYPES:
            continue
        if link_type == RESOLVE:
            if not item.get("resolve_id"):
                continue
        elif not str(item.get("share_url") or "").strip():
            continue
        if not target_allowed(item, provider):
            continue
        if link_type == ED2K and provider == "123":
            # TTD 规范：ED2K 仅支持 115、光鸭
            continue
        points = 0
        if link_type == RESOLVE:
            if not allow_unlock or not item.get("points_known"):
                continue
            points = as_int(item.get("unlock_points")) or 0
            if points > max_points:
                continue

        if is_tv and season is not None:
            item_season = as_int(item.get("season"))
            if item_season is None and isinstance(item.get("episode"), dict):
                item_season = as_int(item["episode"].get("season_num"))
            if item_season is not None and item_season != season:
                continue

        coverage: Optional[set[int]] = None
        covered_missing = 0
        complete = item_complete(item)
        if is_tv:
            coverage = item_coverage(item, total_episode)
            if missing_known:
                if coverage is not None:
                    covered = coverage & missing_set
                    if not covered:
                        continue
                    covered_missing = len(covered)
                elif complete:
                    covered_missing = len(missing_set)
                else:
                    continue
            else:
                if coverage is None and not complete:
                    continue
                covered_missing = len(coverage) if coverage else 1

        title_text = str(item.get("title") or "").lower()
        prefer_hits = sum(1 for keyword in keywords if keyword in title_text)
        score = (
            covered_missing,
            # 完结加权只对剧集有意义；关键词自动搜索会混入电影与剧集结果，
            # 此时不应让剧集的「完结」压过电影的画质偏好命中
            1 if (complete and is_tv) else 0,
            prefer_hits,
            link_rank.get(link_type, 0),
            -points,
            parse_size(item.get("size")),
        )
        result.append(
            Candidate(
                item=item,
                link_type=link_type,
                coverage=coverage,
                score=score,
                unlock_points=points,
            )
        )
    result.sort(key=lambda candidate: candidate.score, reverse=True)
    return result


def covered_episodes(
    candidate: Candidate,
    missing: Optional[Iterable[int]] = None,
    start_episode: Optional[int] = None,
    total_episode: Optional[int] = None,
) -> Optional[set[int]]:
    """
    计算候选转存成功后应标记为已下载的集号。

    整季完结但集数未知时：优先覆盖全部缺集，其次覆盖全部应下载集。
    """
    if candidate.coverage is not None:
        return set(candidate.coverage)
    if item_complete(candidate.item):
        missing_set = {n for n in (as_int(m) for m in (missing or [])) if n is not None and n > 0}
        if missing_set:
            return missing_set
        expected = expected_episodes(start_episode, total_episode)
        if expected:
            return expected
    return None
