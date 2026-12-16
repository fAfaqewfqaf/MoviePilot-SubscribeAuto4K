from datetime import datetime, timedelta
import re
import threading
from typing import Any, Dict, List, Optional, Tuple

import pytz
from apscheduler.schedulers.background import BackgroundScheduler

from app.db.oper.subscribe import SubscribeOper
from app.plugins import _PluginBase
from app.schemas.types import EventType, MediaType, NotificationType
from app.sdk.config import settings
from app.sdk.events import eventmanager
from app.sdk.logging import logger

RESOLUTION_4K = "4K|2160p|x2160"
MAX_HISTORY = 50
_HISTORY_LOCK = threading.Lock()
_FAILSAFE_LOCK = threading.Lock()
_STRUCTURAL_ERRORS = (AttributeError, TypeError, ImportError, KeyError)


def _clamp_year(val: Any, default: int = 2020, low: int = 1900, high: int = 2100) -> int:
    try:
        if val is None or str(val).strip() == "":
            return default
        parsed = int(float(str(val).strip()))
    except (TypeError, ValueError):
        return default
    return max(low, min(high, parsed))


def _field(obj: Any, name: str) -> Any:
    if isinstance(obj, dict):
        return obj.get(name)
    return getattr(obj, name, None)


def _parse_year(val: Any) -> Optional[int]:
    if val is None:
        return None
    m = re.search(r"(19|20)\d{2}", str(val))
    return int(m.group(0)) if m else None


class SubscribeAuto4K(_PluginBase):
    # 插件名稱
    plugin_name = "訂閱按年份自動設 4K"
    # 插件描述
    plugin_desc = "新增訂閱（或手動執行一次）時，依電影／電視劇年份自動預設解析度為 4K，保留手動設定且不影響舊片。"
    # 插件圖標
    plugin_icon = "https://raw.githubusercontent.com/fAfaqewfqaf/MoviePilot-SubscribeAuto4K/main/icons/subscribeauto4k.png"
    # 插件版本
    plugin_version = "1.0.4"
    # 插件作者
    plugin_author = "fAfaqewfqaf"
    # 作者主頁
    author_url = "https://github.com/fAfaqewfqaf/MoviePilot-SubscribeAuto4K"
    # 插件配置項 ID 前綴
    plugin_config_prefix = "subscribeauto4k_"
    # 加載順序
    plugin_order = 10
    # 可使用的用戶級別
    auth_level = 1

    _enabled: bool = False
    _onlyonce: bool = False
    _movie_enabled: bool = True
    _movie_min_year: int = 2020
    _tv_enabled: bool = False
    _tv_min_year: int = 2020
    _scheduler: Optional[BackgroundScheduler] = None
    _failsafe_tripped: bool = False

    def _current_config(self) -> Dict[str, Any]:
        return {
            "enabled": self._enabled,
            "onlyonce": self._onlyonce,
            "movie_enabled": self._movie_enabled,
            "movie_min_year": self._movie_min_year,
            "tv_enabled": self._tv_enabled,
            "tv_min_year": self._tv_min_year,
        }

    def _trigger_failsafe(self, reason: str) -> None:
        with _FAILSAFE_LOCK:
            if self._failsafe_tripped:
                return
            self._failsafe_tripped = True

        logger.error(f"[訂閱按年份自動設 4K] {reason}，啟動 Fail-Safe 自動關閉插件。")
        self.stop_service()
        self._enabled = False
        self._onlyonce = False
        try:
            self.update_config(self._current_config())
        except Exception as err:
            logger.error(f"[訂閱按年份自動設 4K] Fail-Safe 持久化開關狀態失敗：{err}")

        now_str = datetime.now(tz=pytz.timezone(settings.TZ)).strftime("%Y-%m-%d %H:%M:%S")
        self.save_data("last_error", f"{now_str}｜{reason}")
        try:
            self.post_message(
                mtype=NotificationType.Plugin,
                title=f"⚠️ {self.plugin_name} 已觸發 Fail-Safe 自動停用",
                text=(
                    f"原因：{reason}\n時間：{now_str}\n\n"
                    "已自動關閉插件並停止排程，以保護 MoviePilot 本體正常運作。"
                    "請檢查版本相容性後再手動重新啟用。"
                ),
            )
        except Exception as err:
            logger.warning(f"[訂閱按年份自動設 4K] Fail-Safe 通知推播失敗：{err}")

    def init_plugin(self, config: Optional[dict] = None) -> None:
        self.stop_service()

        if config is not None:
            self._enabled = bool(config.get("enabled", False))
            self._onlyonce = bool(config.get("onlyonce", False))
            self._movie_enabled = bool(config.get("movie_enabled", True))
            self._movie_min_year = _clamp_year(config.get("movie_min_year"), 2020)
            self._tv_enabled = bool(config.get("tv_enabled", False))
            self._tv_min_year = _clamp_year(config.get("tv_min_year"), 2020)

        if self._enabled:
            self._failsafe_tripped = False
            try:
                for method_name in ("get", "list", "update"):
                    if not callable(getattr(SubscribeOper, method_name, None)):
                        raise AttributeError(f"SubscribeOper 缺少必要方法 {method_name}")
                self.save_data("last_error", "")
            except Exception as err:
                self._trigger_failsafe(f"啟動介面相容性檢查失敗：{err}")
                return

        if self._onlyonce:
            self._onlyonce = False
            self.update_config(self._current_config())
            if self._enabled:
                self._scheduler = BackgroundScheduler(timezone=settings.TZ)
                logger.info("[訂閱按年份自動設 4K] 已排程立即掃描現有空白解析度訂閱...")
                self._scheduler.add_job(
                    func=self._run_batch,
                    trigger="date",
                    run_date=datetime.now(tz=pytz.timezone(settings.TZ)) + timedelta(seconds=2),
                    name="訂閱按年份自動設 4K 一次性掃描",
                )
                if self._scheduler.get_jobs():
                    self._scheduler.start()
            else:
                logger.info("[訂閱按年份自動設 4K] 插件目前未啟用，已重設「立即執行一次」並略過批次掃描。")

    def _should_set_4k(
        self, sub_type: Any, year_val: Any, current_resolution: Any
    ) -> Tuple[bool, Optional[int]]:
        """
        判斷是否應自動套用 4K 解析度。
        僅當目前解析度為空（全部）且年份大於等於設定最低年份時才回傳 True。
        """
        if str(current_resolution or "").strip():
            return False, None

        year = _parse_year(year_val)
        if year is None:
            return False, None

        type_str = str(getattr(sub_type, "value", sub_type) or "").strip()
        if type_str in (MediaType.MOVIE.value, "电影", "電影"):
            return (self._movie_enabled and year >= self._movie_min_year), year
        if type_str in (MediaType.TV.value, "电视剧", "電視劇"):
            return (self._tv_enabled and year >= self._tv_min_year), year
        return False, year

    def _record_history(self, title: str, media_type: str, year: int, source: str) -> None:
        with _HISTORY_LOCK:
            history = self.get_data("history") or []
            if not isinstance(history, list):
                history = []
            history.insert(
                0,
                {
                    "title": title,
                    "type": "電影" if media_type in (MediaType.MOVIE.value, "电影", "電影") else "電視劇",
                    "year": year,
                    "resolution": "4K (2160p)",
                    "source": source,
                    "time": datetime.now(tz=pytz.timezone(settings.TZ)).strftime("%Y-%m-%d %H:%M:%S"),
                },
            )
            self.save_data("history", history[:MAX_HISTORY])

    @eventmanager.register(EventType.SubscribeAdded)
    def on_subscribe_added(self, event: Any = None) -> None:
        """
        監聽新增訂閱事件，依類型與年份自動設為 4K。
        """
        if not self._enabled or not event:
            return
        try:
            event_data = getattr(event, "event_data", None) or {}
            sid = event_data.get("subscribe_id")
            if not sid:
                return

            mediainfo = event_data.get("mediainfo") or {}
            oper = SubscribeOper()
            sub = oper.get(sid)
            if not sub:
                logger.warning(f"[訂閱按年份自動設 4K] 找不到訂閱 ID={sid}，略過處理。")
                return

            matched, year = self._should_set_4k(
                sub.type,
                sub.year or _field(mediainfo, "year"),
                sub.resolution,
            )
            if not matched or year is None:
                return

            oper.update(sub.id, {"resolution": RESOLUTION_4K})
            title = str(sub.name or _field(mediainfo, "title") or f"ID:{sub.id}")
            self._record_history(title=title, media_type=str(sub.type or ""), year=year, source="新增訂閱")
            logger.info(f"[訂閱按年份自動設 4K] 已將新訂閱《{title}》({year}) 解析度設為 4K。")
        except _STRUCTURAL_ERRORS as e:
            self._trigger_failsafe(f"新增訂閱事件處理介面結構異常：{e}")
        except Exception as e:
            logger.error(f"[訂閱按年份自動設 4K] 處理新增訂閱事件失敗：{e}")

    def _run_batch(self) -> None:
        """
        一次性掃描現有空白解析度的訂閱並依規則設為 4K。
        """
        try:
            oper = SubscribeOper()
            subs = oper.list() or []
            updated = 0
            skipped = 0
            for sub in subs:
                matched, year = self._should_set_4k(sub.type, sub.year, sub.resolution)
                if not matched or year is None:
                    skipped += 1
                    continue
                oper.update(sub.id, {"resolution": RESOLUTION_4K})
                title = str(sub.name or f"ID:{sub.id}")
                self._record_history(title=title, media_type=str(sub.type or ""), year=year, source="批次掃描")
                updated += 1
            logger.info(f"[訂閱按年份自動設 4K] 已完成現有訂閱掃描：更新 {updated} 項、略過 {skipped} 項。")
        except _STRUCTURAL_ERRORS as e:
            self._trigger_failsafe(f"批次掃描訂閱介面結構異常：{e}")
        except Exception as e:
            logger.error(f"[訂閱按年份自動設 4K] 執行批次掃描失敗：{e}")

    def get_state(self) -> bool:
        return self._enabled

    @staticmethod
    def get_command() -> List[Dict[str, Any]]:
        return []

    def get_api(self) -> List[Dict[str, Any]]:
        return []

    def get_service(self) -> List[Dict[str, Any]]:
        return []

    def get_form(self) -> Tuple[List[dict], Dict[str, Any]]:
        return [
            {
                "component": "VForm",
                "content": [
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {"model": "enabled", "label": "啟用插件"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "onlyonce",
                                            "label": "立即執行一次（套用至現有空白解析度訂閱）",
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {"model": "movie_enabled", "label": "電影啟用自動 4K"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "movie_min_year",
                                            "label": "電影最低年份（含此年份以上設為 4K）",
                                            "type": "number",
                                            "placeholder": "2020",
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {"model": "tv_enabled", "label": "電視劇啟用自動 4K"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "tv_min_year",
                                            "label": "電視劇最低年份（含此年份以上設為 4K）",
                                            "type": "number",
                                            "placeholder": "2020",
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12},
                                "content": [
                                    {
                                        "component": "VAlert",
                                        "props": {
                                            "type": "info",
                                            "variant": "tonal",
                                            "text": "僅在訂閱解析度為空（全部）且發行年份 ≥ 設定最低年份時自動預設為 4K；低於設定年份或已手動指定解析度的訂閱皆保持不變。",
                                        },
                                    }
                                ],
                            }
                        ],
                    },
                ],
            }
        ], {
            "enabled": False,
            "onlyonce": False,
            "movie_enabled": True,
            "movie_min_year": 2020,
            "tv_enabled": False,
            "tv_min_year": 2020,
        }

    def get_page(self) -> List[dict]:
        last_error = str(self.get_data("last_error") or "")
        history = self.get_data("history") or []
        if not isinstance(history, list):
            history = []

        if not self._enabled:
            status_text = "插件目前未啟用，不會自動修改訂閱解析度。"
            alert_type = "warning"
        else:
            movie_rule = f"電影 ≥ {self._movie_min_year} 年（開啟）" if self._movie_enabled else "電影（關閉）"
            tv_rule = f"電視劇 ≥ {self._tv_min_year} 年（開啟）" if self._tv_enabled else "電視劇（關閉）"
            status_text = f"目前規則：{movie_rule} ｜ {tv_rule} ｜ 其餘或已手動設定者維持原狀"
            alert_type = "success"

        rows = [
            {
                "component": "tr",
                "props": {"class": "text-sm"},
                "content": [
                    {"component": "td", "text": str(item.get("title", ""))},
                    {"component": "td", "text": str(item.get("type", ""))},
                    {"component": "td", "text": str(item.get("year", ""))},
                    {"component": "td", "text": str(item.get("resolution", ""))},
                    {"component": "td", "text": str(item.get("source", ""))},
                    {"component": "td", "text": str(item.get("time", ""))},
                ],
            }
            for item in history
        ]

        content: List[dict] = []
        if last_error:
            content.append(
                {
                    "component": "VAlert",
                    "props": {
                        "type": "error",
                        "variant": "tonal",
                        "class": "mb-2",
                        "text": f"Fail-Safe 已觸發並自動關閉插件：{last_error}",
                    },
                }
            )
        content.append(
            {
                "component": "VAlert",
                "props": {"type": alert_type, "variant": "tonal", "text": status_text},
            }
        )
        if rows:
            content.append(
                {
                    "component": "VTable",
                    "props": {"hover": True, "class": "mt-3"},
                    "content": [
                        {
                            "component": "thead",
                            "content": [
                                {
                                    "component": "tr",
                                    "content": [
                                        {"component": "th", "props": {"class": "text-start ps-4"}, "text": "標題"},
                                        {"component": "th", "props": {"class": "text-start ps-4"}, "text": "類型"},
                                        {"component": "th", "props": {"class": "text-start ps-4"}, "text": "年份"},
                                        {"component": "th", "props": {"class": "text-start ps-4"}, "text": "套用解析度"},
                                        {"component": "th", "props": {"class": "text-start ps-4"}, "text": "觸發方式"},
                                        {"component": "th", "props": {"class": "text-start ps-4"}, "text": "更新時間"},
                                    ],
                                }
                            ],
                        },
                        {"component": "tbody", "content": rows},
                    ],
                }
            )
        else:
            content.append(
                {
                    "component": "VAlert",
                    "props": {
                        "type": "info",
                        "variant": "text",
                        "class": "mt-2",
                        "text": "尚無自動設為 4K 的訂閱紀錄。",
                    },
                }
            )
        return content

    def stop_service(self) -> None:
        try:
            if self._scheduler:
                self._scheduler.remove_all_jobs()
                if self._scheduler.running:
                    self._scheduler.shutdown(wait=False)
                self._scheduler = None
        except Exception as e:
            logger.error(f"[訂閱按年份自動設 4K] 停止服務失敗：{e}")
