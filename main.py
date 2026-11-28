"""AstrBot 插件：opencode 远程任务助手。

通过群聊把任务下发给本机 opencode 执行：
- 执行模式自动选择：opencode serve API 优先，不可用时降级到本地 opencode run 进程
- 实时推送任务进度（开始/工具调用/完成），敏感命令严格 admin_umos 白名单
- 支持任务列表/详情/取消，serve 后台进程托管

安全模型：
- 下发/取消/serve 管理仅限 admin_umos（未配置时全部只读）
- run_work_dir 必填，用于本地 run 模式执行目录
- 本地 run 严格权限（默认不带 --auto），卡在权限 ask 时超时终止并提示
"""

import asyncio
import ctypes
import json
import os
import time
import traceback
from datetime import datetime, timedelta

from astrbot.api import AstrBotConfig, logger
from astrbot.api.all import MessageChain
from astrbot.api.event import AstrMessageEvent, filter
from astrbot.api.message_components import Plain
from astrbot.api.star import Context, Star, StarTools

from .client import ServeClient, ServeManager

try:
    from .hub_bridge import HUB_PROTOCOL_VERSION, emit_hub_event
except ImportError:
    from hub_bridge import HUB_PROTOCOL_VERSION, emit_hub_event
from .cron import CronExpr
from .runner import RunProcess, permission_rules_to_env
from .scheduler import ScheduleEntry, ScheduleManager, ScheduleStore, validate_cron
from .templates import TEMPLATES, find_template
from .tracker import (
    ProgressHub,
    Task,
    TaskStore,
    format_task,
    format_task_list,
    now_iso,
    status_label,
)

PLUGIN_VERSION = "1.5.4"


def _cfg_int(cfg, key: str, default: int, min_val: int | None = None) -> int:
    """防御性读取整数配置：脏值/空值/布尔值回退默认。"""
    raw = cfg.get(key, default) if cfg is not None else default
    if raw is None or isinstance(raw, bool):
        val = default
    else:
        try:
            val = int(raw)
        except (TypeError, ValueError):
            val = default
    return max(min_val, val) if min_val is not None else val


class RemoteTaskPlugin(Star):
    HUB_PROTOCOL_VERSION = HUB_PROTOCOL_VERSION

    def __init__(self, context: Context, config: AstrBotConfig):
        super().__init__(context)
        self.cfg = config
        self.plugin_dir = os.path.dirname(os.path.abspath(__file__))
        try:
            data_dir = os.path.abspath(
                str(StarTools.get_data_dir("astrbot_plugin_remote_task"))
            )
        except Exception:
            data_dir = os.path.join(
                os.path.dirname(os.path.dirname(self.plugin_dir)),
                "plugin_data",
                "astrbot_plugin_remote_task",
            )
        os.makedirs(data_dir, exist_ok=True)
        self.data_dir = data_dir
        # 仅只读迁移历史旧版数据至 StarTools.get_data_dir()（data/plugin_data/<plugin_name>），所有写入均严格位于标准数据目录
        _legacy_dir = os.path.join(self.plugin_dir, "data")
        if os.path.isdir(_legacy_dir) and os.path.abspath(_legacy_dir) != data_dir:
            import shutil

            try:
                for _fn in os.listdir(_legacy_dir):
                    _sp, _dp = (
                        os.path.join(_legacy_dir, _fn),
                        os.path.join(data_dir, _fn),
                    )
                    if os.path.isfile(_sp) and not os.path.exists(_dp):
                        shutil.copy2(_sp, _dp)
            except Exception:
                pass
        self.store = TaskStore(
            os.path.join(data_dir, "tasks.json"),
            max_tasks=_cfg_int(config, "max_tasks", 50, min_val=1),
            archive_file=os.path.join(data_dir, "archive.json"),
            archive_max=_cfg_int(config, "archive_max", 200, min_val=1),
        )
        self.store.load()
        self._loop = None
        self.hub = ProgressHub(self._on_progress)
        # 定时任务
        self.schedule_store = ScheduleStore(os.path.join(data_dir, "schedule.json"))
        self.schedule_store.load()
        self.schedule_manager = ScheduleManager(self.schedule_store, self._submit)
        # 执行资源
        self._watch: dict[str, asyncio.Task] = {}  # 任务监视协程
        self._runners: dict[str, RunProcess] = {}  # run 模式进程
        self._task_by_session: dict[str, str] = {}  # serve 会话 → 任务 ID
        self._serve_done: set[str] = set()
        self._serve_activity: dict[str, float] = {}  # 会话最后活动时间
        self._dedup: dict[str, float] = {}  # 跨平台同消息（message_id）去重
        self._task_permissions: dict[str, dict] = {}  # 任务 ID → 挂起权限请求信息
        # serve
        serve_url = config.get("serve_url", "") or ""
        serve_user = self._resolve_cred(config.get("serve_username", "") or "")
        serve_pass = self._resolve_cred(config.get("serve_password", "") or "")
        self.serve_client = (
            ServeClient(serve_url, serve_user, serve_pass) if serve_url else None
        )
        self.serve_manager = ServeManager(
            os.path.join(data_dir, "serve.json"),
            opencode_exe=config.get("opencode_exe", "") or None,
        )
        self._serve_listening = False
        self._bg_task: asyncio.Task | None = None

    # ---------- 生命周期 ----------

    def _get_loop(self):
        try:
            self._loop = asyncio.get_running_loop()
        except RuntimeError:
            pass
        return self._loop

    async def initialize(self):
        """插件加载/热重载后异步初始化：注册定时任务 + 启动 serve 监听（幂等）"""
        self._get_loop()
        bg = getattr(self, "_bg_task", None)
        if bg is not None and not bg.done():
            return
        try:
            self._bg_task = asyncio.create_task(self._start_background())
            self._bg_task.add_done_callback(self._on_bg_done)
        except Exception as e:  # noqa: BLE001
            logger.warning(f"【remote_task】后台任务启动失败: {e}")

    async def terminate(self):
        """插件卸载/重载时清理后台监听、SSE 连接与监视任务"""
        self._serve_listening = False
        sc = getattr(self, "serve_client", None)
        if sc and hasattr(sc, "close"):
            sc.close()
        tasks_to_cancel: list[asyncio.Task] = []
        bg = getattr(self, "_bg_task", None)
        if bg and not bg.done():
            bg.cancel()
            tasks_to_cancel.append(bg)
        for watcher in list(getattr(self, "_watch", {}).values()):
            if watcher and not watcher.done():
                watcher.cancel()
                tasks_to_cancel.append(watcher)
        if tasks_to_cancel:
            await asyncio.gather(*tasks_to_cancel, return_exceptions=True)
        for runner in list(getattr(self, "_runners", {}).values()):
            try:
                await runner.cancel()
            except Exception:  # noqa: BLE001
                pass
        self._bg_task = None

    def _on_bg_done(self, task):
        if task is self._bg_task:
            self._bg_task = None
        self._serve_listening = False

    async def _start_background(self):
        """注册定时任务 + 启动 serve 监听（幂等，重复调用不叠加）"""
        try:
            cron_manager = self._cron_manager()
            n = await self.schedule_manager.register_all(cron_manager)
            if n:
                logger.info(f"【remote_task】已注册 {n} 个定时任务")
            if not self.serve_client:
                return
            if not self.cfg.get("serve_listen", True):
                return
            if not self._serve_listening:
                self._serve_listening = True
                await self._serve_listener()
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            logger.warning(f"【remote_task】后台初始化失败: {e}")
        finally:
            self._serve_listening = False

    async def _serve_listener(self):
        if self.serve_client:
            await self.serve_client.listen_loop(self._on_serve_event, self._get_loop())

    # ---------- 命令 ----------

    @filter.command("任务", alias={"task"})
    async def task_cmd(self, event: AstrMessageEvent):
        """任务管理：/任务 <描述>、/任务 列表、/任务 详情 <id>、/任务 取消 <id>、/任务 模式、/任务 serve <状态|启动|停止>"""
        if not self.cfg.get("enabled", True):
            return
        if self._is_self_message(event):
            return
        if self._is_repeat_message(event):
            return
        try:
            text = await self._handle(event)
        except Exception as e:  # noqa: BLE001
            logger.exception("任务命令处理失败")
            text = f"任务命令执行失败: {e}"
        await self._safe_send(event, text)

    @staticmethod
    def _is_self_message(event: AstrMessageEvent) -> bool:
        """机器人自己发出去的消息（回传）不处理，避免递归"""
        raw = getattr(getattr(event, "message_obj", None), "raw_message", None)
        if isinstance(raw, dict):
            sender = raw.get("user_id", "")
            self_id = raw.get("self_id", "")
            return bool(sender) and sender == self_id
        return False

    def _is_repeat_message(self, event: AstrMessageEvent) -> bool:
        """同一条群消息经多平台重复到达（相同 message_id）时只处理一次"""
        raw = getattr(getattr(event, "message_obj", None), "raw_message", None)
        if not isinstance(raw, dict):
            return False
        mid = str(raw.get("message_id", "") or "")
        if not mid:
            return False
        now = time.time()
        prev = self._dedup.get(mid)
        self._dedup[mid] = now
        if len(self._dedup) > 256:
            stale = [k for k, v in self._dedup.items() if now - v > 10]
            for k in stale:
                self._dedup.pop(k, None)
        if prev is not None and now - prev < 2.0:
            return True
        return False

    @staticmethod
    async def _safe_send(event: AstrMessageEvent, text: str):
        """发送回复，失败仅记录（防止死连接阻塞或异常外抛）"""
        try:
            await event.send(MessageChain([Plain(text)]))
        except Exception as e:  # noqa: BLE001
            logger.warning(f"回复发送失败: {e!r}")

    @staticmethod
    def _strip_self_cmd(text: str, cmd_name: str) -> str:
        """剥掉消息开头的命令名（AstrBot filter 不修改 message_str）"""
        t = text.strip()
        for v in (cmd_name, "/" + cmd_name):
            if t == v:
                return ""
            if t.startswith(v + " "):
                return t[len(v) :].strip()
        return t

    @filter.command("任务列表", alias={"任务list"})
    async def task_list_cmd(self, event: AstrMessageEvent):
        """紧凑形式：/任务列表"""
        if not self.cfg.get("enabled", True):
            return
        if self._is_self_message(event):
            return
        if self._is_repeat_message(event):
            return
        await self._safe_send(event, format_task_list(self.store.list_recent(10)))

    @filter.command("任务模式")
    async def task_mode_cmd(self, event: AstrMessageEvent):
        """紧凑形式：/任务模式"""
        if not self.cfg.get("enabled", True):
            return
        if self._is_self_message(event):
            return
        if self._is_repeat_message(event):
            return
        await self._safe_send(event, await asyncio.to_thread(self._mode_report))

    @filter.command("任务详情")
    async def task_detail_cmd(self, event: AstrMessageEvent):
        """紧凑形式：/任务详情 <id>"""
        if not self.cfg.get("enabled", True):
            return
        if self._is_self_message(event):
            return
        if self._is_repeat_message(event):
            return
        tokens = self._strip_self_cmd(event.message_str, "任务详情").split()
        if not tokens:
            text = "用法: /任务详情 <id>"
        else:
            t = self.store.get(tokens[0])
            text = format_task(t) if t else f"任务不存在: {tokens[0]}"
        await self._safe_send(event, text)

    @filter.command("任务取消")
    async def task_cancel_cmd(self, event: AstrMessageEvent):
        """紧凑形式：/任务取消 <id>"""
        if not self.cfg.get("enabled", True):
            return
        if self._is_self_message(event):
            return
        if self._is_repeat_message(event):
            return
        tokens = self._strip_self_cmd(event.message_str, "任务取消").split()
        if not tokens:
            text = "用法: /任务取消 <id>"
        elif not self._is_admin(event):
            text = self._deny()
        else:
            text = await self._cancel(tokens[0])
        await self._safe_send(event, text)

    @filter.command("任务同意", alias={"任务放行"})
    async def task_approve_cmd(self, event: AstrMessageEvent):
        """紧凑形式：/任务同意 <id> [always]（放行挂起的权限请求）"""
        if not self.cfg.get("enabled", True):
            return
        if self._is_self_message(event):
            return
        if self._is_repeat_message(event):
            return
        tokens = self._strip_self_cmd(event.message_str, "任务同意").split()
        if not tokens:
            text = "用法: /任务同意 <id> [always]"
        elif not self._is_admin(event):
            text = self._deny()
        else:
            remember = len(tokens) > 1 and tokens[1].lower() in ("always", "记住")
            text = await self._respond_permission(tokens[0], True, remember)
        await self._safe_send(event, text)

    @filter.command("任务拒绝")
    async def task_reject_cmd(self, event: AstrMessageEvent):
        """紧凑形式：/任务拒绝 <id>（拒绝挂起的权限请求）"""
        if not self.cfg.get("enabled", True):
            return
        if self._is_self_message(event):
            return
        if self._is_repeat_message(event):
            return
        tokens = self._strip_self_cmd(event.message_str, "任务拒绝").split()
        if not tokens:
            text = "用法: /任务拒绝 <id>"
        elif not self._is_admin(event):
            text = self._deny()
        else:
            text = await self._respond_permission(tokens[0], False)
        await self._safe_send(event, text)

    @filter.command("任务下发", alias={"任务执行", "任务跑"})
    async def task_submit_cmd(self, event: AstrMessageEvent):
        """紧凑形式：/任务下发 <描述>"""
        if not self.cfg.get("enabled", True):
            return
        if self._is_self_message(event):
            return
        if self._is_repeat_message(event):
            return
        desc = self._strip_self_cmd(event.message_str, "任务下发")
        if desc.startswith("任务执行 "):
            desc = desc[len("任务执行 ") :].strip()
        if desc.startswith("任务跑 "):
            desc = desc[len("任务跑 ") :].strip()
        if not desc:
            text = "用法: /任务下发 <任务描述> [--callback @群ID|u@用户ID]"
        elif not self._is_admin(event):
            text = self._deny()
        else:
            desc, callback_raw = self._extract_callback(desc)
            text = await self._submit(
                desc,
                str(event.session),
                self._event_self_id(event),
                str(event.get_sender_id() or ""),
                callback_raw,
            )
        await self._safe_send(event, text)

    @filter.command("任务serve")
    async def task_serve_cmd(self, event: AstrMessageEvent):
        """紧凑形式：/任务serve 状态|启动|停止"""
        if not self.cfg.get("enabled", True):
            return
        if self._is_self_message(event):
            return
        if self._is_repeat_message(event):
            return
        if not self._is_admin(event):
            text = self._deny()
        else:
            tokens = self._strip_self_cmd(event.message_str, "任务serve").split()
            text = await self._handle_serve(tokens if tokens else ["状态"])
        await self._safe_send(event, text)

    async def _handle(self, event: AstrMessageEvent) -> str:
        arg = event.message_str.strip()
        # 兼容带命令前缀（如「任务 列表」）与纯参数（如「列表」）两种形式
        for prefix in ("任务", "/任务", "task", "/task"):
            if arg == prefix:
                arg = ""
                break
            if arg.startswith(prefix + " "):
                arg = arg[len(prefix) :].strip()
                break
        tokens = arg.split()
        if not tokens:
            return self._usage()
        is_admin = self._is_admin(event)
        cmd = tokens[0]

        if cmd == "列表":
            return format_task_list(self.store.list_recent(10))
        if cmd == "详情":
            if len(tokens) < 2:
                return "用法: /任务 详情 <id>"
            t = self.store.get(tokens[1])
            return format_task(t) if t else f"任务不存在: {tokens[1]}"
        if cmd == "模式":
            return await asyncio.to_thread(self._mode_report)
        if cmd == "serve":
            if not is_admin:
                return self._deny()
            return await self._handle_serve(tokens[1:] if len(tokens) > 1 else ["状态"])
        if cmd == "取消":
            if not is_admin:
                return self._deny()
            if len(tokens) < 2:
                return "用法: /任务 取消 <id>"
            return await self._cancel(tokens[1])
        if cmd == "同意":
            if not is_admin:
                return self._deny()
            if len(tokens) < 2:
                return "用法: /任务 同意 <id> [always]"
            remember = len(tokens) > 2 and tokens[2].lower() in ("always", "记住")
            return await self._respond_permission(tokens[1], True, remember)
        if cmd == "拒绝":
            if not is_admin:
                return self._deny()
            if len(tokens) < 2:
                return "用法: /任务 拒绝 <id>"
            return await self._respond_permission(tokens[1], False)
        if cmd in ("下发", "执行", "跑"):
            if not is_admin:
                return self._deny()
            desc = " ".join(tokens[1:])
            desc, callback_raw = self._extract_callback(desc)
            if not desc:
                return "用法: /任务 下发 <任务描述>（或直接 /任务 <描述>）"
            return await self._submit(
                desc,
                str(event.session),
                self._event_self_id(event),
                str(event.get_sender_id() or ""),
                callback_raw,
            )
        if cmd == "定时":
            if not is_admin:
                return self._deny()
            return await self._schedule_cmd(
                tokens[1:] if len(tokens) > 1 else [],
                str(event.session),
                self._event_self_id(event),
            )
        if cmd in ("归档", "历史"):
            if not is_admin:
                return self._deny()
            return self._archive_cmd(tokens[1:] if len(tokens) > 1 else [])
        if cmd in ("日志", "log", "logs"):
            if len(tokens) < 2:
                return "用法: /任务 日志 <id> [条数]"
            limit = 10
            if len(tokens) > 2 and tokens[2].isdigit():
                limit = max(1, min(int(tokens[2]), 50))
            return self._logs_cmd(tokens[1], limit)
        if cmd in ("重试", "retry"):
            if not is_admin:
                return self._deny()
            if len(tokens) < 2:
                return "用法: /任务 重试 <id>"
            return await self._retry_task_cmd(tokens[1], event)
        if cmd in ("模板", "template"):
            return await self._template_cmd(
                tokens[1:] if len(tokens) > 1 else [], event
            )
        if cmd in ("日历", "calendar"):
            if not is_admin:
                return self._deny()
            return self._calendar_cmd(tokens[1:] if len(tokens) > 1 else [])
        # 默认整条视为任务描述
        if not is_admin:
            return self._deny()
        desc, callback_raw = self._extract_callback(" ".join(tokens))
        return await self._submit(
            desc,
            str(event.session),
            self._event_self_id(event),
            str(event.get_sender_id() or ""),
            callback_raw,
        )

    def _usage(self) -> str:
        return (
            "任务命令可用:\n"
            "/任务 <描述> 下发任务（自动选执行模式）\n"
            "/任务列表 /任务详情 <id> /任务取消 <id>\n"
            "/任务 同意 <id> [always] 放行挂起权限 / /任务 拒绝 <id> 拒绝\n"
            "/任务模式 /任务 serve 状态|启动|停止\n"
            "/任务 定时 <cron> <描述> 创建定时任务（5 段 cron）\n"
            "/任务 定时列表 / 定时 删除 <id>\n"
            "/任务 模板 列表 / 显示 <名称> / 创建 <名称> [k=v] 模板库\n"
            "/任务 日历 [N] 未来 N 天任务排期（默认 7 天）\n"
            "/任务 归档 查看最近归档 / 归档 <id> 查看归档详情\n"
            "/任务 日志 <id> [N] 查看任务执行节点日志 / /任务 重试 <id> 重新下发任务"
        )

    def _logs_cmd(self, task_id: str, limit: int = 10) -> str:
        """查看任务进度节点与错误日志（含归档任务）"""
        t = self.store.get(task_id) or self.store.get_archived(task_id)
        if not t:
            return f"任务不存在: {task_id}"
        items = list(t.items or [])
        lines = [f"📋 任务 #{t.id} [{status_label(t.status)}] 日志"]
        if not items:
            lines.append("（暂无过程节点记录）")
        else:
            tail = items[-limit:]
            if len(items) > len(tail):
                lines.append(f"（仅显示最近 {len(tail)}/{len(items)} 条）")
            for it in tail:
                ts = it.get("t", "")
                kind = it.get("kind", "")
                txt = str(it.get("text", "")).replace("\n", " ")[:120]
                lines.append(f"[{ts}] ({kind}) {txt}")
        if t.error:
            lines.append(f"错误: {t.error}")
        return "\n".join(lines)

    async def _retry_task_cmd(self, task_id: str, event: AstrMessageEvent) -> str:
        """按原描述与回调目标重新下发任务"""
        t = self.store.get(task_id) or self.store.get_archived(task_id)
        if not t:
            return f"任务不存在: {task_id}"
        if t.status in ("pending", "running"):
            return f"任务 #{t.id} 当前仍在{status_label(t.status)}，无需重试"
        return await self._submit(
            t.desc,
            str(event.session),
            self._event_self_id(event),
            str(event.get_sender_id() or ""),
            t.callback_target,
        )

    # ---------- 定时任务与归档 ----------

    def _cron_manager(self):
        return getattr(self.context, "cron_manager", None)

    async def _schedule_cmd(
        self, args: list[str], creator_umo: str, creator_self_id: str
    ) -> str:
        if not args:
            return "用法: /任务 定时 <cron> <任务描述>\n例: /任务 定时 0 9 * * * 汇总昨天的更新\ncron 为 5 段式（分 时 日 月 周）"
        if args[0] in ("列表", "list"):
            entries = self.schedule_store.all()
            if not entries:
                return "暂无定时任务。用法: /任务 定时 0 9 * * * <描述>"
            lines = [f"定时任务（共 {len(entries)} 个）:", "━━━━━━━━━━━━━━━━━━"]
            for e in reversed(entries):
                state = "启用" if e.enabled else "停用"
                lines.append(f"#{e.id} [{state}] {e.cron} {e.desc[:40]}")
            return "\n".join(lines)
        if args[0] in ("删除", "del", "remove"):
            if len(args) < 2:
                return "用法: /任务 定时 删除 <id>"
            eid = args[1]
            if not self.schedule_store.remove(eid):
                return f"定时任务不存在: {eid}"
            await self.schedule_manager.remove_job(self._cron_manager(), eid)
            return f"🗑️ 已删除定时任务 {eid}"
        # 新建：cron 表达式（5 段）+ 描述
        cron = " ".join(args[:5])
        desc = " ".join(args[5:])
        return await self._create_schedule(cron, desc, creator_umo, creator_self_id)

    async def _create_schedule(
        self, cron: str, desc: str, creator_umo: str, creator_self_id: str
    ) -> str:
        """创建一条定时任务并注册到调度器（定时命令与模板创建共用）"""
        if not validate_cron(cron):
            return "❌ cron 表达式格式不正确（应为 5 段: 分 时 日 月 周，如 0 9 * * *）"
        if not desc:
            return "❌ 缺少任务描述。用法: /任务 定时 <cron> <描述>"
        used = {e.id for e in self.schedule_store.all()}
        entry = ScheduleEntry(
            entry_id=self.schedule_store.next_id(used),
            cron=cron,
            desc=desc,
            creator_umo=creator_umo,
            creator_self_id=creator_self_id,
        )
        self.schedule_store.add(entry)
        n = await self.schedule_manager.register_all(self._cron_manager())
        return f"✅ 已创建定时任务 #{entry.id}（{cron}）: {desc}\n当前已注册 {n} 个定时任务到调度器"

    def _archive_cmd(self, args: list[str]) -> str:
        if not args:
            all_archived = self.store.list_archived(0)
            tasks = all_archived[-10:][::-1]
            if not tasks:
                return "归档为空。任务超过上限（max_tasks）被裁剪后会自动归档。"
            lines = [f"📦 最近归档（共 {len(all_archived)} 条）:", "━━━━━━━━━━━━━━━━━━"]
            lines.append(
                "\n".join(
                    f"#{t.id} [{status_label(t.status)}] {t.desc[:60]} @{t.created_at}"
                    for t in tasks
                )
            )
            return "\n".join(lines)
        t = self.store.get_archived(args[0])
        if t is None:
            return f"归档中不存在任务: {args[0]}"
        return format_task(t) + "\n(归档任务，不在当前列表)"

    # ---------- 任务模板库 ----------

    async def _template_cmd(self, args: list[str], event: AstrMessageEvent) -> str:
        """任务模板库: 列表 / 显示 <名称> / 创建 <名称> [k=v]（创建走现有定时任务流程）"""
        if not args:
            return "用法: /任务 模板 列表 | 显示 <模板名称> | 创建 <模板名称> [参数k=v]\n例: /任务 模板 创建 每日备份 backup_dir=D:\\data"
        sub = args[0]
        if sub in ("列表", "list"):
            lines = [f"📚 任务模板（共 {len(TEMPLATES)} 个）:", "━━━━━━━━━━━━━━━━━━"]
            for tpl in TEMPLATES:
                lines += tpl.to_lines()
            lines.append("创建: /任务 模板 创建 <名称> [k=v]")
            return "\n".join(lines)
        if sub in ("显示", "show", "查看", "详情"):
            if len(args) < 2:
                return "用法: /任务 模板 显示 <模板名称>"
            tpl = find_template(args[1])
            if not tpl:
                return f"模板不存在: {args[1]}"
            return "\n".join(tpl.detail_lines())
        if sub in ("创建", "create"):
            if not self._is_admin(event):
                return self._deny()
            if len(args) < 2:
                return "用法: /任务 模板 创建 <模板名称> [参数k=v]\n例: /任务 模板 创建 每日备份 backup_dir=D:\\data"
            tpl = find_template(args[1])
            if not tpl:
                return f"模板不存在: {args[1]}"
            cron, command, err = tpl.render(self._parse_kv(args[2:]))
            if err:
                return err
            return await self._create_schedule(
                cron, command, str(event.session), self._event_self_id(event)
            )
        return "用法: /任务 模板 列表 | 显示 <模板名称> | 创建 <模板名称> [参数k=v]"

    @staticmethod
    def _parse_kv(tokens: list[str]) -> dict:
        """解析 k=v 形式的参数列表（容忍脏输入，非 k=v 的 token 直接忽略）"""
        out = {}
        for t in tokens or []:
            if "=" in t:
                k, _, v = t.partition("=")
                k = k.strip()
                if k:
                    out[k] = v.strip()
        return out

    # ---------- 任务日历 ----------

    def _calendar_cmd(self, args: list[str]) -> str:
        """任务日历: 未来 N 天（默认 7，上限 30）各定时任务的触发排期"""
        if args:
            try:
                n = int(args[0])
            except (TypeError, ValueError):
                return "用法: /任务 日历 [天数]（天数须为正整数，默认 7）"
        else:
            n = 7
        n = max(1, min(n, 30))
        entries = [e for e in self.schedule_store.all() if e.enabled]
        if not entries:
            return "暂无启用的定时任务，日历为空"
        # 从下一分钟起算，避免把当前分钟误计入
        now = datetime.now()
        start = now.replace(second=0, microsecond=0) + timedelta(minutes=1)
        by_day: dict = {}
        for e in entries:
            expr = CronExpr.parse(e.cron)
            if expr is None:
                continue  # 脏 cron 跳过，不崩溃
            for dt in expr.next_runs(start, n):
                by_day.setdefault(dt.date(), []).append((dt.strftime("%H:%M"), e))
        if not by_day:
            return f"📅 未来 {n} 天内无定时任务触发排期"
        lines = [f"📅 任务日历（未来 {n} 天）:", "━━━━━━━━━━━━━━━━━━"]
        for day in sorted(by_day):
            lines.append(f"{day} 周{'一二三四五六日'[day.weekday()]}")
            for tstr, e in sorted(by_day[day], key=lambda x: x[0]):
                lines.append(f"  {tstr}  #{e.id} [启用] {e.desc[:40]}")
        return "\n".join(lines)

    # ---------- 结果回调推送 ----------

    @staticmethod
    def _extract_callback(desc: str) -> tuple[str, str]:
        """从任务描述中提取 --callback <目标>（或 --callback=<目标>），返回 (剩余描述, 回调目标原始串)"""
        tokens = (desc or "").split()
        kept: list[str] = []
        callback = ""
        i = 0
        while i < len(tokens):
            t = tokens[i]
            if t in ("--callback", "--cb", "-c") and i + 1 < len(tokens):
                callback = tokens[i + 1]
                i += 2
                continue
            if t.startswith("--callback="):
                callback = t[len("--callback=") :]
                i += 1
                continue
            kept.append(t)
            i += 1
        return " ".join(kept).strip(), callback.strip()

    def _resolve_callback_targets(self, raw: str, session: str = "") -> list[str]:
        """把回调目标原始串解析为 UMO 列表。

        - @群ID       → 沿用会话平台的群聊 UMO（platform:GroupMessage:<id>）
        - u@用户ID    → 沿用会话平台的私聊用户 UMO（platform:FriendMessage:<id>）
        - 其他        → 按逗号分隔视为完整 UMO 透传
        无效项静默丢弃，返回去重后的列表。
        """
        raw = (raw or "").strip()
        if not raw:
            return []
        platform = (session or "").split(":")[0] or "default"
        out: list[str] = []
        for item in raw.replace("，", ",").split(","):
            item = item.strip()
            if not item:
                continue
            if item.startswith("@"):
                gid = item[1:].strip()
                if gid.isdigit():
                    out.append(f"{platform}:GroupMessage:{gid}")
                continue
            if item.lower().startswith("u@"):
                uid = item[2:].strip()
                if uid.isdigit():
                    out.append(f"{platform}:FriendMessage:{uid}")
                continue
            out.append(item)
        seen: set[str] = set()
        return [u for u in out if not (u in seen or seen.add(u))]

    async def _push_result_callback(self, task: Task, text: str):
        """任务结果回调推送：把结果摘要发到任务/配置指定的回调目标（群或用户 UMO）。

        无回调目标时静默跳过，维持原有播报行为。
        """
        raw = (task.callback_target or "").strip() or str(
            self.cfg.get("callback_target", "") or ""
        ).strip()
        targets = self._resolve_callback_targets(raw, task.creator_umo)
        if not targets:
            return
        for umo in targets:
            try:
                await self._send_chain(
                    umo, MessageChain([Plain(text)]), task.creator_self_id
                )
            except Exception as e:  # noqa: BLE001
                logger.warning(f"结果回调推送到 {umo} 失败: {e!r}")

    # ---------- 权限与目标 ----------

    def _is_admin(self, event: AstrMessageEvent) -> bool:
        """是否管理员会话（admin_umos 白名单）"""
        umos = self._admin_umos()
        return str(event.session) in umos if umos else False

    def _admin_umos(self) -> list[str]:
        v = self.cfg.get("admin_umos", "")
        if isinstance(v, str):
            return [x.strip() for x in v.split(",") if x.strip()]
        return list(v or [])

    def _deny(self) -> str:
        umos = self._admin_umos()
        if not umos:
            return (
                "本插件未配置管理员白名单（admin_umos），管理命令不可用。\n"
                "请在插件配置中填写 admin_umos（如 default:GroupMessage:1234567890）后重启 AstrBot。"
            )
        return "你没有执行此命令的权限（不在 admin_umos 白名单内）"

    @staticmethod
    def _event_self_id(event: AstrMessageEvent) -> str:
        """从事件原始消息中提取 self_id（aiocqhttp 平台多连接路由需要）"""
        raw = getattr(getattr(event, "message_obj", None), "raw_message", None)
        if isinstance(raw, dict):
            return str(raw.get("self_id", "") or "")
        return ""

    def _broadcast_targets(self, creator_umo: str) -> list[str]:
        v = self.cfg.get("broadcast_umo", "")
        if isinstance(v, str):
            lst = [x.strip() for x in v.split(",") if x.strip()]
        else:
            lst = list(v or [])
        return lst or ([creator_umo] if creator_umo else [])

    def _first_self_id(self, platform_name: str) -> str:
        """取平台首个已连接 OneBot 客户端的 self_id（多连接路由需要）"""
        try:
            plat = next(
                (
                    p
                    for p in self.context.platform_manager.platform_insts
                    if p.meta().id == platform_name
                ),
                None,
            )
            bot = getattr(plat, "bot", None)
            clients = getattr(bot, "_wsr_api_clients", None) or getattr(
                bot, "_api_clients", None
            )
            if isinstance(clients, dict) and clients:
                return str(next(iter(clients)))
        except Exception:  # noqa: BLE001
            pass
        return ""

    async def _send_chain(self, umo: str, chain, self_id: str) -> bool:
        """发送消息链；aiocqhttp 平台带 self_id 直发（多连接时缺 self_id 会 ApiNotAvailable）"""
        try:
            from astrbot.api.all import MessageType
            from astrbot.core.platform.message_session import MessageSesion
            from astrbot.core.platform.sources.aiocqhttp.aiocqhttp_message_event import (
                AiocqhttpMessageEvent,
            )

            session = MessageSesion.from_str(umo)
            plat = next(
                (
                    p
                    for p in self.context.platform_manager.platform_insts
                    if p.meta().id == session.platform_name
                ),
                None,
            )
            if plat is not None and getattr(plat, "bot", None) is not None:
                sid = self_id or self._first_self_id(session.platform_name)
                if sid:
                    seg = await AiocqhttpMessageEvent._parse_onebot_json(chain)
                    if not seg:
                        # 解析失败：不能视为已发送，走 send_message 回退
                        return False
                    if session.message_type == MessageType.GROUP_MESSAGE:
                        await plat.bot.send_group_msg(
                            group_id=int(session.session_id),
                            message=seg,
                            self_id=sid,
                        )
                    elif session.message_type == MessageType.FRIEND_MESSAGE:
                        await plat.bot.send_private_msg(
                            user_id=int(session.session_id),
                            message=seg,
                            self_id=sid,
                        )
                    return True
        except Exception as e:  # noqa: BLE001
            logger.warning(f"self_id 直发失败（回退 send_message）: {e!r}")
        return await self.context.send_message(umo, chain)

    async def _broadcast(
        self,
        text: str,
        creator_umo: str = "",
        creator_self_id: str = "",
        mention_user_id: str = "",
    ):
        for umo in self._broadcast_targets(creator_umo):
            try:
                chain = self._build_chain(text, umo, mention_user_id)
                await self._send_chain(umo, chain, creator_self_id)
            except Exception as e:  # noqa: BLE001
                logger.warning(f"播报到 {umo} 失败: {e!r}\n{traceback.format_exc()}")

    def _build_chain(self, text: str, umo: str, mention_user_id: str = ""):
        """构建播报消息链；onebot 群内且配置开启时 @ 下发者"""
        comps = []
        if (
            mention_user_id
            and mention_user_id.isdigit()
            and umo.startswith("onebot:")
            and "GroupMessage" in umo
            and self.cfg.get("notify_mention_creator", True)
        ):
            try:
                from astrbot.api.message_components import At

                comps.append(At(qq=int(mention_user_id)))
            except Exception:  # noqa: BLE001
                pass
        comps.append(Plain(text))
        return MessageChain(comps)

    @staticmethod
    def _result_tail(summary: str) -> str:
        """完成播报的结果段：无输出时提示；结果疑似含错误时附 ⚠️ 高亮"""
        s = (summary or "").strip()
        if not s:
            return "\n结果: （无文本输出）"
        low = s.lower()
        warn = any(
            m in low
            for m in ("error", "fail", "failed", "失败", "错误", "异常", "出错")
        )
        return f"\n结果: {RemoteTaskPlugin._clip(s)}" + (
            "\n⚠️ 结果可能包含错误，请查看详情" if warn else ""
        )

    async def _on_progress(self, task_id: str, kind: str, text: str):
        """进度事件（限流后）广播到群"""
        t = self.store.get(task_id)
        if not t:
            return
        if not self.cfg.get("progress_push", True):
            return
        label = {
            "text": "回复",
            "tool": "工具调用",
            "permission": "权限",
            "done": "完成",
        }.get(kind, kind)
        prefix = f"任务 #{task_id} [{label}]\n"
        lines = text.splitlines()
        shown = lines[0] if lines else text
        if len(shown) > 160:
            shown = shown[:157] + "..."
        content = shown if label in ("回复", "done") else f"{shown}"
        await self._broadcast(prefix + content, t.creator_umo, t.creator_self_id)

    # ---------- serve 进程管理 ----------

    async def _handle_serve(self, tokens: list[str]) -> str:
        sub = tokens[0] if tokens else "状态"
        if sub in ("状态", "status"):
            st = await asyncio.to_thread(self.serve_manager.status)
            probe = await asyncio.to_thread(self._probe_line)
            return st + "\n" + probe
        if sub in ("启动", "start"):
            port = _cfg_int(self.cfg, "serve_port", 4096, min_val=1)
            host = self.cfg.get("serve_host", "127.0.0.1") or "127.0.0.1"
            pid, msg = await asyncio.to_thread(self.serve_manager.spawn, port, host)
            # 进程启动需数秒，轮询探测避免误报"连接失败"
            line = await asyncio.to_thread(self._probe_with_retry)
            return f"serve {msg}（PID {pid or '无'}）\n" + line
        if sub in ("停止", "stop"):
            return await asyncio.to_thread(self.serve_manager.stop)
        return "用法: /任务 serve 状态|启动|停止"

    def _probe_with_retry(self, tries: int = 8, delay: float = 1.0) -> str:
        if not self.serve_client:
            return "serve 客户端未配置（serve_url 为空）"
        for _ in range(tries):
            if self.serve_client.probe():
                return "serve 可用: 是（连接成功）"
            time.sleep(delay)
        return "serve 可用: 否（连接失败，任务将走本地 run）"

    def _probe_line(self) -> str:
        if not self.serve_client:
            return "serve 客户端未配置（serve_url 为空）"
        return "serve 可用: " + (
            "是（连接成功）"
            if self.serve_client.probe()
            else "否（连接失败，任务将走本地 run）"
        )

    def _mode_report(self) -> str:
        mode, reason = self._decide_mode()
        work = self._work_dir()
        return f"当前执行模式: {mode}\n原因: {reason}\n工作目录: {work or '未配置'}"

    # ---------- 模式决策 ----------

    def _decide_mode(self) -> tuple[str, str]:
        if self.serve_client and self.serve_client.probe():
            return "serve", "serve 服务可用"
        work = self._work_dir()
        if not work:
            return "不可执行", "serve 不可用且 run_work_dir 未配置"
        if not os.path.isdir(work):
            return "不可执行", f"serve 不可用且工作目录不存在: {work}"
        return "run", "serve 不可用，降级本地 run"

    def _work_dir(self) -> str:
        rel = self.cfg.get("run_work_dir", "") or ""
        if not rel:
            return ""
        if not os.path.isabs(rel):
            rel = os.path.join(self.plugin_dir, rel)
        rel = os.path.expandvars(os.path.expanduser(rel))
        return rel

    def _run_permission_extra(self) -> dict:
        """从 run_permission_allow 配置（JSON）构造 run 进程环境注入"""
        raw = self.cfg.get("run_permission_allow", "") or ""
        if not isinstance(raw, str) or not raw.strip():
            return {}
        try:
            rules = json.loads(raw)
        except ValueError as e:
            logger.warning(f"run_permission_allow 不是合法 JSON，已忽略: {e}")
            return {}
        if not isinstance(rules, dict) or not rules:
            return {}
        return permission_rules_to_env(rules)

    # ---------- 任务执行 ----------

    async def _submit(
        self,
        desc: str,
        creator_umo: str,
        creator_self_id: str = "",
        creator_user_id: str = "",
        callback_raw: str = "",
    ) -> str:
        mode, reason = await asyncio.to_thread(self._decide_mode)
        if mode == "不可执行":
            return f"无法下发任务: {reason}"
        task = self.store.add(
            Task(
                id=self.store.next_id(),
                desc=desc,
                creator_umo=creator_umo,
                creator_self_id=creator_self_id,
                creator_user_id=creator_user_id,
                mode=mode,
                callback_target=",".join(
                    self._resolve_callback_targets(callback_raw, creator_umo)
                ),
            )
        )
        logger.info(f"任务 #{task.id} 下发（{mode}）: {desc}")
        await self._broadcast(
            f"[任务] {creator_umo} 下发任务 #{task.id}（{mode}）: {desc}",
            creator_umo,
            creator_self_id,
        )
        watcher = asyncio.create_task(self._execute(task))
        self._watch[task.id] = watcher
        return (
            f"任务 #{task.id} 已受理（模式: {'serve API' if mode == 'serve' else '本地 run'}）\n"
            f"说明: {reason}\n"
            f"命令: {desc}"
        )

    async def _execute(self, task: Task):
        try:
            await self._execute_with_retry(task)
            latest = self.store.get(task.id)
            if latest:
                ev = (
                    "remote_task.completed"
                    if latest.status == "done"
                    else ("remote_task.failed" if latest.status == "failed" else "")
                )
                if ev:
                    emit_hub_event(
                        "astrbot_plugin_remote_task",
                        ev,
                        {
                            "task_id": task.id,
                            "status": latest.status,
                            "umo": task.creator_umo,
                            "summary": f"任务 #{task.id} ({latest.status}): {task.desc[:120]}",
                        },
                        self.context,
                    )
        except asyncio.CancelledError:
            # 被管理员取消：尽力终止遗留 run 进程后退出
            runner = self._runners.pop(task.id, None)
            if runner:
                try:
                    await runner.cancel()
                except Exception:  # noqa: BLE001
                    pass
            raise
        except Exception as e:  # noqa: BLE001
            logger.exception(f"任务 #{task.id} 执行异常")
            self.store.update(
                task.id, status="failed", error=str(e), finished_at=now_iso()
            )
            await self._broadcast(
                f"任务 #{task.id} 执行异常: {e}", task.creator_umo, task.creator_self_id
            )
            await self._push_result_callback(task, f"📬 任务 #{task.id} 执行异常: {e}")
            emit_hub_event(
                "astrbot_plugin_remote_task",
                "remote_task.failed",
                {
                    "task_id": task.id,
                    "status": "failed",
                    "umo": task.creator_umo,
                    "summary": f"任务 #{task.id} 异常: {e}",
                },
                self.context,
            )
        finally:
            self._watch.pop(task.id, None)

    async def _execute_with_retry(self, task: Task):
        """执行任务，失败时按配置自动重试（retry_max 次，间隔 retry_interval_seconds）"""
        try:
            max_retries = max(0, int(self.cfg.get("retry_max", 0)))
        except (TypeError, ValueError):
            max_retries = 0
        attempt = 0
        while True:
            if task.mode == "serve":
                await self._execute_serve(task)
            else:
                await self._execute_run(task)
            # 仅失败状态可重试（已取消/已完成/成功不重试）
            if self._get_status(task.id) != "failed" or attempt >= max_retries:
                break
            attempt += 1
            try:
                delay = max(1, int(self.cfg.get("retry_interval_seconds", 60)))
            except (TypeError, ValueError):
                delay = 60
            # 清掉旧运行资源引用（run 进程已结束；serve 会话映射已清理）
            self._runners.pop(task.id, None)
            self.store.update(
                task.id,
                status="pending",
                error="",
                finished_at="",
                retry_count=attempt,
            )
            await self._broadcast(
                f"任务 #{task.id} 第 {attempt}/{max_retries} 次重试（{delay} 秒后）",
                task.creator_umo,
                task.creator_self_id,
            )
            try:
                await asyncio.sleep(delay)
            except asyncio.CancelledError:
                # 重试等待期间被取消：任务维持 pending 并在重启后归为 failed
                raise
        # 重试耗尽后最终失败状态补一次提示
        if (
            self._get_status(task.id) == "failed"
            and task.retry_count > 0
            and attempt == max_retries
        ):
            await self._broadcast(
                f"任务 #{task.id} 重试 {max_retries} 次后仍失败",
                task.creator_umo,
                task.creator_self_id,
            )

    async def _execute_run(self, task: Task):
        if self._get_status(task.id) == "aborted":
            return
        # run 模式无 TTY：resolve 为 ask 的权限会挂起进程，按配置把规则注入内联配置放行
        env_extra = self._run_permission_extra()
        runner = RunProcess(
            task_id=task.id,
            desc=task.desc,
            work_dir=self._work_dir(),
            timeout_no_output=_cfg_int(
                self.cfg, "run_no_output_timeout_seconds", 120, min_val=10
            ),
            auto_approve=bool(self.cfg.get("run_auto_approve", False)),
            on_event=self._on_run_event,
            opencode_exe=self.cfg.get("opencode_exe", "") or None,
            env_extra=env_extra,
        )
        self._runners[task.id] = runner
        ok = await runner.start()
        if not ok:
            self.store.update(
                task.id, status="failed", error=runner.error, finished_at=now_iso()
            )
            await self._broadcast(
                f"任务 #{task.id} 启动失败: {runner.error}",
                task.creator_umo,
                task.creator_self_id,
                task.creator_user_id,
            )
            return
        self.store.update(task.id, status="running", pid=runner.pid)
        await self._broadcast(
            f"任务 #{task.id} 开始执行（本地 run，PID {runner.pid}）",
            task.creator_umo,
            task.creator_self_id,
        )
        status = await runner.wait()
        t = self.store.get(task.id)
        summary = (t.summary if t else "") or (runner.error or "")
        if status == "done":
            self.store.update(
                task.id, status="done", summary=summary, finished_at=now_iso()
            )
            await self._broadcast(
                f"任务 #{task.id} 完成{self._result_tail(summary)}",
                task.creator_umo,
                task.creator_self_id,
                task.creator_user_id,
            )
            rc = runner.returncode if runner.returncode is not None else 0
            await self._push_result_callback(
                task,
                f"📬 任务 #{task.id} 完成（退出码 {rc}）{self._result_tail(summary)}",
            )
        elif status == "aborted":
            self.store.update(task.id, status="aborted", finished_at=now_iso())
            await self._broadcast(
                f"任务 #{task.id} 已取消", task.creator_umo, task.creator_self_id
            )
        else:
            self.store.update(
                task.id, status="failed", error=runner.error, finished_at=now_iso()
            )
            await self._broadcast(
                f"任务 #{task.id} 失败: {self._clip(runner.error)}",
                task.creator_umo,
                task.creator_self_id,
                task.creator_user_id,
            )
            await self._push_result_callback(
                task,
                f"📬 任务 #{task.id} 失败{self._result_tail(runner.error)}",
            )

    async def _on_run_event(self, task_id: str, kind: str, text: str):
        """run 进程事件 → 记录 + 限流推送"""
        self.store.add_item(task_id, {"t": now_iso(), "kind": kind, "text": text})
        if kind == "text":
            # 事件高频触发，不落盘，任务终结时随状态变更统一保存
            self.store.update(task_id, save=False, summary=text[:2000])
        elif kind == "permission":
            await self._broadcast(
                f"任务 #{task_id} 请求权限（{text}）\n"
                "本地 run 模式无法动态审批：请在插件配置 run_permission_allow "
                "中放行该权限后重跑，或开启 run_auto_approve 全部放行",
                self._creator_of(task_id),
                self._creator_self_of(task_id),
            )
        await self.hub.emit(task_id, kind, text)

    def _creator_of(self, task_id: str) -> str:
        t = self.store.get(task_id)
        return t.creator_umo if t else ""

    def _creator_self_of(self, task_id: str) -> str:
        t = self.store.get(task_id)
        return t.creator_self_id if t else ""

    def _get_status(self, task_id: str) -> str:
        t = self.store.get(task_id)
        return t.status if t else ""

    async def _execute_serve(self, task: Task):
        if self._get_status(task.id) == "aborted":
            return
        sid = await asyncio.to_thread(self.serve_client.create_session, task.desc)
        if not sid:
            self.store.update(
                task.id,
                status="failed",
                error="创建 serve 会话失败",
                finished_at=now_iso(),
            )
            await self._broadcast(
                f"任务 #{task.id} 创建会话失败", task.creator_umo, task.creator_self_id
            )
            return
        self._task_by_session[sid] = task.id
        if self._get_status(task.id) == "aborted":
            self._task_by_session.pop(sid, None)
            return
        if not await asyncio.to_thread(self.serve_client.send_prompt, sid, task.desc):
            self._task_by_session.pop(sid, None)
            self.store.update(
                task.id,
                status="failed",
                error="serve 下发 prompt 失败",
                finished_at=now_iso(),
            )
            await self._broadcast(
                f"任务 #{task.id} 下发 prompt 失败",
                task.creator_umo,
                task.creator_self_id,
            )
            return
        self.store.update(task.id, status="running", session_id=sid)
        await self._broadcast(
            f"任务 #{task.id} 开始执行（serve API，会话 {sid[:8]}）",
            task.creator_umo,
            task.creator_self_id,
        )
        timeout = max(
            30, _cfg_int(self.cfg, "run_no_output_timeout_seconds", 120, min_val=10) * 6
        )
        idle_limit = _cfg_int(self.cfg, "serve_idle_complete_seconds", 60, min_val=30)
        deadline = time.monotonic() + timeout
        completed = False
        last_poll = 0.0
        while time.monotonic() < deadline:
            if self._get_status(task.id) == "aborted":
                break
            if sid in self._serve_done:
                completed = True
                break
            now_mono = time.monotonic()
            if now_mono - last_poll >= 5:
                last_poll = now_mono
                if await asyncio.to_thread(self.serve_client.is_finished, sid):
                    completed = True
                    break
            if sid in self._serve_activity and (
                now_mono - self._serve_activity[sid] > idle_limit
            ):
                # 长时间无会话事件，视为执行完毕
                completed = True
                break
            await asyncio.sleep(2)
        self._task_by_session.pop(sid, None)
        self._serve_activity.pop(sid, None)
        self._serve_done.discard(sid)
        self._task_permissions.pop(task.id, None)
        if self._get_status(task.id) == "aborted":
            return
        text = await asyncio.to_thread(
            self.serve_client.get_message_text,
            sid,
            _cfg_int(self.cfg, "result_max_chars", 500, min_val=50),
        )
        if completed:
            status = "done"
            summary = text
        else:
            status = "failed"
            summary = ""
        if status == "done":
            self.store.update(
                task.id, status="done", summary=summary, finished_at=now_iso()
            )
            await self._broadcast(
                f"任务 #{task.id} 完成{self._result_tail(summary)}",
                task.creator_umo,
                task.creator_self_id,
                task.creator_user_id,
            )
            await self._push_result_callback(
                task,
                f"📬 任务 #{task.id} 完成（serve API）{self._result_tail(summary)}",
            )
        else:
            self.store.update(
                task.id,
                status="failed",
                error="serve 会话超时未完成",
                finished_at=now_iso(),
            )
            await self._broadcast(
                f"任务 #{task.id} 超时未完成（无完成事件，已视为失败）",
                task.creator_umo,
                task.creator_self_id,
                task.creator_user_id,
            )
            await self._push_result_callback(
                task,
                f"📬 任务 #{task.id} 失败（serve 会话超时未完成）",
            )

    async def _on_serve_event(self, kind: str, session_id: str, text: str, meta=None):
        """serve 全局事件 → 只处理本插件任务会话"""
        task_id = self._task_by_session.get(session_id)
        if not task_id:
            return
        if kind == "done":
            self._serve_done.add(session_id)
        else:
            # 任何非结束事件都视为会话活动（用于空闲判完成）
            self._serve_activity[session_id] = time.monotonic()
        self.store.add_item(task_id, {"t": now_iso(), "kind": kind, "text": text})
        if kind == "text":
            # 事件高频触发，不落盘，任务终结时随状态变更统一保存
            self.store.update(task_id, save=False, summary=text[:2000])
        elif kind == "permission":
            meta = meta if isinstance(meta, dict) else {}
            self._task_permissions[task_id] = {
                "session_id": session_id,
                "permission_id": meta.get("permission_id", ""),
                "detail": text,
            }
            await self._broadcast(
                f"任务 #{task_id} 等待权限批准（{text}）\n"
                f"管理员可用: /任务 同意 {task_id} 放行，或 /任务 拒绝 {task_id}",
                self._creator_of(task_id),
                self._creator_self_of(task_id),
            )
        await self.hub.emit(task_id, kind, text)

    # ---------- 权限审批 ----------

    async def _respond_permission(
        self, task_id: str, approve: bool, remember: bool = False
    ) -> str:
        """管理员审批（同意/拒绝）任务挂起的权限请求"""
        t = self.store.get(task_id)
        if not t:
            return f"任务不存在: {task_id}"
        if t.status != "running":
            return f"任务 #{task_id} 未在运行（{status_label(t.status)}），无需审批"
        info = self._task_permissions.get(task_id)
        perm_id = (info or {}).get("permission_id") if isinstance(info, dict) else ""
        session_id = (info or {}).get("session_id") or t.session_id
        if not perm_id:
            return f"任务 #{task_id} 当前没有请求审批的权限（插件重启后挂起请求会失效）"
        if not self.serve_client:
            return "serve 客户端未配置（serve_url 为空），无法审批"
        response = (
            "always" if (approve and remember) else ("once" if approve else "reject")
        )
        ok = await asyncio.to_thread(
            self.serve_client.respond_permission, session_id, perm_id, response
        )
        if not ok:
            return f"任务 #{task_id} 权限{'同意' if approve else '拒绝'}失败（serve 未响应，请求可能已失效）"
        self._task_permissions.pop(task_id, None)
        verb = "已同意" if approve else "已拒绝"
        await self._broadcast(
            f"任务 #{task_id} 权限{verb}（管理员操作）",
            self._creator_of(task_id),
            self._creator_self_of(task_id),
        )
        return f"任务 #{task_id} 权限{verb}"

    # ---------- 取消 ----------

    async def _cancel(self, task_id: str) -> str:
        t = self.store.get(task_id)
        if not t:
            return f"任务不存在: {task_id}"
        if t.status not in ("pending", "running"):
            return f"任务 #{task_id} 已结束（{status_label(t.status)}），无需取消"
        if t.mode == "serve" and t.session_id:
            ok = await asyncio.to_thread(self.serve_client.abort, t.session_id)
            self._task_by_session.pop(t.session_id, None)
            self._serve_done.discard(t.session_id)
            self._task_permissions.pop(task_id, None)
            if not ok:
                return "取消请求已发送（serve 可能未响应 abort）"
        elif t.mode == "run" and t.pid:
            runner = self._runners.get(task_id)
            if runner:
                await runner.cancel()
            else:
                return f"未找到任务 #{task_id} 的运行进程（可能已结束）"
        # 取消监视协程，防止 pending 阶段竞态把已取消任务改写成其他状态
        watcher = self._watch.get(task_id)
        if watcher and not watcher.done():
            watcher.cancel()
        self.store.update(task_id, status="aborted", finished_at=now_iso())
        await self._broadcast(
            f"任务 #{task_id} 已由管理员取消", t.creator_umo, t.creator_self_id
        )
        return f"任务 #{task_id} 已取消"

    # ---------- 工具 ----------

    @staticmethod
    def _clip(text: str, limit: int = 500) -> str:
        text = (text or "").strip()
        if not text:
            return "（无输出）"
        if len(text) > limit:
            return text[: limit - 3].rstrip() + "..."
        return text

    def _resolve_cred(self, value: str) -> str:
        """支持 env:/file:/base64:/dpapi: 前缀的凭据解析"""
        if not value:
            return ""
        if value.startswith("env:"):
            return os.environ.get(value[4:], "")
        if value.startswith("file:"):
            try:
                with open(value[5:], "r", encoding="utf-8") as fh:
                    return fh.read().strip()
            except OSError:
                return ""
        if value.startswith("base64:"):
            import base64

            try:
                return base64.b64decode(value[7:]).decode()
            except Exception:  # noqa: BLE001
                return ""
        if value.startswith("dpapi:") and os.name == "nt":
            import base64

            try:
                raw = base64.b64decode(value[6:])
                return self._dpapi_unprotect(raw)
            except Exception as e:  # noqa: BLE001
                logger.warning(f"dpapi 解密失败: {e}")
                return ""
        return value

    @staticmethod
    def _dpapi_unprotect(data: bytes) -> str:
        """Windows DPAPI 解密（当前用户）"""
        import ctypes.wintypes as wt

        class DATA_BLOB(ctypes.Structure):
            _fields_ = [("cbData", wt.DWORD), ("pbData", ctypes.POINTER(ctypes.c_char))]

        blob = DATA_BLOB(len(data), ctypes.cast(data, ctypes.POINTER(ctypes.c_char)))
        out = DATA_BLOB()
        if not ctypes.windll.crypt32.CryptUnprotectData(
            ctypes.byref(blob), None, None, None, None, 1, ctypes.byref(out)
        ):
            raise ctypes.WinError()
        raw = ctypes.string_at(out.pbData, out.cbData)
        ctypes.windll.kernel32.LocalFree(out.pbData)
        return raw.decode("utf-8")

    def hub_status(self) -> dict:
        tasks = self.store.list_recent(50)
        running = sum(1 for t in tasks if t.status == "running")
        failed = sum(1 for t in tasks if t.status == "failed")
        return {
            "version": PLUGIN_VERSION,
            "status": "online",
            "metrics": {
                "任务记录": len(tasks),
                "运行中": running,
                "失败数": failed,
                "serve在线": "是" if self._serve_listening else "否",
            },
            "actions": ["list_tasks", "get_mode"],
        }

    async def hub_action(self, action: str, params: dict | None = None) -> dict:
        p = params or {}
        if action == "list_tasks":
            lim = min(50, _cfg_int(p, "limit", 10, min_val=1))
            tasks = self.store.list_recent(lim)
            return {
                "ok": True,
                "data": [
                    {
                        "id": t.id,
                        "status": t.status,
                        "desc": t.desc[:100],
                        "created_at": t.created_at,
                    }
                    for t in tasks
                ],
            }
        if action == "get_mode":
            return {
                "ok": True,
                "data": {
                    "mode": self.cfg.get("mode", "auto"),
                    "serve_listening": self._serve_listening,
                },
            }
        return {"ok": False, "error": f"不支持的动作：{action}"}
