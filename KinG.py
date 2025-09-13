#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
NoBwo - Professional Telegram Forwarding Bot (Updated)
Features:
 - .rstatus shows ALL pending links (sends file if many)
 - .remove supports removing multiple links at once
 - professional command menu + robustness improvements
"""

from __future__ import annotations

import asyncio
import json
import logging
import logging.handlers
import os
import re
import tempfile
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import toml
from telethon import TelegramClient, errors, events, functions, types
from telethon.sessions import StringSession
from telethon.errors import FloodWaitError, RPCError

# -------------------------
# Constants & paths
# -------------------------
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
ASSETS_DIR = os.path.join(BASE_DIR, "assets1")
CONFIG_FILE = os.path.join(ASSETS_DIR, "config1.toml")
FOLDER_FILE = os.path.join(BASE_DIR, "folders.json")
TASKS_FILE = os.path.join(BASE_DIR, "tasks.json")
CACHE_FILE = os.path.join(BASE_DIR, "entities_cache.json")
LINKS_FILE = os.path.join(ASSETS_DIR, "links.txt")
STATS_FILE = os.path.join(BASE_DIR, "stats.json")
LOG_FILE = os.path.join(BASE_DIR, "bot.log")

# defaults (can be overridden in config)
PER_GROUP_WAIT_AFTER_FORWARD = 0     # seconds after each successful forward
MIN_INTERVAL_BETWEEN_GROUPS = 20      # start-to-start minimum (seconds)
DEFAULT_LOOP_INTERVAL = 3600          # rest period after full round (seconds)
DEFAULT_RESOLVER_RATE = 2.0           # seconds between resolve attempts

# Command names (keep same)
PREFIX = "."
CMD_LISTS = PREFIX + "lists"
CMD_ADD = PREFIX + "add"
CMD_REMOVE = PREFIX + "remove"
CMD_START = PREFIX + "start"
CMD_STOP = PREFIX + "stop"
CMD_TASKS = PREFIX + "tasks"
CMD_LINKS = PREFIX + "links"
CMD_RESOLVE = PREFIX + "resolve"
CMD_RSTATUS = PREFIX + "rstatus"
CMD_RSTOP = PREFIX + "rstop"
CMD_STATUS = PREFIX + "status"
CMD_PING = PREFIX + "ping"
CMD_CMD = PREFIX + "cmd"

NOTIFY_CHANNEL = "@INfoLogsBots"  # change in config if needed

# -------------------------
# Logging setup
# -------------------------
os.makedirs(ASSETS_DIR, exist_ok=True)

logger = logging.getLogger("NoBwo")
logger.setLevel(logging.INFO)
_console_fmt = logging.Formatter("%(asctime)s - %(levelname)s - %(message)s", "%H:%M:%S")
_file_fmt = logging.Formatter("%(asctime)s - %(levelname)s - %(message)s", "%Y-%m-%d %H:%M:%S")

_ch = logging.StreamHandler()
_ch.setFormatter(_console_fmt)
logger.addHandler(_ch)

_fh = logging.handlers.RotatingFileHandler(LOG_FILE, maxBytes=5 * 1024 * 1024, backupCount=3, encoding="utf-8")
_fh.setFormatter(_file_fmt)
logger.addHandler(_fh)

# -------------------------
# Runtime globals (thread-safe via asyncio primitives)
# -------------------------
TASKS: Dict[Tuple[str, int, int], asyncio.Task] = {}
TASK_STATES: Dict[Tuple[str, int, int], Dict[str, Any]] = {}
TASK_LOCK = asyncio.Lock()

RESOLVE_QUEUE: "asyncio.Queue[str]" = asyncio.Queue()
QUEUED_KEYS: set = set()
QUEUE_LOCK = asyncio.Lock()
CACHE_LOCK = asyncio.Lock()

RESOLVER_WORKER: Optional[asyncio.Task] = None

# -------------------------
# Utilities
# -------------------------


def _now_utc() -> datetime:
    return datetime.now(timezone.utc)


def _to_iso(dt: Optional[datetime]) -> Optional[str]:
    if dt is None:
        return None
    return dt.astimezone(timezone.utc).isoformat()


def _from_iso(s: Optional[str]) -> Optional[datetime]:
    if not s:
        return None
    try:
        return datetime.fromisoformat(s)
    except Exception:
        return None


def atomic_write_json(path: str, data: Any) -> None:
    """
    Atomically write JSON to disk to avoid partial writes.
    """
    dirn = os.path.dirname(path) or "."
    os.makedirs(dirn, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix="tmp-", suffix=".json", dir=dirn)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
        os.replace(tmp, path)
    except Exception:
        logger.exception("atomic_write_json failed for %s", path)
        try:
            os.remove(tmp)
        except Exception:
            pass


def atomic_read_json(path: str, default: Any) -> Any:
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


# -------------------------
# Config dataclass
# -------------------------
@dataclass
class BotConfig:
    phone_number: Optional[str]
    api_id: int
    api_hash: str
    monitor_chat: Optional[str]
    session_string: str
    loop_interval: int
    resolver_rate: float


def load_config() -> BotConfig:
    """
    Load config from CONFIG_FILE (toml). If missing, create a minimal default
    config and return defaults.
    """
    os.makedirs(ASSETS_DIR, exist_ok=True)
    if not os.path.exists(CONFIG_FILE):
        # minimal default config; user should edit
        default = {
            "telegram": {
                "phone_number": "+923353135474",
                "api_id": 24852819,
                "api_hash": "26eb9e111fb377d296abb6a548cd3387",
                "monitor_chat": "@XDVARUN",
                "session": "",
            },
            "sending": {"loop_interval": DEFAULT_LOOP_INTERVAL},
            "resolver": {"resolver_rate": DEFAULT_RESOLVER_RATE},
        }
        with open(CONFIG_FILE, "w", encoding="utf-8") as f:
            toml.dump(default, f)
        logger.info("Wrote default config at %s — please edit with your credentials.", CONFIG_FILE)

    cfg = toml.load(CONFIG_FILE)
    tele = cfg.get("telegram", {})
    sending = cfg.get("sending", {})
    resolver = cfg.get("resolver", {})

    phone = tele.get("phone_number") or os.environ.get("NOBWO_PHONE")
    api_id = int(tele.get("api_id") or os.environ.get("NOBWO_API_ID") or 0)
    api_hash = str(tele.get("api_hash") or os.environ.get("NOBWO_API_HASH") or "")
    monitor_chat = tele.get("monitor_chat") or os.environ.get("NOBWO_MONITOR_CHAT")
    session_string = tele.get("session") or os.environ.get("NOBWO_SESSION", "")

    loop_interval = int(sending.get("loop_interval", DEFAULT_LOOP_INTERVAL))
    resolver_rate = float(resolver.get("resolver_rate", DEFAULT_RESOLVER_RATE))

    return BotConfig(
        phone_number=phone,
        api_id=api_id,
        api_hash=api_hash,
        monitor_chat=monitor_chat,
        session_string=session_string,
        loop_interval=loop_interval,
        resolver_rate=resolver_rate,
    )


# -------------------------
# Core bot
# -------------------------
class ForwardBot:
    def __init__(self, cfg: BotConfig):
        self.config = cfg
        # Ensure supporting files exist
        for path, default in (
            (FOLDER_FILE, {}),
            (TASKS_FILE, []),
            (CACHE_FILE, {}),
            (LINKS_FILE, ""),
            (STATS_FILE, {"started_at": _to_iso(_now_utc()), "total_forwards": 0}),
        ):
            if not os.path.exists(path):
                if isinstance(default, (dict, list)):
                    atomic_write_json(path, default)
                else:
                    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
                    with open(path, "w", encoding="utf-8") as f:
                        f.write(default)

        # load persisted data
        self.folders: Dict[str, List[str]] = atomic_read_json(FOLDER_FILE, {})
        self.entities_cache: Dict[str, Dict[str, Any]] = atomic_read_json(CACHE_FILE, {})
        self.stats: Dict[str, Any] = atomic_read_json(STATS_FILE, {"started_at": _to_iso(_now_utc()), "total_forwards": 0})

        # telethon client will be created on connect
        self.client: Optional[TelegramClient] = None

        # runtime params
        self.loop_interval = cfg.loop_interval
        self.resolver_rate = cfg.resolver_rate
        self._shutdown = False

    # ---------- persistence helpers ----------
    def _save_folders(self) -> None:
        atomic_write_json(FOLDER_FILE, self.folders)

    def _save_tasks(self) -> None:
        out = []
        for tid, state in TASK_STATES.items():
            folder, message_id, chat_id = tid
            out.append(
                {
                    "folder": folder,
                    "message_id": message_id,
                    "chat_id": chat_id,
                    "completed": list(state.get("completed", [])),
                    "rest_until": _to_iso(state.get("rest_until")) if state.get("rest_until") else None,
                }
            )
        atomic_write_json(TASKS_FILE, out)

    async def _save_cache(self) -> None:
        async with CACHE_LOCK:
            atomic_write_json(CACHE_FILE, self.entities_cache)

    def _save_stats(self) -> None:
        atomic_write_json(STATS_FILE, self.stats)

    # ---------- connection ----------
    async def connect(self) -> None:
        """
        Connect to Telegram. Will attempt to reuse session_string if provided.
        If not authorized, prompts for code/password interactively.
        """
        if not (self.config.api_id and self.config.api_hash):
            logger.error("API ID / API HASH not configured. Edit %s or set env vars.", CONFIG_FILE)
            raise RuntimeError("Missing Telegram API credentials")

        session = StringSession(self.config.session_string or "")
        self.client = TelegramClient(session, self.config.api_id, self.config.api_hash)

        await self.client.connect()

        if not await self.client.is_user_authorized():
            if not self.config.phone_number:
                raise RuntimeError("Phone number not configured for initial sign-in.")
            logger.info("Signing in interactively (code required).")
            try:
                await self.client.send_code_request(self.config.phone_number)
                code = input("Enter Telegram verification code: ").strip()
                try:
                    await self.client.sign_in(self.config.phone_number, code)
                except errors.SessionPasswordNeededError:
                    pwd = input("Two-step password required. Enter password: ").strip()
                    await self.client.sign_in(password=pwd)
            except Exception as e:
                logger.exception("Interactive sign-in failed: %s", e)
                raise

        # save session back to config file (best-effort)
        try:
            sess = self.client.session.save()
            self.config.session_string = sess
            toml_cfg = toml.load(CONFIG_FILE)
            if "telegram" not in toml_cfg:
                toml_cfg["telegram"] = {}
            toml_cfg["telegram"]["session"] = sess
            with open(CONFIG_FILE, "w", encoding="utf-8") as f:
                toml.dump(toml_cfg, f)
            logger.info("Session string saved to config.")
        except Exception:
            logger.exception("Failed saving session to config — continuing.")

    # ---------- start ----------
    async def start(self) -> None:
        """
        Main entry: connect, start background resolver and attach event handlers.
        """
        await self.connect()

        global RESOLVER_WORKER
        if RESOLVER_WORKER is None or RESOLVER_WORKER.done():
            RESOLVER_WORKER = asyncio.create_task(self._resolver_worker(), name="resolver_worker")

        # send a small note to saved account "me" (best-effort)
        try:
            await self.client.send_message("me", f"🤖 Bot connected at {_now_utc().astimezone().strftime('%Y-%m-%d %H:%M:%S')}")
        except Exception:
            pass

        # resume saved tasks
        await self._resume_tasks_from_file()

        # attach command handler to monitor chat
        monitor = self.config.monitor_chat
        if not monitor:
            logger.warning("monitor_chat not configured; commands will not be handled.")
        else:
            @self.client.on(events.NewMessage(chats=monitor))
            async def _on_command(event):
                await self._handle_command(event)

        # run until disconnected or shutdown requested
        try:
            await self.client.run_until_disconnected()
        finally:
            self._shutdown = True
            logger.info("Client disconnected; shutting down.")

    # ---------- command dispatch ----------
    async def _handle_command(self, event) -> None:
        text = (event.raw_text or "").strip()
        if not text.startswith(PREFIX):
            return
        parts = text.split()
        cmd = parts[0].lower()
        try:
            if cmd == CMD_CMD:
                await self._cmd_help(event)
            elif cmd == CMD_LISTS:
                await self._cmd_lists(event)
            elif cmd == CMD_ADD:
                await self._cmd_add(event)
            elif cmd == CMD_REMOVE:
                await self._cmd_remove(event, parts)
            elif cmd == CMD_START:
                await self._cmd_start(event)
            elif cmd == CMD_STOP:
                await self._cmd_stop(event)
            elif cmd == CMD_TASKS:
                await self._cmd_tasks(event)
            elif cmd == CMD_LINKS:
                await self._cmd_links(event)
            elif cmd == CMD_RESOLVE:
                await self._cmd_resolve(event, parts)
            elif cmd == CMD_RSTATUS:
                await self._cmd_rstatus(event, parts)
            elif cmd == CMD_RSTOP:
                await self._cmd_rstop(event, parts)
            elif cmd == CMD_STATUS:
                await self._cmd_status(event)
            elif cmd == CMD_PING:
                await event.reply("🏓 Pong")
            else:
                await event.reply("❓ Unknown command. Use .cmd to see available commands.")
        except Exception as e:
            logger.exception("Command handling error: %s", e)
            try:
                await event.reply(f"Error: {e}")
            except Exception:
                pass

    # ---------- command implementations ----------
    async def _cmd_help(self, event) -> None:
        msg = (
            "📌 **Bot Commands**\n\n"
            "📂 **Folder Management**\n"
            f"  {CMD_LISTS:<18} → Show all folders & link counts\n"
            f"  {CMD_ADD} <folder> <link1> [link2 ...] → Add link(s) to a folder (auto-resolve)\n"
            f"  {CMD_REMOVE} <folder> <link1> [link2 ...]  OR  {CMD_REMOVE} <link1> [link2 ...]\n"
            "    → Remove link(s) from a folder, or from all folders if folder omitted\n\n"
            "🚀 **Task Management**\n"
            f"  {CMD_START:<18} → Start forwarding (reply to message + .start <folder>)\n"
            f"  {CMD_STOP:<18} → Stop a running task (.stop folder_msgid)\n"
            f"  {CMD_TASKS:<18} → List active tasks\n\n"
            "🔗 **Links & Resolution**\n"
            f"  {CMD_LINKS:<18} → Export your joined public group links\n"
            f"  {CMD_RESOLVE:<18} → Enqueue unresolved links for a folder\n"
            f"  {CMD_RSTATUS:<18} → Show resolve status (shows ALL pending links)\n"
            f"  {CMD_RSTOP:<18} → Stop resolving pending links (.rstop [folder|all])\n\n"
            "📊 **Monitoring**\n"
            f"  {CMD_STATUS:<18} → Bot uptime & forward counts\n"
            f"  {CMD_PING:<18} → Quick connectivity check\n\n"
            "ℹ️ Use `.cmd` anytime to show this menu."
        )
        await event.reply(msg)

    async def _cmd_lists(self, event) -> None:
        if not self.folders:
            await event.reply("No folders found.")
            return
        lines = [f"{name} — {len(lst)} links" for name, lst in self.folders.items()]
        await event.reply("📂 Folders:\n" + "\n".join(lines))

    async def _cmd_add(self, event) -> None:
        parts = (event.raw_text or "").split()
        if len(parts) < 3:
            await event.reply(f"Usage: {CMD_ADD} folder link1 [link2 ...]")
            return
        folder = parts[1]
        links = parts[2:]
        if folder not in self.folders:
            self.folders[folder] = []
        added = 0
        for link in links:
            nlink = link.strip()
            if nlink and nlink not in self.folders[folder]:
                self.folders[folder].append(nlink)
                added += 1
                await self._enqueue_resolve(nlink)
        self._save_folders()
        await event.reply(f"✅ Added {added} link(s) to `{folder}` and queued them for resolve.")

    async def _cmd_remove(self, event, parts) -> None:
        """
        New behavior:
         - .remove folder link1 link2 ...  -> removes these links from that folder
         - .remove link1 link2 ...         -> removes these links from ALL folders
        """
        parts = parts or (event.raw_text or "").split()
        if len(parts) < 2:
            await event.reply(f"Usage:\n  {CMD_REMOVE} <folder> <link1> [link2 ...]\n  OR\n  {CMD_REMOVE} <link1> [link2 ...]")
            return

        # If first arg is a known folder and more args exist -> treat as folder-specific removal
        if len(parts) >= 3 and parts[1] in self.folders:
            folder = parts[1]
            links = parts[2:]
            removed_count = 0
            for link in links:
                link = link.strip()
                if link in self.folders.get(folder, []):
                    self.folders[folder] = [x for x in self.folders[folder] if x != link]
                    removed_count += 1
                # also clean cache/queue
                async with CACHE_LOCK:
                    self.entities_cache.pop(link, None)
                    atomic_write_json(CACHE_FILE, self.entities_cache)
                async with QUEUE_LOCK:
                    QUEUED_KEYS.discard(link)
            if removed_count:
                self._save_folders()
            await event.reply(f"🗑 Removed {removed_count} link(s) from folder `{folder}`.")
            return

        # Otherwise treat all provided args as links to remove from ALL folders
        links = parts[1:]
        removed_total = 0
        for link in links:
            ln = link.strip()
            found = False
            for folder, lst in list(self.folders.items()):
                if ln in lst:
                    lst[:] = [x for x in lst if x != ln]
                    found = True
            if found:
                removed_total += 1
            async with CACHE_LOCK:
                self.entities_cache.pop(ln, None)
                atomic_write_json(CACHE_FILE, self.entities_cache)
            async with QUEUE_LOCK:
                QUEUED_KEYS.discard(ln)
                # best-effort remove from queue occurrences
                temp_q = asyncio.Queue()
                while not RESOLVE_QUEUE.empty():
                    try:
                        item = RESOLVE_QUEUE.get_nowait()
                    except Exception:
                        break
                    if item != ln:
                        await temp_q.put(item)
                while not temp_q.empty():
                    await RESOLVE_QUEUE.put(await temp_q.get())
        if removed_total:
            self._save_folders()
        await event.reply(f"🗑 Removed {removed_total} link(s) from folders (checked all folders).")

    async def _cmd_start(self, event) -> None:
        parts = (event.raw_text or "").split()
        if len(parts) < 2 or not event.is_reply:
            await event.reply(f"Usage: reply to a message with: {CMD_START} folder")
            return
        folder = parts[1]
        if folder not in self.folders or not self.folders[folder]:
            await event.reply("Folder not found or empty.")
            return
        reply_msg = await event.get_reply_message()
        tid = (folder, reply_msg.id, reply_msg.chat_id)
        async with TASK_LOCK:
            if tid in TASKS:
                await event.reply("Task already running.")
                return
            TASK_STATES[tid] = {"completed": [], "rest_until": None}
            TASKS[tid] = asyncio.create_task(self._auto_forward_loop(folder, reply_msg.id, reply_msg.chat_id))
            self._save_tasks()
        await event.reply(f"🚀 Started task `{folder}_{reply_msg.id}`")

    async def _cmd_stop(self, event) -> None:
        parts = (event.raw_text or "").split()
        if len(parts) < 2:
            await event.reply(f"Usage: {CMD_STOP} folder_msgid")
            return
        tid_raw = parts[1]
        try:
            folder, mid = tid_raw.split("_")
            mid = int(mid)
        except Exception:
            await event.reply("Invalid task id format. Use folder_msgid")
            return
        found = None
        async with TASK_LOCK:
            for t in list(TASKS.keys()):
                if t[0] == folder and t[1] == mid:
                    found = t
                    break
            if not found:
                await event.reply("Task not found.")
                return
            task = TASKS.pop(found)
            TASK_STATES.pop(found, None)
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            self._save_tasks()
        await event.reply(f"⏹ Stopped task `{tid_raw}`")

    async def _cmd_tasks(self, event) -> None:
        if not TASKS:
            await event.reply("No active tasks.")
            return
        lines: List[str] = []
        for tid in TASKS.keys():
            folder, mid, _ = tid
            st = TASK_STATES.get(tid, {})
            done = len(st.get("completed", []))
            total = len(self.folders.get(folder, []))
            ru = st.get("rest_until")
            if ru:
                ru_s = ru.astimezone().strftime("%Y-%m-%d %H:%M:%S")
                lines.append(f"{folder}_{mid}: {done}/{total}, resting until {ru_s}")
            else:
                lines.append(f"{folder}_{mid}: {done}/{total}, active")
        await event.reply("📋 Active Tasks:\n" + "\n".join(lines))

    async def _cmd_links(self, event) -> None:
        try:
            dialogs = await self.client.get_dialogs()
            links = sorted({f"https://t.me/{d.entity.username}" for d in dialogs if getattr(d.entity, "username", None)})
            if not links:
                await event.reply("No public group links found.")
                return
            with open(LINKS_FILE, "w", encoding="utf-8") as f:
                f.write("\n".join(links))
            await self.client.send_file(event.chat_id, LINKS_FILE, caption="📁 Public group links", force_document=True)
        except Exception as e:
            logger.exception("Failed _cmd_links: %s", e)
            await event.reply(f"Error: {e}")

    async def _cmd_resolve(self, event, parts) -> None:
        if len(parts) < 2:
            await event.reply(f"Usage: {CMD_RESOLVE} folder")
            return
        folder = parts[1]
        if folder not in self.folders:
            await event.reply("Folder not found.")
            return
        links = list(self.folders[folder])
        if not links:
            await event.reply("Folder is empty.")
            return
        await event.reply(f"🔄 Resolving {len(links)} link(s) for `{folder}` (3 attempts each).")

        for link in links:
            if link in self.entities_cache:
                continue
            attempts = 0
            success = False
            while attempts < 3 and not success:
                attempts += 1
                try:
                    key, _ = self._parse_entry(link)
                    target = int(key[4:]) if isinstance(key, str) and key.startswith("-100") and key[4:].isdigit() else key
                    ent = await self.client.get_entity(target)
                    cache_obj = self._serialize_entity(ent)
                    async with CACHE_LOCK:
                        self.entities_cache[link] = cache_obj
                        atomic_write_json(CACHE_FILE, self.entities_cache)
                    success = True
                    logger.info("Resolved %s on attempt %d -> id=%s", link, attempts, cache_obj.get("id"))
                except FloodWaitError as e:
                    logger.warning("FloodWait while resolving %s: sleeping %ss (attempt %d)", link, e.seconds, attempts)
                    await asyncio.sleep(e.seconds)
                except Exception as e:
                    logger.warning("Resolve attempt %d failed for %s: %s", attempts, link, e)
                    await asyncio.sleep(1 + attempts)

            if not success:
                removed_count = 0
                for fld, lst in list(self.folders.items()):
                    if link in lst:
                        lst[:] = [x for x in lst if x != link]
                        removed_count += 1
                if removed_count:
                    self._save_folders()
                async with CACHE_LOCK:
                    self.entities_cache.pop(link, None)
                    atomic_write_json(CACHE_FILE, self.entities_cache)
                async with QUEUE_LOCK:
                    QUEUED_KEYS.discard(link)
                    # drain occurrences (best-effort)
                    temp_q = asyncio.Queue()
                    while not RESOLVE_QUEUE.empty():
                        try:
                            item = RESOLVE_QUEUE.get_nowait()
                        except Exception:
                            break
                        if item != link:
                            await temp_q.put(item)
                    while not temp_q.empty():
                        await RESOLVE_QUEUE.put(await temp_q.get())
                try:
                    await self.client.send_message(event.chat_id, f"⚠ Removed failing link `{link}` after 3 attempts.", parse_mode="md")
                except Exception:
                    pass
                try:
                    await self.client.send_message(NOTIFY_CHANNEL, f"Removed failing link: {link}", link_preview=False)
                except Exception:
                    pass
                logger.info("Removed failing link %s from %d folder(s)", link, removed_count)

        await event.reply(f"✅ Resolve finished for `{folder}` (see cached links).")

    async def _cmd_rstatus(self, event, parts) -> None:
        """
        New behavior:
         - .rstatus folder  -> show ALL pending links for the folder (not just examples)
         - .rstatus         -> show summary across folders (resolved/total) and lists
        If pending list is long, send as a file to avoid truncation.
        """
        if len(parts) >= 2:
            folder = parts[1]
            links = self.folders.get(folder, [])
            if not links:
                await event.reply("Folder not found or empty.")
                return
            resolved = [l for l in links if l in self.entities_cache]
            pending = [l for l in links if l not in self.entities_cache]
            pending_count = len(pending)
            if pending_count == 0:
                await event.reply(f"📊 Resolve status for `{folder}`:\nResolved: {len(resolved)}\nPending: 0")
                return
            # If too many pending, write to file and send
            if pending_count > 20:
                tmpf = os.path.join(ASSETS_DIR, f"pending_{folder}_{int(time.time())}.txt")
                os.makedirs(os.path.dirname(tmpf), exist_ok=True)
                with open(tmpf, "w", encoding="utf-8") as f:
                    f.write("\n".join(pending))
                try:
                    await self.client.send_file(event.chat_id, tmpf, caption=f"📌 Pending links for `{folder}` ({pending_count})", force_document=True)
                except Exception:
                    await event.reply(f"📊 Resolve status for `{folder}`:\nResolved: {len(resolved)}\nPending: {pending_count}\n(Too many pending links, sent as file.)")
                return
            # otherwise send inline
            msg = f"📊 Resolve status for `{folder}`:\nResolved: {len(resolved)}\nPending: {pending_count}"
            if pending:
                msg += "\nPending links:\n" + "\n".join(pending)
            await event.reply(msg)
        else:
            # summary across folders
            lines = []
            total_pending = 0
            for fld, links in self.folders.items():
                res = sum(1 for l in links if l in self.entities_cache)
                pend = len(links) - res
                total_pending += pend
                lines.append(f"{fld}: Resolved {res}/{len(links)}  — Pending {pend}")
            header = f"📊 Resolve summary across folders (total pending: {total_pending}):\n"
            if not lines:
                await event.reply("No folders.")
                return
            # if overall pending large, send as file with per-folder pending lists
            if total_pending > 50:
                # create a file with pending links grouped by folder
                tmpf = os.path.join(ASSETS_DIR, f"pending_summary_{int(time.time())}.txt")
                os.makedirs(os.path.dirname(tmpf), exist_ok=True)
                with open(tmpf, "w", encoding="utf-8") as f:
                    f.write(header + "\n".join(lines) + "\n\nDetailed pending links:\n")
                    for fld, links in self.folders.items():
                        pending = [l for l in links if l not in self.entities_cache]
                        if pending:
                            f.write(f"\n== {fld} ({len(pending)} pending) ==\n")
                            f.write("\n".join(pending) + "\n")
                try:
                    await self.client.send_file(event.chat_id, tmpf, caption="📌 Pending links summary (detailed)", force_document=True)
                except Exception:
                    await event.reply(header + "\n" + "\n".join(lines) + f"\n\nTotal pending: {total_pending} (too many to list inline)")
                return
            # otherwise inline summary plus list of pending examples per folder
            msg = header + "\n".join(lines)
            await event.reply(msg)

    async def _cmd_rstop(self, event, parts) -> None:
        target = parts[1] if len(parts) >= 2 else None
        async with QUEUE_LOCK:
            if target == "all":
                drained = 0
                while not RESOLVE_QUEUE.empty():
                    try:
                        RESOLVE_QUEUE.get_nowait()
                        drained += 1
                    except Exception:
                        break
                QUEUED_KEYS.clear()
                await event.reply(f"⏹ Stopped all resolving. {drained} items removed from queue.")
                return
            if target and target in self.folders:
                removed = 0
                to_remove = set(self.folders[target])
                temp_q = asyncio.Queue()
                while not RESOLVE_QUEUE.empty():
                    try:
                        item = RESOLVE_QUEUE.get_nowait()
                    except Exception:
                        break
                    if item in to_remove:
                        QUEUED_KEYS.discard(item)
                        removed += 1
                    else:
                        await temp_q.put(item)
                while not temp_q.empty():
                    await RESOLVE_QUEUE.put(await temp_q.get())
                await event.reply(f"⏹ Stopped resolving for folder `{target}`. {removed} items removed from queue.")
                return
            await event.reply("Usage: .rstop [folder|all]")

    async def _cmd_status(self, event) -> None:
        shares_so_far = 0
        for tid, st in TASK_STATES.items():
            shares_so_far += len(st.get("completed", []))
        total_forwards = int(self.stats.get("total_forwards", 0))
        started_at = _from_iso(self.stats.get("started_at")) or _now_utc()
        uptime_delta = _now_utc() - started_at
        hours = int(uptime_delta.total_seconds() // 3600)
        minutes = int((uptime_delta.total_seconds() % 3600) // 60)
        await event.reply(
            f"📊 Status:\nShares so far (active tasks): {shares_so_far}\n"
            f"Total forwards (all time): {total_forwards}\nUptime: {hours} hours {minutes} minutes"
        )

    # ---------- resolver queue ----------
    async def _enqueue_resolve(self, link: str) -> bool:
        async with QUEUE_LOCK:
            if link in self.entities_cache or link in QUEUED_KEYS:
                return False
            QUEUED_KEYS.add(link)
            await RESOLVE_QUEUE.put(link)
            return True

    async def _resolver_worker(self) -> None:
        logger.info("Resolver worker started.")
        while not self._shutdown:
            try:
                link = await RESOLVE_QUEUE.get()
            except asyncio.CancelledError:
                break
            requeue_on_flood = False
            try:
                if link in self.entities_cache:
                    continue
                key, _ = self._parse_entry(link)
                target = int(key[4:]) if isinstance(key, str) and key.startswith("-100") and key[4:].isdigit() else key
                try:
                    ent = await self.client.get_entity(target)
                    cache_obj = self._serialize_entity(ent)
                    async with CACHE_LOCK:
                        self.entities_cache[link] = cache_obj
                        atomic_write_json(CACHE_FILE, self.entities_cache)
                    logger.info("Resolved & cached: %s -> id=%s", link, cache_obj.get("id"))
                except FloodWaitError as e:
                    logger.warning("FloodWait in resolver for '%s': sleeping %ss", link, e.seconds)
                    requeue_on_flood = True
                    await asyncio.sleep(e.seconds)
                except Exception as e:
                    logger.error("Resolver error for '%s': %s", link, e)
            finally:
                async with QUEUE_LOCK:
                    if requeue_on_flood:
                        if link not in QUEUED_KEYS:
                            QUEUED_KEYS.add(link)
                        await RESOLVE_QUEUE.put(link)
                    else:
                        QUEUED_KEYS.discard(link)
                RESOLVE_QUEUE.task_done()
                await asyncio.sleep(self.resolver_rate)

    # ---------- forward helpers ----------
    @staticmethod
    def _parse_entry(entry: str) -> Tuple[str, Optional[int]]:
        """
        Parse a user-provided entry into (key, topic).
        Examples:
         - https://t.me/username/123  -> ("username", 123)
         - https://t.me/username      -> ("username", None)
         - https://t.me/c/123456      -> ("-100123456", None)
         - "-100123456"               -> ("-100123456", None)
         - "@username"                -> ("username", None)
        """
        if not isinstance(entry, str):
            return entry, None
        m = re.match(r"^https?://t\.me/([^/]+)/(\d+)$", entry)
        if m:
            return m.group(1), int(m.group(2))
        m2 = re.match(r"^https?://t\.me/([^/]+)$", entry)
        if m2:
            return m2.group(1), None
        m3 = re.match(r"^https?://t\.me/c/(\d+)$", entry)
        if m3:
            return f"-100{m3.group(1)}", None
        if entry.startswith("-100") and entry[4:].isdigit():
            return entry, None
        if entry.startswith("@"):
            return entry.lstrip("@"), None
        return entry, None

    @staticmethod
    def _serialize_entity(ent) -> Dict[str, Any]:
        if isinstance(ent, types.Channel):
            return {"kind": "channel", "id": ent.id, "access_hash": ent.access_hash, "username": getattr(ent, "username", None)}
        if isinstance(ent, types.Chat):
            return {"kind": "chat", "id": ent.id, "access_hash": None, "username": getattr(ent, "username", None)}
        return {"kind": "unknown", "id": getattr(ent, "id", None), "access_hash": None, "username": getattr(ent, "username", None)}

    @staticmethod
    def _peer_from_cache_obj(obj: Dict[str, Any]):
        if not obj:
            return None
        if obj.get("kind") == "channel" and obj.get("id") and obj.get("access_hash"):
            return types.InputPeerChannel(obj["id"], obj["access_hash"])
        if obj.get("kind") == "chat" and obj.get("id"):
            return types.InputPeerChat(obj["id"])
        return None

    async def _resolve_peer_for_forward(self, entry: str):
        # Try direct cache by original link
        cached = self.entities_cache.get(entry)
        if cached:
            return self._peer_from_cache_obj(cached), cached.get("username")
        # try to match by key
        key, _ = self._parse_entry(entry)
        for k, v in self.entities_cache.items():
            if v.get("username") == key or (isinstance(key, str) and key.startswith("-100") and str(v.get("id")) == key[4:]):
                return self._peer_from_cache_obj(v), v.get("username")
        # fallback to on-the-fly resolution
        attempts = 0
        while attempts < 3:
            attempts += 1
            try:
                target = int(key[4:]) if isinstance(key, str) and key.startswith("-100") and key[4:].isdigit() else key
                ent = await self.client.get_entity(target)
                cache_obj = self._serialize_entity(ent)
                async with CACHE_LOCK:
                    self.entities_cache[entry] = cache_obj
                    atomic_write_json(CACHE_FILE, self.entities_cache)
                return self._peer_from_cache_obj(cache_obj), cache_obj.get("username")
            except FloodWaitError as e:
                logger.warning("FloodWait while resolving peer %s: sleeping %ss (attempt %d)", entry, e.seconds, attempts)
                await asyncio.sleep(e.seconds)
            except Exception as e:
                logger.warning("Resolve attempt %d failed for %s: %s", attempts, entry, e)
                await asyncio.sleep(1 + attempts)
        return None, None

    async def _perform_forward(self, entry: str, message) -> Tuple[Optional[str], Any]:
        """
        Forward a message to the entry (link). Returns (group_link_to_report, True) or (None, error_str)
        """
        key, topic = self._parse_entry(entry)
        peer, username = await self._resolve_peer_for_forward(entry)
        if not peer:
            return None, "resolve_failed"
        while True:
            try:
                if topic:
                    await self.client(functions.messages.ForwardMessagesRequest(
                        from_peer=message.chat_id,
                        id=[message.id],
                        to_peer=peer,
                        top_msg_id=topic
                    ))
                else:
                    await self.client.forward_messages(peer, message.id, message.chat_id)
                link_out = f"https://t.me/{username}" if username else entry
                return link_out, True
            except FloodWaitError as e:
                logger.warning("FloodWait while forwarding to %s: sleeping %ss", entry, e.seconds)
                await asyncio.sleep(e.seconds)
            except RPCError as e:
                return None, str(e)
            except Exception as e:
                return None, str(e)

    # ---------- forwarding task ----------
    async def _auto_forward_loop(self, folder: str, message_id: int, source_chat_id: int) -> None:
        tid = (folder, message_id, source_chat_id)
        state = TASK_STATES.get(tid)
        if state is None:
            state = {"completed": [], "rest_until": None}
            TASK_STATES[tid] = state

        try:
            while True:
                # fetch message
                try:
                    msg = await self.client.get_messages(source_chat_id, ids=message_id)
                    if not msg:
                        logger.error("Source message %s not found. Cancelling task %s.", message_id, tid)
                        break
                except Exception as e:
                    logger.exception("Failed fetching source message for %s: %s", tid, e)
                    break

                # handle resting state
                ru = state.get("rest_until")
                if ru:
                    now = _now_utc()
                    if now < ru:
                        remaining = (ru - now).total_seconds()
                        logger.info("Task %s resting for %ds", tid, int(remaining))
                        while remaining > 0:
                            await asyncio.sleep(min(30, remaining))
                            remaining -= min(30, remaining)
                        state["rest_until"] = None
                        self._save_tasks()

                entries = self.folders.get(folder, [])
                total = len(entries)
                if total == 0:
                    logger.info("Folder %s empty. Scheduling rest.", folder)
                    state["completed"] = []
                    state["rest_until"] = _now_utc() + timedelta(seconds=self.loop_interval)
                    self._save_tasks()
                    continue

                completed = set(state.get("completed", []))
                for idx, entry in enumerate(entries):
                    if idx in completed:
                        continue
                    start = time.monotonic()
                    group_link, status = await self._perform_forward(entry, msg)
                    if status is True:
                        logger.info("Forwarded to %s", group_link)
                        try:
                            await self.client.send_message(NOTIFY_CHANNEL, f"✅ Shared: {group_link}", link_preview=False)
                        except Exception:
                            pass
                        # update stats
                        self.stats["total_forwards"] = int(self.stats.get("total_forwards", 0)) + 1
                        self._save_stats()
                    else:
                        logger.error("Failed to forward to %s: %s", entry, status)
                        try:
                            await self.client.send_message(NOTIFY_CHANNEL, f"❌ Failed: {entry} ({status})", link_preview=False)
                        except Exception:
                            pass

                    completed.add(idx)
                    state["completed"] = sorted(list(completed))
                    self._save_tasks()

                    # exact wait after forward
                    await asyncio.sleep(PER_GROUP_WAIT_AFTER_FORWARD)
                    elapsed = time.monotonic() - start
                    remaining = max(0.0, MIN_INTERVAL_BETWEEN_GROUPS - elapsed)
                    if remaining > 0:
                        await asyncio.sleep(remaining)

                # round complete
                if len(completed) == total:
                    state["completed"] = []
                    state["rest_until"] = _now_utc() + timedelta(seconds=self.loop_interval)
                    self._save_tasks()
                    logger.info("Round complete for %s_%s — resting %ds", folder, message_id, self.loop_interval)
                    try:
                        await self.client.send_message(NOTIFY_CHANNEL, f"✅ Round complete for `{folder}_{message_id}`. Resting {self.loop_interval//60} minutes.", link_preview=False)
                    except Exception:
                        pass

        except asyncio.CancelledError:
            logger.info("Task %s cancelled.", tid)
        except Exception as e:
            logger.exception("auto forward crashed for %s: %s", tid, e)
            try:
                await self.client.send_message(NOTIFY_CHANNEL, f"❌ Task {folder}_{message_id} crashed: {e}", link_preview=False)
            except Exception:
                pass
        finally:
            async with TASK_LOCK:
                TASKS.pop(tid, None)
                TASK_STATES.pop(tid, None)
                self._save_tasks()

    # ---------- resume saved tasks ----------
    async def _resume_tasks_from_file(self) -> None:
        saved = atomic_read_json(TASKS_FILE, [])
        if not saved:
            return
        logger.info("Resuming %d task(s) from disk...", len(saved))
        for item in saved:
            folder = item.get("folder")
            message_id = item.get("message_id")
            chat_id = item.get("chat_id")
            completed = item.get("completed", [])
            rest_until = _from_iso(item.get("rest_until")) if item.get("rest_until") else None
            if not (folder and message_id and chat_id):
                continue
            tid = (folder, message_id, chat_id)
            if tid in TASKS:
                continue
            TASK_STATES[tid] = {"completed": list({int(i) for i in completed if isinstance(i, int)}), "rest_until": rest_until}
            TASKS[tid] = asyncio.create_task(self._auto_forward_loop(folder, message_id, chat_id))
            logger.info("Resumed task %s", tid)
            try:
                await self.client.send_message(NOTIFY_CHANNEL, f"🔄 Resumed task `{folder}_{message_id}`", link_preview=False)
            except Exception:
                pass
        self._save_tasks()


# -------------------------
# Run helper
# -------------------------
async def main():
    cfg = load_config()
    bot = ForwardBot(cfg)
    try:
        await bot.start()
    except KeyboardInterrupt:
        logger.info("Interrupted by user.")
    except Exception:
        logger.exception("Fatal error in main loop.")


if __name__ == "__main__":
    asyncio.run(main())