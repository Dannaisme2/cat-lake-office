#!/usr/bin/env python3
"""
猫猫湖畔工作室 · 本地实时状态中枢 (macOS / 零第三方依赖 Python 3)

功能：
1. 托管副屏前端界面 (http://127.0.0.1:8765)
2. 提供 SSE 实时推送 (/api/events)，毫秒级驱动猫猫坐起干活 / 等你确认 / 躺平打盹
3. 接收来自 Chrome 扩展 (Gemini 网页版 & 豆包工作)、MCP Bridge、curl/脚本的状态上报 (/api/report)
4. 支持按话题关键词自动路由到对应猫猫员工，支持超时自动完成与自动躺平打盹
5. 内置可选本地文件夹监听 (适配豆包工作本地输出目录)，文件落盘自动播报
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import queue
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
import zipfile
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

BASE_DIR = Path(__file__).resolve().parent
PUBLIC_DIR = BASE_DIR / "public"
DATA_DIR = BASE_DIR / "data"
CUSTOM_PET_DIR = DATA_DIR / "custom-pet"
CUSTOM_PET_SLOTS = ("sit_open", "sit_blink", "sit_wave", "sleep_donut", "sleep_sprawl", "eat_1", "eat_2", "walk")
STATE_FILE = DATA_DIR / "state.json"
CONFIG_FILE = DATA_DIR / "config.json"
VERSION_FILE = BASE_DIR / "version.json"

DEFAULT_CONFIG = {
    "studio_name": "昭言的猫猫兵团",
    "voice_style": "cat",
    "port": 8765,
    "watch_dir": "",
    "watch_cat_id": "cat-knowledge",
    "working_timeout_sec": 600,
    "done_to_idle_sec": 300,
}

DEFAULT_CATS = [
    {
        "id": "cat-knowledge",
        "name": "墨墨",
        "role": "知识库建设",
        "platform": "豆包工作",
        "status": "idle",
        "preset": "knowledge",
        "x": 24,
        "y": 54,
        "scale": 0.86,
        "msg": "在竹筏上打盹，随时准备整理新笔记~",
        "manualOverride": False,
        "tasks": ["同步本周阅读摘录到知识库", "补全双向链接与索引目录"],
    },
    {
        "id": "cat-ailearn",
        "name": "卷卷",
        "role": "AI 学习",
        "platform": "Gemini",
        "status": "idle",
        "preset": "ailearn",
        "x": 50,
        "y": 63,
        "scale": 0.98,
        "msg": "在湖面休息，等你发来新的 AI 探索话题~",
        "manualOverride": False,
        "tasks": ["拆解今日 AI 前沿动态", "整理 Prompt 实战对比卡片"],
    },
    {
        "id": "cat-dataclean",
        "name": "砖砖",
        "role": "数据清洗",
        "platform": "豆包工作",
        "status": "idle",
        "preset": "dataclean",
        "x": 76,
        "y": 54,
        "scale": 0.86,
        "msg": "表格都码齐啦，先躺平歇一会儿~",
        "manualOverride": False,
        "tasks": ["去重并格式化 CSV 原始数据", "校验字段结构与异常空值"],
    },
    {
        "id": "cat-fun",
        "name": "摸鱼王",
        "role": "不务正业",
        "platform": "豆包工作",
        "status": "idle",
        "preset": "fun",
        "x": 18,
        "y": 74,
        "scale": 0.94,
        "msg": "戴着耳机在竹筏上专业摸鱼 Zzz",
        "manualOverride": False,
        "tasks": ["搜集低饱和海边 Lo-Fi 歌单", "整理周末放空去处清单"],
    },
    {
        "id": "cat-qa",
        "name": "奶盖",
        "role": "随意问答",
        "platform": "Gemini",
        "status": "idle",
        "preset": "qa",
        "x": 82,
        "y": 74,
        "scale": 0.94,
        "msg": "随时欢迎来找我随口聊天提问~",
        "manualOverride": False,
        "tasks": ["解答随手丢过来的日常问题", "随手脑暴周末项目点子"],
    },
]

ROUTING_RULES = [
    (
        "cat-dataclean",
        [
            "数据", "清洗", "表格", "excel", "csv", "json", "sql", "字段", "去重",
            "统计", "报表", "pandas", "分析", "正则", "格式化", "提取", "汇总表",
        ],
    ),
    (
        "cat-knowledge",
        [
            "知识库", "笔记", "归档", "总结", "整理", "文档", "大纲", "纪要", "脑图",
            "notion", "obsidian", "复盘", "提炼", "手册", "wiki", "目录", "摘要",
        ],
    ),
    (
        "cat-ailearn",
        [
            "ai", "agent", "llm", "prompt", "提示词", "模型", "论文", "代码", "编程",
            "python", "javascript", "mcp", "skill", "架构", "算法", "教程", "学习",
            "github", "api", "claude", "gemini", "豆包", "开发", "调试", "bug",
        ],
    ),
    (
        "cat-fun",
        [
            "摸鱼", "电影", "剧", "音乐", "歌单", "游戏", "美食", "菜谱", "旅游",
            "攻略", "段子", "故事", "小说", "猫", "八卦", "周末", "去哪玩", "推荐",
        ],
    ),
]

VALID_STATUSES = {"working", "waiting", "done", "idle"}


def now_ts() -> float:
    return time.time()


def now_hhmmss() -> str:
    return time.strftime("%H:%M:%S")


def now_hhmm() -> str:
    return time.strftime("%H:%M")


def clean_choices(raw_choices) -> list[str]:
    if not raw_choices:
        return []
    if isinstance(raw_choices, str):
        raw_choices = [x.strip() for x in re.split(r"[\n；;]+", raw_choices) if x.strip()]
    if not isinstance(raw_choices, list):
        return []
    out: list[str] = []
    for item in raw_choices:
        s = re.sub(r"\s+", " ", str(item or "")).strip()
        if s and s not in out:
            out.append(s[:140])
        if len(out) >= 10:
            break
    return out


def extract_choices_from_text(text: str) -> list[str]:
    """Extract numbered or bulleted items (e.g. 4 gaps/options) from a multi-line reply."""
    if not text:
        return []
    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    item_re = re.compile(
        r"^(?:(?:[0-9]{1,2}[\.、\)）])|(?:[①②③④⑤⑥⑦⑧⑨⑩])|(?:[一二三四五六七八九十]+[、\.])|(?:[-•·▪▫*]\s+)|(?:(?:缺口|选项|方案|方向|建议|步骤)\s*[0-9一二三四五六七八九十]+[:：\.、]))\s*(.+)$"
    )
    items: list[str] = []
    for ln in lines:
        m = item_re.match(ln)
        if m:
            cleaned = re.sub(r"\s+", " ", ln).strip()
            if 3 <= len(cleaned) <= 140:
                items.append(cleaned)
    return items[:8] if 2 <= len(items) <= 10 else []


def read_local_version() -> dict:
    default = {
        "version": "1.3.3",
        "appVersion": "1.3.3",
        "repo": "Dannaisme2/cat-lake-office",
        "branch": "main",
        "dmgUrl": "https://github.com/Dannaisme2/cat-lake-office/releases/latest/download/CatLakeOffice-macOS.dmg",
        "notes": "",
    }
    if VERSION_FILE.exists():
        try:
            data = json.loads(VERSION_FILE.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                default.update(data)
        except Exception:
            pass
    return default


def parse_semver(ver: str) -> tuple[int, ...]:
    nums = re.findall(r"\d+", str(ver or "0"))
    return tuple(int(n) for n in nums[:4]) if nums else (0,)


def fetch_url_bytes(url: str, timeout: int = 12) -> bytes:
    """Fetch remote URL with urllib and automatic macOS curl fallback (handles macOS Python SSL certs)."""
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "cat-lake-office-updater/1.3"})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.read()
    except Exception:
        res = subprocess.run(
            ["curl", "-fsSL", "--max-time", str(timeout), url],
            capture_output=True,
            check=True,
        )
        return res.stdout


def detect_running_app_bundle() -> str:
    env_path = os.environ.get("CAT_LAKE_APP_BUNDLE_PATH", "").strip()
    if env_path and env_path.endswith(".app") and os.path.isdir(env_path):
        return env_path
    for cand in ("/Applications/昭言的猫猫兵团.app", os.path.expanduser("~/Applications/昭言的猫猫兵团.app")):
        if os.path.isdir(cand):
            return cand
    return ""


def read_installed_app_version(app_dst: str, fallback: str) -> str:
    env_ver = os.environ.get("CAT_LAKE_APP_VERSION", "").strip()
    if env_ver:
        return env_ver
    if app_dst:
        plist_path = Path(app_dst) / "Contents" / "Info.plist"
        if plist_path.is_file():
            try:
                import plistlib
                info = plistlib.loads(plist_path.read_bytes())
                ver = str(info.get("CFBundleShortVersionString") or "").strip()
                if ver:
                    return ver
            except Exception:
                pass
    return fallback


def check_online_update() -> dict:
    local = read_local_version()
    repo = str(local.get("repo") or "Dannaisme2/cat-lake-office").strip()
    branch = str(local.get("branch") or "main").strip()
    cur_ver = str(local.get("version") or "1.3.3").strip()
    app_dst = detect_running_app_bundle() if sys.platform == "darwin" else ""
    cur_app_ver = read_installed_app_version(app_dst, str(local.get("appVersion") or cur_ver).strip())
    raw_url = f"https://raw.githubusercontent.com/{repo}/{branch}/version.json?t={int(time.time())}"
    try:
        remote = json.loads(fetch_url_bytes(raw_url, timeout=8).decode("utf-8"))
        latest_ver = str(remote.get("version") or cur_ver).strip()
        latest_app_ver = str(remote.get("appVersion") or latest_ver).strip()
        dmg_url = str(
            remote.get("dmgUrl")
            or f"https://github.com/{repo}/releases/latest/download/CatLakeOffice-macOS.dmg"
        ).strip()
        needs_app_binary = bool(app_dst) and (parse_semver(latest_app_ver) > parse_semver(cur_app_ver))
        has_update = (parse_semver(latest_ver) > parse_semver(cur_ver)) or needs_app_binary
        return {
            "ok": True,
            "currentVersion": cur_ver,
            "latestVersion": latest_ver,
            "currentAppVersion": cur_app_ver,
            "latestAppVersion": latest_app_ver,
            "needsAppBinaryUpdate": needs_app_binary,
            "hasUpdate": has_update,
            "dmgUrl": dmg_url,
            "notes": str(remote.get("notes") or ""),
            "repo": repo,
            "branch": branch,
        }
    except Exception as exc:
        return {
            "ok": False,
            "currentVersion": cur_ver,
            "latestVersion": cur_ver,
            "currentAppVersion": cur_app_ver,
            "latestAppVersion": cur_app_ver,
            "needsAppBinaryUpdate": False,
            "hasUpdate": False,
            "error": f"检查线上更新失败：{exc}",
            "repo": repo,
        }


def apply_app_bundle_self_update(hub: "OfficeHub", dmg_url: str, latest_ver: str, app_dst: str) -> dict:
    """Download latest macOS DMG, atomically replace the .app bundle, clear quarantine, and auto-relaunch!"""
    work_dir = Path(tempfile.mkdtemp(prefix="cat_lake_app_upd_"))
    dmg_path = work_dir / "CatLakeOffice.dmg"
    mnt_dir = work_dir / "mnt"
    mnt_dir.mkdir(parents=True, exist_ok=True)
    try:
        subprocess.run(["curl", "-fsSL", "--max-time", "90", dmg_url, "-o", str(dmg_path)], check=True)
        subprocess.run(
            ["hdiutil", "attach", str(dmg_path), "-mountpoint", str(mnt_dir), "-nobrowse", "-quiet"],
            check=True,
        )
        apps = [p for p in mnt_dir.iterdir() if p.is_dir() and p.name.endswith(".app")]
        if not apps:
            subprocess.run(["hdiutil", "detach", str(mnt_dir), "-quiet"], check=False)
            shutil.rmtree(work_dir, ignore_errors=True)
            return {"ok": False, "error": "安装包内未找到 .app 文件"}
        src_app = apps[0]

        script_path = work_dir / "relaunch.sh"
        # Quote safely via shlex-style single quotes
        def sq(s: str) -> str:
            return "'" + s.replace("'", "'\"'\"'") + "'"

        script_body = (
            "#!/bin/bash\n"
            "set -e\n"
            f"SRC_APP={sq(str(src_app))}\n"
            f"APP_DST={sq(str(app_dst))}\n"
            f"MNT_DIR={sq(str(mnt_dir))}\n"
            f"WORK_DIR={sq(str(work_dir))}\n"
            "sleep 1.2\n"
            'pkill -x "CatLakeOffice" 2>/dev/null || true\n'
            "sleep 0.5\n"
            'TMP_NEW="${APP_DST}.new"\n'
            'rm -rf "$TMP_NEW"\n'
            'ditto "$SRC_APP" "$TMP_NEW"\n'
            'xattr -dr com.apple.quarantine "$TMP_NEW" 2>/dev/null || true\n'
            'rm -rf "$APP_DST"\n'
            'mv "$TMP_NEW" "$APP_DST"\n'
            'hdiutil detach "$MNT_DIR" -quiet 2>/dev/null || true\n'
            'rm -rf "$WORK_DIR"\n'
            'open "$APP_DST"\n'
        )
        script_path.write_text(script_body, encoding="utf-8")
        os.chmod(script_path, 0o755)

        hub.broadcast("updated", {"newVersion": latest_ver, "appRestarting": True})
        subprocess.Popen(
            ["/bin/bash", str(script_path)],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        # Gracefully exit server shortly after sending JSON reply so new .app starts cleanly
        threading.Thread(target=lambda: (time.sleep(0.9), os._exit(0)), daemon=True).start()
        return {
            "ok": True,
            "newVersion": latest_ver,
            "appRestarting": True,
            "message": f"正在自动替换新版 .app (v{latest_ver}) 并重启...",
        }
    except Exception as exc:
        subprocess.run(["hdiutil", "detach", str(mnt_dir), "-quiet"], check=False)
        shutil.rmtree(work_dir, ignore_errors=True)
        return {"ok": False, "error": f"自动更新 .app 本体失败：{exc}"}


def apply_online_update(hub: "OfficeHub") -> dict:
    local = read_local_version()
    repo = str(local.get("repo") or "Dannaisme2/cat-lake-office").strip()
    branch = str(local.get("branch") or "main").strip()

    # Check if native macOS .app binary itself needs a full seamless self-update!
    chk = check_online_update()
    if sys.platform == "darwin" and chk.get("ok") and chk.get("needsAppBinaryUpdate"):
        app_dst = detect_running_app_bundle()
        if app_dst and os.access(os.path.dirname(app_dst), os.W_OK):
            return apply_app_bundle_self_update(
                hub,
                chk.get("dmgUrl") or f"https://github.com/{repo}/releases/latest/download/CatLakeOffice-macOS.dmg",
                chk.get("latestVersion") or local.get("version") or "1.3.3",
                app_dst,
            )

    zip_url = f"https://github.com/{repo}/archive/refs/heads/{branch}.zip"
    old_server_bytes = (BASE_DIR / "server.py").read_bytes() if (BASE_DIR / "server.py").exists() else b""
    tmp_dir = Path(tempfile.mkdtemp(prefix="cat_lake_upd_"))
    try:
        zip_bytes = fetch_url_bytes(zip_url, timeout=30)
        zip_path = tmp_dir / "repo.zip"
        zip_path.write_bytes(zip_bytes)

        with zipfile.ZipFile(zip_path, "r") as zf:
            zf.extractall(tmp_dir)

        extracted_roots = [p for p in tmp_dir.iterdir() if p.is_dir()]
        if not extracted_roots:
            return {"ok": False, "error": "下载的更新包为空"}
        src_root = extracted_roots[0]
        if not (src_root / "server.py").is_file() or not (src_root / "public" / "index.html").is_file():
            return {"ok": False, "error": "更新包缺少核心文件，已中止覆盖"}

        # Copy all updated files EXCEPT user's `data/` directory (preserves state.json, config.json!)
        updated_files = 0
        for root, dirs, files in os.walk(src_root):
            rel_root = Path(root).relative_to(src_root)
            dirs[:] = [d for d in dirs if d not in ("data", ".git", "__pycache__")]
            dst_root = BASE_DIR / rel_root
            dst_root.mkdir(parents=True, exist_ok=True)
            for fn in files:
                if fn in (".DS_Store",):
                    continue
                src_file = Path(root) / fn
                dst_file = dst_root / fn
                shutil.copy2(src_file, dst_file)
                updated_files += 1

        for exe_name in ("server.py", "mcp_bridge.py", "start-mac.command", "install-mac.sh"):
            p = BASE_DIR / exe_name
            if p.is_file():
                try:
                    os.chmod(p, 0o755)
                except OSError:
                    pass

        new_info = read_local_version()
        new_ver = str(new_info.get("version") or local.get("version") or "1.3.3")
        new_server_bytes = (BASE_DIR / "server.py").read_bytes() if (BASE_DIR / "server.py").exists() else b""
        server_changed = new_server_bytes != old_server_bytes

        hub.broadcast("updated", {"newVersion": new_ver, "serverRestarting": server_changed})

        if server_changed:
            def _restart_self() -> None:
                time.sleep(1.2)
                try:
                    os.execv(sys.executable, [sys.executable, *sys.argv])
                except Exception:
                    os._exit(0)

            threading.Thread(target=_restart_self, daemon=True).start()

        return {
            "ok": True,
            "newVersion": new_ver,
            "updatedFiles": updated_files,
            "serverRestarting": server_changed,
            "appRestarting": False,
            "notes": str(new_info.get("notes") or ""),
        }
    except Exception as exc:
        return {"ok": False, "error": f"线上更新失败：{exc}"}
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)


def list_custom_pet_slots() -> dict:
    slots: dict[str, str] = {}
    if not CUSTOM_PET_DIR.is_dir():
        return slots
    for slot in CUSTOM_PET_SLOTS:
        for ext in (".webp", ".png", ".gif", ".jpg", ".jpeg"):
            p = CUSTOM_PET_DIR / f"{slot}{ext}"
            if p.is_file():
                mtime = int(p.stat().st_mtime)
                slots[slot] = f"/custom-pet/{p.name}?t={mtime}"
                break
    return slots


def save_custom_pet_slot(slot: str, data_url: str) -> dict:
    if slot not in CUSTOM_PET_SLOTS:
        return {"ok": False, "error": f"不支持的槽位：{slot}"}
    if not data_url.startswith("data:image/") or ";base64," not in data_url:
        return {"ok": False, "error": "请上传有效的图片文件（PNG / WebP / JPG / GIF）"}
    header, b64 = data_url.split(";base64,", 1)
    mime = header[len("data:"):].lower()
    ext_map = {
        "image/webp": ".webp",
        "image/png": ".png",
        "image/gif": ".gif",
        "image/jpeg": ".jpg",
        "image/jpg": ".jpg",
    }
    ext = ext_map.get(mime, ".png")
    try:
        raw = base64.b64decode(b64)
    except Exception:
        return {"ok": False, "error": "图片解码失败"}
    if len(raw) > 12 * 1024 * 1024:
        return {"ok": False, "error": "图片不能超过 12 MB"}
    CUSTOM_PET_DIR.mkdir(parents=True, exist_ok=True)
    for old_ext in (".webp", ".png", ".gif", ".jpg", ".jpeg"):
        old_p = CUSTOM_PET_DIR / f"{slot}{old_ext}"
        if old_p.exists():
            try:
                old_p.unlink()
            except OSError:
                pass
    dst = CUSTOM_PET_DIR / f"{slot}{ext}"
    dst.write_bytes(raw)
    return {"ok": True, "slot": slot, "url": f"/custom-pet/{dst.name}?t={int(time.time())}", "slots": list_custom_pet_slots()}


def reset_custom_pet_slots(slot: str | None = None) -> dict:
    if CUSTOM_PET_DIR.is_dir():
        targets = (slot,) if (slot and slot in CUSTOM_PET_SLOTS) else CUSTOM_PET_SLOTS
        for s in targets:
            for ext in (".webp", ".png", ".gif", ".jpg", ".jpeg"):
                p = CUSTOM_PET_DIR / f"{s}{ext}"
                if p.exists():
                    try:
                        p.unlink()
                    except OSError:
                        pass
    return {"ok": True, "slots": list_custom_pet_slots()}


CHAT_ID_QUERY_KEYS = ("conversation_id", "chat_id", "thread_id", "bot_id", "conv_id", "id")


def normalize_chat_key(url: str) -> str:
    raw = str(url or "").strip()
    if not raw:
        return ""
    try:
        from urllib.parse import parse_qs
        p = urlparse(raw)
        if not p.scheme or not p.netloc:
            return raw.split("#")[0].rstrip("/")
        host = p.netloc.lower()
        path = (p.path or "").rstrip("/")
        qmap = parse_qs(p.query or "")
        kept = []
        for k in CHAT_ID_QUERY_KEYS:
            vals = qmap.get(k)
            if vals and vals[0]:
                kept.append(f"{k}={vals[0]}")
        qs = f"?{'&'.join(kept)}" if kept else ""
        return f"{p.scheme.lower()}://{host}{path}{qs}"
    except Exception:
        return raw.split("#")[0].rstrip("/")


class OfficeHub:
    def __init__(self) -> None:
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        self.lock = threading.RLock()
        self.clients: list[queue.Queue] = []
        self.config = self._load_config()
        self.state = self._load_state()
        self.sources: dict[str, dict] = {}
        self.activity: list[dict] = []
        self.dispatches: list[dict] = []
        self.ext_last_seen_at: float = 0.0
        self.ext_version: str = ""

    def touch_extension(self, ext_version: str = "") -> None:
        with self.lock:
            self.ext_last_seen_at = now_ts()
            if ext_version:
                self.ext_version = str(ext_version).strip()[:24]

    def is_extension_online(self) -> bool:
        with self.lock:
            return (now_ts() - self.ext_last_seen_at) < 25.0

    def _load_config(self) -> dict:
        cfg = dict(DEFAULT_CONFIG)
        if CONFIG_FILE.exists():
            try:
                cfg.update(json.loads(CONFIG_FILE.read_text(encoding="utf-8")))
            except Exception:
                pass
        else:
            CONFIG_FILE.write_text(json.dumps(cfg, ensure_ascii=False, indent=2), encoding="utf-8")
        return cfg

    def _save_config(self) -> None:
        CONFIG_FILE.write_text(json.dumps(self.config, ensure_ascii=False, indent=2), encoding="utf-8")

    def _load_state(self) -> dict:
        if STATE_FILE.exists():
            try:
                saved = json.loads(STATE_FILE.read_text(encoding="utf-8"))
                if isinstance(saved, dict) and isinstance(saved.get("cats"), list) and saved["cats"]:
                    return saved
            except Exception:
                pass
        initial = {
            "cats": [dict(c, lastEventAt=0, lastSource="") for c in DEFAULT_CATS],
            "updatedAt": now_ts(),
        }
        self._persist_state(initial)
        return initial

    def _persist_state(self, state_obj: dict | None = None) -> None:
        target = state_obj if state_obj is not None else self.state
        tmp = STATE_FILE.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(target, ensure_ascii=False, indent=2), encoding="utf-8")
        tmp.replace(STATE_FILE)

    def snapshot(self) -> dict:
        with self.lock:
            now = now_ts()
            active_sources = {
                k: {**v, "online": (now - v.get("lastSeen", 0)) < 45}
                for k, v in self.sources.items()
            }
            return {
                "version": read_local_version().get("version", "1.3.4"),
                "cats": self.state["cats"],
                "updatedAt": self.state["updatedAt"],
                "sources": active_sources,
                "activity": self.activity[:25],
                "config": self.config,
                "extOnline": (now - self.ext_last_seen_at) < 25.0,
                "extVersion": self.ext_version,
            }

    def subscribe(self) -> queue.Queue:
        q: queue.Queue = queue.Queue(maxsize=32)
        with self.lock:
            self.clients.append(q)
        return q

    def unsubscribe(self, q: queue.Queue) -> None:
        with self.lock:
            if q in self.clients:
                self.clients.remove(q)

    def broadcast(self, event_name: str, payload: dict) -> None:
        raw = f"event: {event_name}\ndata: {json.dumps(payload, ensure_ascii=False)}\n\n".encode("utf-8")
        with self.lock:
            dead = []
            for q in self.clients:
                try:
                    q.put_nowait(raw)
                except queue.Full:
                    dead.append(q)
            for q in dead:
                if q in self.clients:
                    self.clients.remove(q)

    def find_cat(self, identifier: str | None) -> dict | None:
        if not identifier:
            return None
        needle = identifier.strip().lower()
        for c in self.state["cats"]:
            if needle in {
                c["id"].lower(),
                c.get("name", "").lower(),
                c.get("role", "").lower(),
                c.get("preset", "").lower(),
            }:
                return c
        return None

    def route_cat(self, hint: str | None, text: str, platform: str) -> dict:
        # 1. Explicit cat binding (id / name / role / preset)
        if hint and hint != "auto":
            matched = self.find_cat(hint)
            if matched:
                return matched

        # 2. Keyword routing on title + prompt + message
        haystack = (text or "").lower()
        best_id = None
        best_hits = 0
        for cat_id, keywords in ROUTING_RULES:
            hits = sum(1 for kw in keywords if kw in haystack)
            if hits > best_hits:
                best_hits = hits
                best_id = cat_id

        if best_id:
            matched = self.find_cat(best_id)
            if matched:
                return matched

        # 3. Default fallback by platform
        plat_lower = (platform or "").lower()
        if "gemini" in plat_lower:
            return self.find_cat("cat-qa") or self.state["cats"][0]
        if "豆包" in plat_lower or "doubao" in plat_lower:
            return self.find_cat("cat-knowledge") or self.state["cats"][0]
        return self.find_cat("cat-qa") or self.state["cats"][0]

    def record_source(self, source: str, platform: str, detail: str = "") -> None:
        key = source or platform or "external"
        self.sources[key] = {
            "source": key,
            "platform": platform or key,
            "detail": detail[:80],
            "lastSeen": now_ts(),
            "lastSeenText": now_hhmmss(),
        }

    def format_dynamic_message(self, cat: dict, status: str, topic: str, platform: str) -> str:
        topic_short = (topic[:18] + "…") if len(topic) > 18 else topic
        style = str(self.config.get("voice_style") or "cat")
        preset = cat.get("preset") or ""

        if style == "plain":
            if status == "working":
                return f"正在处理：{topic_short}" if topic_short else f"正在通过 {platform or cat.get('platform')} 处理中..."
            if status == "waiting":
                return f"「{topic_short}」已回复，等你回来看一眼~" if topic_short else "回复好啦，等你确认一下~"
            if status == "done":
                return f"「{topic_short}」搞定啦 ✓" if topic_short else "刚才的任务已完成 ✓"
            return "暂时没有新消息，先在竹筏上休息 Zzz"

        # Default: 🐾 可爱猫猫口吻（不脱敏，保留真实话题，按每只猫的性格说话！）
        if status == "working":
            if topic_short:
                working_by_preset = {
                    "ailearn":   f"喵呜~ 正在猛啃「{topic_short}」，小爪敲键盘冒烟中 🐾",
                    "knowledge": f"咔哒咔哒~ 正在把「{topic_short}」叼进知识库码整齐 🐾",
                    "dataclean": f"哼哧哼哧~ 正在扒拉整理「{topic_short}」的小数据块 🐾",
                    "qa":        f"来啦来啦~ 摇着尾巴帮你琢磨「{topic_short}」中 🐾",
                    "fun":       f"本喵难得营业！正在研究「{topic_short}」哦 🐾",
                }
                return working_by_preset.get(preset, f"喵呜~ 正在认真处理「{topic_short}」中 🐾")
            return f"喵~ 正在通过 {platform or cat.get('platform')} 疯狂敲键盘中 🐾"

        if status == "waiting":
            return (
                f"喵~「{topic_short}」写完啦，快切回来摸摸头验收嘛 🐾"
                if topic_short
                else "喵呜~ 已经回复完啦，等你回来看一眼摸摸头 🐾"
            )

        if status == "done":
            return (
                f"「{topic_short}」搞定咯！伸个懒腰等夸夸 ✨"
                if topic_short
                else "本轮小任务圆满搞定咯！伸个懒腰 ✨"
            )

        return "暂时没新活儿啦，抱着小抱枕在竹筏上摊平打盹 Zzz"

    def report_event(self, payload: dict) -> dict:
        with self.lock:
            status = str(payload.get("status", "working")).lower()
            if status not in VALID_STATUSES:
                status = "working"

            platform = str(payload.get("platform") or "").strip()
            source = str(payload.get("source") or platform or "api").strip()
            cat_hint = payload.get("cat") or payload.get("catId") or payload.get("agent")
            title = str(payload.get("title") or "").strip()
            prompt = str(payload.get("prompt") or "").strip()
            msg = str(payload.get("msg") or payload.get("message") or "").strip()
            stage = str(payload.get("stage") or payload.get("node") or payload.get("step") or "").strip()[:60]
            progress = str(payload.get("progress") or "").strip()[:24]
            prev_result = str(
                payload.get("prev_result")
                or payload.get("prevResult")
                or payload.get("previous_result")
                or ""
            ).strip()[:1200]
            detail = str(
                payload.get("detail")
                or payload.get("summary")
                or payload.get("result")
                or payload.get("reply")
                or ""
            ).strip()[:2400]
            url = str(payload.get("url") or "").strip()[:500]
            choices = clean_choices(
                payload.get("choices")
                or payload.get("options")
                or payload.get("items")
                or payload.get("gaps")
            )
            if not choices and detail and status in {"waiting", "done"}:
                choices = extract_choices_from_text(detail)

            self.record_source(source, platform, stage or title or msg or status)

            # Heartbeat-only ping from extension/bridge
            if payload.get("heartbeatOnly"):
                snap = self.snapshot()
                self.broadcast("state", snap)
                return {"ok": True, "heartbeat": True}

            chat_key = normalize_chat_key(payload.get("chatKey") or url)
            is_chrome_chat = source in {"chrome-gemini", "chrome-doubao"}
            if cat_hint in {"unbound", "none"}:
                return {"ok": True, "ignored": True, "reason": "unbound_chat"}

            if (not cat_hint or cat_hint == "auto") and chat_key:
                for c in self.state["cats"]:
                    if c.get("boundKey") and c.get("boundKey") == chat_key:
                        cat_hint = c["id"]
                        break

            # Strict 1-to-1 protection: if an explicit cat was passed by a Chrome chat page,
            # verify that cat isn't already bound to a DIFFERENT conversation!
            if is_chrome_chat and chat_key and cat_hint and cat_hint != "auto":
                target_cat = self.find_cat(cat_hint)
                if target_cat and target_cat.get("boundKey") and target_cat.get("boundKey") != chat_key:
                    return {"ok": True, "ignored": True, "reason": "chat_mismatch"}

            # If a Chrome webpage is NOT bound to any cat, NEVER pollute cats that already have 1-to-1 bindings!
            if is_chrome_chat and (not cat_hint or cat_hint == "auto"):
                unbound_cats = [c for c in self.state["cats"] if not c.get("boundKey")]
                if not unbound_cats:
                    return {"ok": True, "ignored": True, "reason": "all_cats_bound"}

            cat = self.route_cat(cat_hint, f"{title} {stage} {prompt} {msg}", platform)
            if is_chrome_chat and (not cat_hint or cat_hint == "auto") and cat.get("boundKey") and cat.get("boundKey") != chat_key:
                return {"ok": True, "ignored": True, "reason": "protected_bound_cat"}
            prev_status = cat.get("status")

            if not msg:
                topic = stage or title or prompt
                msg = self.format_dynamic_message(cat, status, topic, platform)

            cat["status"] = status
            cat["msg"] = msg[:140]
            if platform:
                cat["platform"] = platform
            cat["manualOverride"] = True
            cat["lastEventAt"] = now_ts()
            cat["lastSource"] = source

            if url:
                cat["lastUrl"] = url
            if stage:
                cat["lastStage"] = stage
            elif title and status in {"working", "waiting", "done"}:
                cat["lastStage"] = title[:60]
            if progress:
                cat["lastProgress"] = progress
            if prev_result:
                cat["lastPrevResult"] = prev_result
            if detail:
                cat["lastDetail"] = detail
            if choices:
                cat["lastChoices"] = choices
            elif status == "working" and payload.get("clearChoices"):
                cat["lastChoices"] = []

            # Record/update per-cat workflow nodes timeline (newest first, max 15)
            has_rich_info = bool(stage or prev_result or detail or choices)
            if status in {"working", "waiting", "done"} and (
                prev_status != status or has_rich_info or payload.get("forceLog")
            ):
                nodes = cat.setdefault("nodes", [])
                node_stage = stage or title[:48] or (prompt[:40] if prompt else "当前节点")
                node_entry = {
                    "id": f"n-{int(now_ts() * 1000)}",
                    "time": now_hhmm(),
                    "stage": node_stage,
                    "status": status,
                    "msg": cat["msg"],
                    "prevResult": prev_result,
                    "detail": detail,
                    "choices": choices,
                    "progress": progress,
                    "platform": platform or cat.get("platform", ""),
                    "url": url or cat.get("lastUrl", ""),
                    "ts": now_ts(),
                }
                # Update top node in-place if transitioning working -> waiting/done for the same stage within 15 min
                if (
                    nodes
                    and nodes[0].get("status") == "working"
                    and status in {"waiting", "done", "working"}
                    and nodes[0].get("stage") == node_stage
                    and (now_ts() - float(nodes[0].get("ts") or 0)) < 900
                ):
                    merged_node = dict(nodes[0])
                    merged_node.update(
                        {
                            "time": node_entry["time"],
                            "status": status,
                            "msg": node_entry["msg"],
                            "ts": node_entry["ts"],
                        }
                    )
                    if prev_result:
                        merged_node["prevResult"] = prev_result
                    if detail:
                        merged_node["detail"] = detail
                    if choices:
                        merged_node["choices"] = choices
                    if progress:
                        merged_node["progress"] = progress
                    if url:
                        merged_node["url"] = url
                    nodes[0] = merged_node
                elif not (
                    nodes
                    and nodes[0].get("stage") == node_stage
                    and nodes[0].get("status") == status
                    and nodes[0].get("msg") == node_entry["msg"]
                    and nodes[0].get("detail") == detail
                    and nodes[0].get("choices") == choices
                ):
                    nodes.insert(0, node_entry)
                    del nodes[15:]

            if (stage or title) and status == "working":
                tasks = cat.setdefault("tasks", [])
                clean_title = (stage or title)[:42]
                if not tasks or tasks[0] != clean_title:
                    tasks.insert(0, clean_title)
                    del tasks[6:]

            # Log activity if meaningful change or new message
            if prev_status != status or payload.get("forceLog") or status in {"working", "waiting", "done"}:
                entry = {
                    "time": now_hhmmss(),
                    "catId": cat["id"],
                    "catName": cat["name"],
                    "platform": platform or cat.get("platform", ""),
                    "source": source,
                    "status": status,
                    "stage": stage or title[:36],
                    "msg": cat["msg"],
                }
                if not (
                    self.activity
                    and self.activity[0]["catId"] == entry["catId"]
                    and self.activity[0]["status"] == entry["status"]
                    and self.activity[0]["msg"] == entry["msg"]
                ):
                    self.activity.insert(0, entry)
                    del self.activity[30:]

            self.state["updatedAt"] = now_ts()
            self._persist_state()
            snap = self.snapshot()
            self.broadcast("state", snap)
            return {"ok": True, "cat": cat, "routedTo": cat["id"]}

    def sync_cats_from_ui(self, cats_list: list[dict]) -> dict:
        with self.lock:
            if not isinstance(cats_list, list) or not cats_list:
                return {"ok": False, "error": "cats must be a non-empty list"}
            # Preserve server-managed live workflow metadata when UI updates layout/name/role/sleepPose
            old_map = {c["id"]: c for c in self.state["cats"]}
            preserve_keys = (
                "lastEventAt",
                "lastSource",
                "lastStage",
                "lastProgress",
                "lastPrevResult",
                "lastDetail",
                "lastChoices",
                "lastUrl",
                "nodes",
                "boundKey",
                "boundUrl",
                "boundTitle",
                "boundPlatform",
            )
            merged = []
            for c in cats_list:
                prev = old_map.get(c.get("id", ""), {})
                item = dict(c)
                for k in preserve_keys:
                    if k not in item and k in prev:
                        item[k] = prev[k]
                item.setdefault("lastEventAt", 0)
                item.setdefault("lastSource", "")
                if prev.get("status") != item.get("status"):
                    item["lastEventAt"] = now_ts()
                merged.append(item)
            self.state["cats"] = merged
            self.state["updatedAt"] = now_ts()
            self._persist_state()
            snap = self.snapshot()
            self.broadcast("state", snap)
            return {"ok": True, "count": len(merged)}

    def bind_chat(self, payload: dict) -> dict:
        """Bind one specific Gemini/Doubao conversation URL 1-to-1 to one cat (or unbind)."""
        with self.lock:
            cat_id = str(payload.get("cat") or payload.get("catId") or "").strip()
            url = str(payload.get("url") or "").strip()[:500]
            chat_key = normalize_chat_key(payload.get("chatKey") or url)
            title = str(payload.get("title") or "").strip()[:80]
            platform = str(payload.get("platform") or "").strip()[:30]
            unbind_only = bool(payload.get("unbind"))

            if unbind_only and cat_id:
                target = self.find_cat(cat_id)
                if target:
                    for k in ("boundKey", "boundUrl", "boundTitle", "boundPlatform"):
                        target.pop(k, None)
                    self.state["updatedAt"] = now_ts()
                    self._persist_state()
                    self.broadcast("state", self.snapshot())
                    return {"ok": True, "unbound": True, "cat": target}
                return {"ok": False, "error": "Cat not found"}

            if not chat_key:
                return {"ok": False, "error": "Missing conversation URL"}

            # Ensure 1 conversation -> at most 1 cat
            for c in self.state["cats"]:
                if c.get("boundKey") == chat_key:
                    for k in ("boundKey", "boundUrl", "boundTitle", "boundPlatform"):
                        c.pop(k, None)

            bound_cat = None
            if cat_id and cat_id != "auto":
                bound_cat = self.find_cat(cat_id)
                if not bound_cat:
                    return {"ok": False, "error": f"Unknown cat: {cat_id}"}
                bound_cat["boundKey"] = chat_key
                bound_cat["boundUrl"] = url or chat_key
                bound_cat["boundTitle"] = title or (platform or "已绑定对话")
                if platform:
                    bound_cat["boundPlatform"] = platform
                    bound_cat["platform"] = platform

            self.state["updatedAt"] = now_ts()
            self._persist_state()
            snap = self.snapshot()
            self.broadcast("state", snap)
            return {"ok": True, "boundCat": bound_cat, "chatKey": chat_key}

    def queue_dispatch(self, payload: dict) -> dict:
        """Dispatch a real prompt from the lake UI directly into the cat's bound Gemini/Doubao conversation."""
        with self.lock:
            cat_id = str(payload.get("cat") or payload.get("catId") or "").strip()
            prompt = str(payload.get("prompt") or payload.get("text") or "").strip()[:2000]
            if not prompt:
                return {"ok": False, "error": "任务内容不能为空"}
            cat = self.find_cat(cat_id)
            if not cat:
                return {"ok": False, "error": "未找到对应猫猫"}

            cat["status"] = "working"
            cat["manualOverride"] = True
            cat["msg"] = self.format_dynamic_message(cat, "working", prompt, cat.get("platform", ""))[:140]
            cat["lastEventAt"] = now_ts()
            cat["lastSource"] = "ui-dispatch"
            tasks = cat.setdefault("tasks", [])
            clean_task = prompt[:48]
            if not tasks or tasks[0] != clean_task:
                tasks.insert(0, clean_task)
                del tasks[6:]

            bound_url = str(cat.get("boundUrl") or "").strip()
            bound_key = str(cat.get("boundKey") or "").strip()
            job = None
            if bound_url:
                job = {
                    "id": f"job-{int(now_ts() * 1000)}",
                    "catId": cat["id"],
                    "catName": cat["name"],
                    "boundUrl": bound_url,
                    "boundKey": bound_key or normalize_chat_key(bound_url),
                    "platform": cat.get("boundPlatform") or cat.get("platform") or "",
                    "prompt": prompt,
                    "createdAt": now_ts(),
                }
                self.dispatches.append(job)
                del self.dispatches[:-20]

            self.state["updatedAt"] = now_ts()
            self._persist_state()
            self.broadcast("state", self.snapshot())
            if job:
                self.broadcast("dispatch", job)
                return {
                    "ok": True,
                    "dispatched": True,
                    "jobId": job["id"],
                    "boundUrl": bound_url,
                    "boundTitle": cat.get("boundTitle", ""),
                    "extOnline": self.is_extension_online(),
                    "extVersion": self.ext_version,
                }
            return {
                "ok": True,
                "dispatched": False,
                "reason": "unbound",
                "extOnline": self.is_extension_online(),
                "extVersion": self.ext_version,
                "message": "此猫尚未绑定具体的 Gemini/豆包对话框",
            }

    def poll_dispatches(self, ext_version: str = "") -> list[dict]:
        with self.lock:
            self.touch_extension(ext_version)
            now = now_ts()
            # Drop expired jobs older than 90 seconds
            self.dispatches = [j for j in self.dispatches if (now - float(j.get("createdAt") or 0)) < 90]
            return list(self.dispatches)

    def ack_dispatch(self, payload: dict) -> dict:
        with self.lock:
            job_id = str(payload.get("id") or "").strip()
            ext_ver = str(payload.get("extVersion") or "").strip()
            self.touch_extension(ext_ver)
            removed = next((j for j in self.dispatches if j.get("id") == job_id), None)
            self.dispatches = [j for j in self.dispatches if j.get("id") != job_id]
            if "delivered" in payload or "filled" in payload or "error" in payload:
                result_ev = {
                    "id": job_id,
                    "catId": str(payload.get("catId") or (removed.get("catId") if removed else "")),
                    "catName": str(payload.get("catName") or (removed.get("catName") if removed else "")),
                    "delivered": bool(payload.get("delivered")),
                    "filled": bool(payload.get("filled")),
                    "sent": bool(payload.get("sent")),
                    "method": str(payload.get("method") or ""),
                    "error": str(payload.get("error") or ""),
                    "extVersion": ext_ver or self.ext_version,
                }
                self.broadcast("dispatch_result", result_ev)
            return {"ok": True, "id": job_id}

    def update_config(self, patch: dict) -> dict:
        with self.lock:
            for k in ("studio_name", "voice_style", "watch_dir", "watch_cat_id", "working_timeout_sec", "done_to_idle_sec"):
                if k in patch:
                    if k == "studio_name":
                        self.config[k] = str(patch[k]).strip()[:30]
                    elif k == "voice_style":
                        self.config[k] = "plain" if str(patch[k]) == "plain" else "cat"
                    else:
                        self.config[k] = patch[k]
            if not self.config.get("studio_name"):
                self.config["studio_name"] = DEFAULT_CONFIG["studio_name"]
            self._save_config()
            snap = self.snapshot()
            self.broadcast("state", snap)
            return {"ok": True, "config": self.config}

    def tick_auto_transitions(self) -> None:
        """
        Safely relax finished cats back to idle WITHOUT falsely marking unfinished work as done
        and WITHOUT expiring `waiting` alerts (so pending user choices never disappear!).
        """
        with self.lock:
            now = now_ts()
            chrome_work_timeout = max(180, int(self.config.get("working_timeout_sec", 600)))
            mcp_work_timeout = max(1800, chrome_work_timeout * 3)
            idle_timeout = max(60, int(self.config.get("done_to_idle_sec", 300)))
            changed = False
            for cat in self.state["cats"]:
                last_at = float(cat.get("lastEventAt") or 0)
                if last_at <= 0:
                    continue
                age = now - last_at
                st = cat.get("status")
                src = str(cat.get("lastSource") or "").lower()
                # NEVER auto-expire `waiting` — user still needs to review/pick options!
                if st == "waiting":
                    continue
                # NEVER falsely mark `working` as `done`! Only relax abandoned sessions to `idle`.
                if st == "working":
                    limit = chrome_work_timeout if src.startswith("chrome-") else mcp_work_timeout
                    if age > limit:
                        cat["status"] = "idle"
                        cat["msg"] = "好久没收到新进度啦，先回竹筏歇会儿（点我看上次节点）Zzz"
                        cat["lastEventAt"] = now
                        changed = True
                elif st == "done" and age > idle_timeout:
                    cat["status"] = "idle"
                    cat["msg"] = self.format_dynamic_message(cat, "idle", "", "")
                    cat["lastEventAt"] = now
                    changed = True
            if changed:
                self.state["updatedAt"] = now
                self._persist_state()
                self.broadcast("state", self.snapshot())


HUB = OfficeHub()


def start_background_workers() -> None:
    def auto_idle_loop() -> None:
        while True:
            time.sleep(5)
            try:
                HUB.tick_auto_transitions()
            except Exception:
                pass

    def folder_watch_loop() -> None:
        seen_mtimes: dict[str, float] = {}
        last_dir = ""
        while True:
            time.sleep(3)
            try:
                watch_dir = os.path.expanduser(str(HUB.config.get("watch_dir") or "").strip())
                if not watch_dir or not os.path.isdir(watch_dir):
                    last_dir = ""
                    seen_mtimes.clear()
                    continue

                if watch_dir != last_dir:
                    # Initial baseline scan without spamming notifications
                    seen_mtimes.clear()
                    for root, _, files in os.walk(watch_dir):
                        for fn in files:
                            if fn.startswith("."):
                                continue
                            fp = os.path.join(root, fn)
                            try:
                                seen_mtimes[fp] = os.path.getmtime(fp)
                            except OSError:
                                pass
                    last_dir = watch_dir
                    HUB.record_source("folder-watcher", "豆包本地目录", Path(watch_dir).name)
                    continue

                HUB.record_source("folder-watcher", "豆包本地目录", Path(watch_dir).name)
                for root, _, files in os.walk(watch_dir):
                    for fn in files:
                        if fn.startswith(".") or fn.endswith((".tmp", ".crdownload", ".part")):
                            continue
                        fp = os.path.join(root, fn)
                        try:
                            mt = os.path.getmtime(fp)
                        except OSError:
                            continue
                        prev = seen_mtimes.get(fp)
                        if prev is None or mt > prev + 0.5:
                            seen_mtimes[fp] = mt
                            HUB.report_event(
                                {
                                    "cat": HUB.config.get("watch_cat_id") or "auto",
                                    "status": "done",
                                    "platform": "豆包工作",
                                    "source": "folder-watcher",
                                    "title": fn,
                                    "msg": f"检测到新文件落盘：{fn[:24]} ✓",
                                }
                            )
            except Exception:
                pass

    threading.Thread(target=auto_idle_loop, daemon=True).start()
    threading.Thread(target=folder_watch_loop, daemon=True).start()


MIME_TYPES = {
    ".html": "text/html; charset=utf-8",
    ".js": "application/javascript; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".json": "application/json; charset=utf-8",
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".webp": "image/webp",
    ".svg": "image/svg+xml",
    ".glb": "model/gltf-binary",
    ".mjs": "application/javascript; charset=utf-8",
}


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt: str, *args) -> None:
        # Keep terminal output concise
        if args and str(args[0]).startswith(("POST /api/report", "POST /api/test")):
            print(f"[{now_hhmmss()}] {fmt % args}", flush=True)

    def _send_cors_headers(self) -> None:
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, PUT, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, Authorization")
        self.send_header("Access-Control-Allow-Private-Network", "true")

    def _send_json(self, obj: dict, status: int = 200) -> None:
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self._send_cors_headers()
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _read_json_body(self) -> dict:
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0:
            return {}
        raw = self.rfile.read(min(length, 2_000_000))
        try:
            return json.loads(raw.decode("utf-8"))
        except Exception:
            return {}

    def do_OPTIONS(self) -> None:
        self.send_response(HTTPStatus.NO_CONTENT)
        self._send_cors_headers()
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path

        if path == "/api/health":
            self._send_json({
                "ok": True,
                "service": "cat-lake-office",
                "version": read_local_version().get("version", "1.2.0"),
                "time": now_hhmmss(),
            })
            return

        if path == "/api/state":
            self._send_json(HUB.snapshot())
            return

        if path == "/api/update/check":
            self._send_json(check_online_update())
            return

        if path == "/api/custom-pet":
            self._send_json({"ok": True, "slots": list_custom_pet_slots()})
            return

        if path.startswith("/custom-pet/"):
            rel_pet = path[len("/custom-pet/"):].lstrip("/")
            pet_path = (CUSTOM_PET_DIR / rel_pet).resolve()
            if not str(pet_path).startswith(str(CUSTOM_PET_DIR.resolve())) or not pet_path.is_file():
                self._send_json({"ok": False, "error": "Not found"}, status=404)
                return
            data = pet_path.read_bytes()
            mime = MIME_TYPES.get(pet_path.suffix.lower(), "application/octet-stream")
            self.send_response(HTTPStatus.OK)
            self._send_cors_headers()
            self.send_header("Content-Type", mime)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(data)
            return

        if path == "/api/dispatch/poll":
            from urllib.parse import parse_qs
            q = parse_qs(parsed.query or "")
            ext_ver = (q.get("extVersion") or [""])[0]
            self._send_json({"ok": True, "jobs": HUB.poll_dispatches(ext_ver)})
            return

        if path == "/api/events":
            self.send_response(HTTPStatus.OK)
            self._send_cors_headers()
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "keep-alive")
            self.end_headers()

            q = HUB.subscribe()
            try:
                init_msg = f"event: state\ndata: {json.dumps(HUB.snapshot(), ensure_ascii=False)}\n\n".encode("utf-8")
                self.wfile.write(init_msg)
                self.wfile.flush()
                while True:
                    try:
                        chunk = q.get(timeout=15)
                        self.wfile.write(chunk)
                        self.wfile.flush()
                    except queue.Empty:
                        self.wfile.write(b": keepalive\n\n")
                        self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError, OSError):
                pass
            finally:
                HUB.unsubscribe(q)
            return

        # Serve static UI files
        rel = "index.html" if path in {"/", ""} else path.lstrip("/")
        file_path = (PUBLIC_DIR / rel).resolve()
        if not str(file_path).startswith(str(PUBLIC_DIR.resolve())) or not file_path.is_file():
            self._send_json({"ok": False, "error": "Not found"}, status=404)
            return

        data = file_path.read_bytes()
        mime = MIME_TYPES.get(file_path.suffix.lower(), "application/octet-stream")
        self.send_response(HTTPStatus.OK)
        self._send_cors_headers()
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path
        body = self._read_json_body()

        if path in {"/api/report", "/api/event", "/api/cat"}:
            if isinstance(body, dict) and (body.get("extVersion") or str(body.get("source") or "").startswith("chrome-")):
                HUB.touch_extension(str(body.get("extVersion") or ""))
            res = HUB.report_event(body)
            self._send_json(res)
            return

        if path == "/api/bind":
            if isinstance(body, dict) and body.get("extVersion"):
                HUB.touch_extension(str(body.get("extVersion") or ""))
            res = HUB.bind_chat(body)
            self._send_json(res, status=200 if res.get("ok") else 400)
            return

        if path == "/api/dispatch":
            res = HUB.queue_dispatch(body)
            self._send_json(res, status=200 if res.get("ok") else 400)
            return

        if path == "/api/dispatch/ack":
            res = HUB.ack_dispatch(body)
            self._send_json(res)
            return

        if path == "/api/cats":
            cats_list = body.get("cats") if isinstance(body, dict) else None
            res = HUB.sync_cats_from_ui(cats_list)
            self._send_json(res, status=200 if res.get("ok") else 400)
            return

        if path == "/api/config":
            res = HUB.update_config(body)
            self._send_json(res)
            return

        if path == "/api/update/apply":
            res = apply_online_update(HUB)
            self._send_json(res, status=200 if res.get("ok") else 500)
            return

        if path == "/api/custom-pet/upload":
            slot = str(body.get("slot") or "").strip() if isinstance(body, dict) else ""
            data_url = str(body.get("dataUrl") or "").strip() if isinstance(body, dict) else ""
            res = save_custom_pet_slot(slot, data_url)
            if res.get("ok"):
                HUB.broadcast("petUpdated", {"slots": list_custom_pet_slots()})
            self._send_json(res, status=200 if res.get("ok") else 400)
            return

        if path == "/api/custom-pet/reset":
            slot = str(body.get("slot") or "").strip() if isinstance(body, dict) else ""
            res = reset_custom_pet_slots(slot or None)
            HUB.broadcast("petUpdated", {"slots": list_custom_pet_slots()})
            self._send_json(res)
            return

        if path == "/api/shutdown":
            self._send_json({"ok": True, "message": "bye"})
            threading.Thread(target=lambda: (time.sleep(0.3), os._exit(0)), daemon=True).start()
            return

        if path == "/api/test":
            scene = body.get("scene") or "gemini_working"
            presets = {
                "gemini_working": {
                    "cat": "cat-ailearn",
                    "status": "working",
                    "platform": "Gemini",
                    "source": "test-panel",
                    "stage": "节点 1/3 · AI 架构资料深挖",
                    "progress": "1/3",
                    "title": "AI Agent 副屏架构对比",
                    "detail": "正在对比 WKWebView 桌面壁纸层与本地 SSE 状态中枢的内存占用与唤醒延迟。",
                },
                "doubao_waiting": {
                    "cat": "cat-ailearn",
                    "status": "waiting",
                    "platform": "豆包工作",
                    "source": "test-panel",
                    "stage": "节点 2/4 · 确认需补充的 4 个信息缺口",
                    "progress": "2/4",
                    "title": "AI 行业研究项目",
                    "msg": "喵~ 上一轮资料扫描完啦，发现 4 个缺口等你挑要补哪几个 🐾",
                    "prev_result": "上一轮（节点 1/4）已完成 18 份行业研报去重与框架搭建，核心结论与时间线已归档完毕。",
                    "detail": "整理完现有资料后，发现以下 4 处信息缺口需要你决定优先补全哪些（可直接点下面条目复制回复）：",
                    "choices": [
                        "缺口 1：竞品 2026 年最新订阅定价与免费额度对比",
                        "缺口 2：中腰部团队真实付费转化率与留存数据",
                        "缺口 3：macOS 桌面端插件生态的合规与分发路径",
                        "缺口 4：头部创作者日常多 Agent 协作的真实案例拆解",
                    ],
                },
                "doubao_knowledge": {
                    "cat": "cat-knowledge",
                    "status": "done",
                    "platform": "豆包工作",
                    "source": "test-panel",
                    "stage": "节点 3/3 · 知识库归档完成",
                    "progress": "3/3",
                    "title": "本周情报归档",
                    "prev_result": "已自动提取 12 条核心要点，建立双向标签索引并写入本周知识库目录。",
                    "detail": "本轮共归档 12 篇情报，新增 3 个主题标签（#Agent副屏 #MCP协议 #自动化工作流），无重复条目。",
                },
                "all_nap": None,
            }
            if scene == "all_nap":
                for c in HUB.snapshot()["cats"]:
                    HUB.report_event(
                        {
                            "cat": c["id"],
                            "status": "idle",
                            "source": "test-panel",
                        }
                    )
                self._send_json({"ok": True, "scene": "all_nap"})
                return
            if scene == "doubao_waiting":
                # Seed Node 1 (completed previous round) right before Node 2 (waiting for 4 gaps)
                HUB.report_event(
                    {
                        "cat": "cat-ailearn",
                        "status": "done",
                        "platform": "豆包工作",
                        "source": "test-panel",
                        "stage": "节点 1/4 · 初始资料扫描与去重",
                        "progress": "1/4",
                        "msg": "节点 1 完成咯：已梳理 18 份资料并搭好初稿框架 ✨",
                        "detail": "已完成 18 份行业研报与网页摘录的去重整理，输出 3 章结构大纲，并标注出 4 处待补充缺口。",
                    }
                )
            payload = presets.get(scene, presets["gemini_working"])
            self._send_json(HUB.report_event(payload))
            return

        self._send_json({"ok": False, "error": f"Unknown endpoint {path}"}, status=404)


def main() -> None:
    parser = argparse.ArgumentParser(description="猫猫湖畔工作室本地状态服务")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=int(HUB.config.get("port", 8765)))
    args = parser.parse_args()

    start_background_workers()
    server = ThreadingHTTPServer((args.host, args.port), Handler)
    print(
        f"\n🐾 {HUB.config.get('studio_name', '昭言的猫猫兵团')} 已启动！\n"
        f"   副屏地址: http://{args.host}:{args.port}\n"
        f"   上报接口: POST http://{args.host}:{args.port}/api/report\n"
        f"   按 Ctrl+C 停止服务\n",
        flush=True,
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n👋 猫猫们收工啦，明天见~")
        server.server_close()


if __name__ == "__main__":
    main()
