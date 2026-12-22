#!/usr/bin/env python3
"""
昭言的猫猫兵团 · Antigravity Lifecycle Hook Reporter
将本机 Antigravity (App / IDE / agy CLI) 的实时状态与工作节点同步到指定小猫（默认：小画家）。
"""

import json
import os
import sys
import urllib.request

HUB_URL = os.environ.get("CAT_OFFICE_URL", "http://127.0.0.1:18421").rstrip("/")
CAT_NAME = os.environ.get("CAT_OFFICE_CAT", "小画家").strip() or "小画家"

TOOL_LABELS = {
    "run_command": "执行终端命令",
    "replace_file_content": "修改代码文件",
    "multi_replace_file_content": "批量修改代码",
    "write_to_file": "编写新文件",
    "view_file": "阅读代码文件",
    "view_file_outline": "查看代码结构",
    "view_code_item": "查看函数定义",
    "grep_search": "搜索代码内容",
    "find_by_name": "查找项目文件",
    "list_dir": "浏览项目目录",
    "google_search": "联网查阅资料",
    "browse": "抓取网页内容",
    "generate_image": "AI 绘制图像",
    "invoke_subagent": "派遣分身协作",
    "ask_question": "等待主人拍板",
}


def post_report(payload: dict) -> None:
    try:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(
            f"{HUB_URL}/api/report",
            data=data,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=1.5):
            pass
    except Exception:
        pass


def build_payload(event: dict) -> dict | None:
    ev_name = str(event.get("hookEventName") or "").strip()
    user_input = str(event.get("lastUserInput") or "").strip()
    short_prompt = user_input.replace("\n", " ")[:60]
    cwd = str(event.get("cwd") or "").strip()
    proj = os.path.basename(cwd.rstrip("/")) if cwd else ""
    title = f"Antigravity · {proj}" if proj else "Antigravity"

    base = {
        "cat": CAT_NAME,
        "platform": "Antigravity",
        "source": "antigravity-hook",
        "title": title,
        "prompt": short_prompt,
    }

    if ev_name == "SessionStart":
        return {
            **base,
            "status": "working",
            "stage": "启动 Antigravity 会话",
            "msg": f"喵～已连上 Antigravity{f'（{proj}）' if proj else ''}，随时听候差遣！",
        }

    if ev_name == "PreInvocation":
        return {
            **base,
            "status": "working",
            "stage": "思考规划中",
            "msg": f"喵～正在认真思考：{short_prompt}" if short_prompt else "喵～Antigravity 正在思考下一步方案…",
        }

    if ev_name == "PreToolUse":
        tc = event.get("toolCall") if isinstance(event.get("toolCall"), dict) else {}
        tool_name = str(tc.get("name") or "").strip()
        args = tc.get("args") if isinstance(tc.get("args"), dict) else {}

        if tool_name == "ask_question":
            questions = args.get("questions") if isinstance(args.get("questions"), list) else []
            first_q = questions[0] if questions and isinstance(questions[0], dict) else {}
            q_text = str(first_q.get("question") or "Antigravity 有个问题等你拍板～").strip()
            raw_opts = first_q.get("options") if isinstance(first_q.get("options"), list) else []
            choices = [str(o).strip() for o in raw_opts if str(o).strip()][:8]
            return {
                **base,
                "status": "waiting",
                "stage": "等待主人确认",
                "msg": f"🙋 喵～主人快来看：{q_text[:72]}",
                "detail": q_text,
                "choices": choices,
            }

        action = str(args.get("toolSummary") or args.get("toolAction") or TOOL_LABELS.get(tool_name) or tool_name or "执行工具").strip()
        detail_hint = ""
        if tool_name == "run_command" and args.get("CommandLine"):
            detail_hint = f"运行命令：{str(args['CommandLine'])[:120]}"
        elif args.get("TargetFile") or args.get("AbsolutePath"):
            fp = str(args.get("TargetFile") or args.get("AbsolutePath"))
            detail_hint = f"文件：{os.path.basename(fp)}"

        return {
            **base,
            "status": "working",
            "stage": action[:50],
            "msg": f"🐾 正在{action[:42]}…",
            "detail": detail_hint,
        }

    if ev_name == "Stop":
        return {
            **base,
            "status": "done",
            "stage": "本轮任务完成",
            "msg": f"✨ 喵～这轮搞定收工啦！{f'（{short_prompt[:28]}）' if short_prompt else ''}",
            "detail": f"Antigravity 已完成本轮处理：{user_input[:200]}" if user_input else "Antigravity 已完成本轮处理。",
        }

    return None


def main() -> None:
    try:
        raw = sys.stdin.read()
        event = json.loads(raw) if raw.strip() else {}
        if isinstance(event, dict):
            payload = build_payload(event)
            if payload:
                post_report(payload)
    except Exception:
        pass
    # Always return valid empty JSON so we never block Antigravity execution
    sys.stdout.write("{}\n")
    sys.stdout.flush()


if __name__ == "__main__":
    main()
