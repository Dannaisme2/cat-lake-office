#!/usr/bin/env bash
# 昭言的猫猫兵团 · 一键把本机 Antigravity 接入指定小猫（默认：小画家）
set -e

REPO="Dannaisme2/cat-lake-office"
CAT_NAME="${1:-小画家}"
CFG_DIR="$HOME/.gemini/config"
HOOK_SCRIPT="$CFG_DIR/cat_office_hook.py"
HOOKS_JSON="$CFG_DIR/hooks.json"

mkdir -p "$CFG_DIR"

echo "🐱 正在下载 Antigravity 猫猫汇报钩子脚本..."
curl -fsSL "https://raw.githubusercontent.com/${REPO}/main/antigravity_hook.py" -o "$HOOK_SCRIPT"
chmod +x "$HOOK_SCRIPT"

echo "🔧 正在写入 ~/.gemini/config/hooks.json（绑定目标小猫：${CAT_NAME}）..."
python3 - "$HOOKS_JSON" "$HOOK_SCRIPT" "$CAT_NAME" << 'PYEOF'
import json, os, sys

hooks_path, script_path, cat_name = sys.argv[1], sys.argv[2], sys.argv[3]
data = {}
if os.path.exists(hooks_path):
    try:
        with open(hooks_path, "r", encoding="utf-8") as f:
            loaded = json.load(f)
            if isinstance(loaded, dict):
                data = loaded
    except Exception:
        pass

cmd = f'CAT_OFFICE_CAT="{cat_name}" python3 "{script_path}"'
handler = {"type": "command", "command": cmd, "timeout": 5}

data["cat-lake-office"] = {
    "enabled": True,
    "SessionStart": [handler],
    "PreInvocation": [handler],
    "PreToolUse": [
        {
            "matcher": "*",
            "hooks": [handler],
        }
    ],
    "Stop": [handler],
}

with open(hooks_path, "w", encoding="utf-8") as f:
    json.dump(data, f, ensure_ascii=False, indent=2)
    f.write("\n")
print(f"✅ 已配置 {hooks_path} -> 绑定小猫：{cat_name}")
PYEOF

echo "📡 正在向「${CAT_NAME}」发送连通性测试..."
curl -sS -X POST "http://127.0.0.1:18421/api/report" \
  -H "Content-Type: application/json" \
  -d "{\"cat\":\"${CAT_NAME}\",\"platform\":\"Antigravity\",\"source\":\"antigravity-hook\",\"status\":\"done\",\"stage\":\"Antigravity 接入成功\",\"msg\":\"🎉 喵～Antigravity 已成功绑定到「${CAT_NAME}」啦！\"}" \
  >/dev/null 2>&1 && echo "🎉 测试成功！快看副屏上的「${CAT_NAME}」是不是亮起来了～" \
  || echo "ℹ️ 钩子已安装完成（当前未检测到本地猫猫兵团在运行，打开 App 后即可自动同步）。"
