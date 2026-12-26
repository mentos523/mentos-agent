#!/usr/bin/env python3
"""Clean-clone smoke check: links, de-identification scan, daemon boot.

Runs in CI on every push/tag. No real model needed: a tiny mock stands in
for the local OpenAI-compatible endpoint (/health, /slots).
"""
import json
import os
import re
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
FAILURES = []


def check(name, ok, detail=""):
    print(f"{'PASS' if ok else 'FAIL'}  {name}" + (f"  {detail}" if detail else ""))
    if not ok:
        FAILURES.append(name)


# --- 1. README key links / files exist -------------------------------------
REQUIRED = [
    "docs/install.md", "docs/config.md", "docs/connectors.example.json",
    "screenshots/chat.png", "screenshots/sidebar.png",
    "screenshots/watchers.png", "screenshots/approvals.png",
    "screenshots/settings.png",
    "prompts/system-prompt.md", "prompts/dispatch-template.md",
    "mentos-home-template/IDENTITY.md", "mentos-home-template/SOUL.md",
    "mentos-home-template/USER.md", "mentos-home-template/MEMORY.md",
    "mentos-home-template/AGENTS.md",
    "CHANGELOG.md", "docs/donate-wechat.png", "docs/donate-alipay.jpg",
    "install.sh", "mentos_daemon.py", "3d-viewer.html",
    "3d-assets/three.module.js", "3d-assets/OrbitControls.js",
    "3d-assets/GLTFLoader.js", "3d-assets/STLLoader.js",
    "3d-assets/OBJLoader.js", "3d-assets/BufferGeometryUtils.js",
    "screenshots/3d-studio.png", "screenshots/3d-toon.png",
    "screenshots/3d-anime.png", "screenshots/3d-clay.png",
    "screenshots/3d-ecommerce.png", "screenshots/markdown-390.png",
]
readme = (ROOT / "README.md").read_text(encoding="utf-8")
for rel in REQUIRED:
    check(f"exists {rel}", (ROOT / rel).is_file() and (ROOT / rel).stat().st_size > 0)
for rel in ["docs/install.md", "docs/config.md", "docs/connectors.example.json",
            "screenshots/chat.png", "screenshots/3d-studio.png",
            "screenshots/markdown-390.png", "CHANGELOG.md",
            "docs/donate-wechat.png", "docs/donate-alipay.jpg"]:
    check(f"README links {rel}", rel in readme)

# --- 2. de-identification scan (text files, this script excluded) ----------
# Banned tokens are split so this file never matches itself.
BANNED = ["edu" + "-yes", "10.16" + ".163.", "rob" + "bin",
          "双" + "色球", "论坛" + "助教", "Ai" + "-EDU"]
BANNED_WORD = ["b" + "br"]
TEXT_EXT = {".py", ".md", ".sh", ".json", ".yml", ".yaml", ".toml", ".txt",
            ".service", ".html", ".js", ".css", ""}
hits = []
for p in ROOT.rglob("*"):
    if not p.is_file() or ".git" in p.parts or p == Path(__file__).resolve():
        continue
    if p.suffix.lower() not in TEXT_EXT:
        continue
    try:
        text = p.read_text(encoding="utf-8", errors="strict")
    except (UnicodeDecodeError, OSError):
        continue
    for tok in BANNED:
        if tok.lower() in text.lower():
            hits.append(f"{p.relative_to(ROOT)}: {tok!r}")
    for tok in BANNED_WORD:
        if re.search(rf"\b{re.escape(tok)}\b", text, re.I):
            hits.append(f"{p.relative_to(ROOT)}: word {tok!r}")
check("de-identification scan zero hits", not hits, "; ".join(hits))

# --- 3. daemon boots clean, /health + tools + app shell --------------------
EXPECTED_TOOLS = {
    "service_status", "system_resources", "list_files", "read_file",
    "http_check", "memos_read", "forum_read", "sandbox_shell",
    "docker_status", "log_tail", "memory_search", "task_status",
    "host_shell", "vault", "connector",
}


class MockModel(BaseHTTPRequestHandler):
    def do_GET(self):
        body = b"[]" if self.path == "/slots" else b'{"status":"ok"}'
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *a):
        pass


def get(url, timeout=5):
    with urllib.request.urlopen(url, timeout=timeout) as r:
        return r.status, r.read().decode("utf-8", "replace")


mock = HTTPServer(("127.0.0.1", 0), MockModel)
threading.Thread(target=mock.serve_forever, daemon=True).start()
mock_base = f"http://127.0.0.1:{mock.server_address[1]}"

with tempfile.TemporaryDirectory() as td:
    td = Path(td)
    env = {
        **os.environ,
        "MENTOS_PORT": "18790",
        "MENTOS_BIND_HOSTS": "127.0.0.1",
        "MENTOS_HOME_DIR": str(td / "mentos"),
        "MENTOS_MEMORY_HOME": str(ROOT / "mentos-home-template"),
        "MENTOS_WATCHERS_DIR": str(td / "watchers"),
        "MENTOS_CREDENTIALS_DIR": str(td / "credentials"),
        "MENTOS_SANDBOX_WORKSPACE": str(td / "workspace"),
        "MENTOS_LLAMA_BASE": mock_base,
        "MENTOS_WEBUI_BASE": mock_base,
    }
    proc = subprocess.Popen(
        [sys.executable, str(ROOT / "mentos_daemon.py")],
        env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    try:
        health = None
        for _ in range(60):
            if proc.poll() is not None:
                break
            try:
                code, body = get("http://127.0.0.1:18790/health", timeout=2)
                if code == 200:
                    health = json.loads(body)
                    break
            except Exception:
                time.sleep(0.5)
        check("daemon /health 200", health is not None and health.get("status") == "ok")
        tools = set(health.get("tools", [])) if health else set()
        check("tools complete", EXPECTED_TOOLS <= tools,
              f"{len(tools)} tools, missing={sorted(EXPECTED_TOOLS - tools)}")
        try:
            code, html = get("http://127.0.0.1:18790/mentos-app/")
            check("/mentos-app/ 200", code == 200 and "mentos" in html.lower(),
                  f"{len(html)} bytes")
        except Exception as e:
            check("/mentos-app/ 200", False, str(e))
    finally:
        proc.terminate()
        try:
            out, _ = proc.communicate(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            out, _ = proc.communicate()
        if FAILURES:
            print("--- daemon output tail ---")
            print("\n".join(out.splitlines()[-20:]))

print()
if FAILURES:
    print(f"SMOKE FAILED: {FAILURES}")
    sys.exit(1)
print("SMOKE OK")
