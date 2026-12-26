#!/usr/bin/env bash
# mentos 安装：守护进程 + 记忆模板 + 沙箱 + systemd 用户服务
set -euo pipefail
cd "$(dirname "$0")"

mkdir -p ~/mentos ~/mentos-home ~/mentos-sandbox/workspace/watchers
cp mentos_daemon.py ~/mentos/
cp 3d-viewer.html ~/mentos/
mkdir -p ~/mentos/3d-assets ~/mentos-sandbox/workspace/models
cp 3d-assets/*.js ~/mentos/3d-assets/
for f in mentos-home-template/*.md; do
  base="$(basename "$f")"
  [ -f ~/mentos-home/"$base" ] || cp "$f" ~/mentos-home/
done
cp -r sandbox ~/mentos/
chmod +x ~/mentos/sandbox/sandbox-up.sh || true

if command -v docker >/dev/null 2>&1; then
  ~/mentos/sandbox/sandbox-up.sh || echo "沙箱启动失败，检查 Docker 后重跑 ~/mentos/sandbox/sandbox-up.sh"
else
  echo "未找到 Docker：沙箱未建，装好 Docker 后运行 ~/mentos/sandbox/sandbox-up.sh"
fi

mkdir -p ~/.config/systemd/user
cp mentos.service ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now mentos.service
sleep 2
curl -s http://127.0.0.1:8790/health || true
echo
echo "完成。界面：http://127.0.0.1:8790/mentos-app/（或经反代与 Open WebUI 同域）；3D 预览在对话页「预览模型」，模型放 ~/mentos-sandbox/workspace/models/<名字>/"
echo "令牌在 ~/mentos/token；本地模型默认 http://127.0.0.1:8080，Open WebUI 默认 http://127.0.0.1:4000"
