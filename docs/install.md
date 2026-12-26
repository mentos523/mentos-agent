# 安装

## 前置

1. **本地模型**：llama.cpp 起一个 OpenAI 兼容服务（默认 `http://127.0.0.1:8080`），模型需支持工具调用（tool calling）。
2. **Open WebUI**：Docker 或 pip 安装均可，默认 `http://127.0.0.1:4000`，建好管理员账号。mentos 界面复用它的登录态（同域反代时从 localStorage 取令牌，守护进程回 Open WebUI 校验管理员身份）。
3. **Docker**：沙箱容器用。

## 安装 mentos

```bash
git clone https://github.com/mentos523/mentos-agent.git
cd mentos-agent
./install.sh
```

脚本会：把守护进程与 3D 预览页（`3d-viewer.html` + 本地 three.js 资产 `3d-assets/`，不走 CDN）装到 `~/mentos/`、记忆模板装到 `~/mentos-home/`（已存在不覆盖）、建沙箱容器与模型目录 `~/mentos-sandbox/workspace/models/`、装 systemd 用户服务并启动。让 mentos 做 3D 模型时产物放 `workspace/models/<名字>/`（glb/stl/obj），对话页「预览模型」即可打开；目录可用环境变量 `MENTOS_MODELS_DIR` 改。

## 反代界面（可选，推荐）

守护进程监听 `127.0.0.1:8790`，界面在 `/mentos-app/`。用 Caddy/nginx 把它和 Open WebUI 放在同一域名下，例如 Open WebUI 在 `/`、mentos 在 `/mentos-app/`，这样登录态共享。根路径打开的是 Open WebUI（备用），建议在 Open WebUI 管理设置里加一条不可关闭的横幅（Banners），内容写可点链接 `[进入 mentos 界面](/mentos-app/)`，PC 打开根路径一眼就能点进去；mentos 模型描述里也写明 `/mentos-app/`。只在本机用也可以直接开 `http://127.0.0.1:8790/mentos-app/`，用 `~/mentos/token` 里的令牌登录。

## 第一次使用

1. 打开界面，确认右上角显示「已连接」。
2. 在主聊天里派一个小任务，看任务卡和轨迹。
3. 需要账号密码时它会弹保险柜录入卡；也可以在连接器页手动添加服务。
4. 长期盯梢的活直接告诉它，它会自己写值守脚本并注册常驻。
