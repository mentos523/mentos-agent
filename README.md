# mentos

一个跑在自己机器上的个人 AI 助理。

说人话：云端 agent 能做的事——接任务、自己写脚本、盯着事情有变化就处理、记住你的习惯、保管账号密码——mentos 用你本地的大模型在本地做，数据不出你的机器。你在网页界面里给它派活，看它一步步在干什么，干完了给你结果和证据；需要长期盯的事情，它自己写轮询脚本常驻值守。

## 它能做什么

- **派活**：主聊天和多个旁聊，每个旁聊是独立的任务窗口；任务有状态、步数、轨迹，卡住了会标红，可以取消、重试、继续。
- **自己动手**：它有自己的沙箱 shell，能联网查找、自己装包、写脚本运行；沙箱只用来控制占用大小和内存。
- **值守**：长期盯梢的活它自己写常驻脚本，崩了自动重启，有心跳和日志，界面上能看到每个值守的最近运行情况。
- **记忆**：身份、性格、你的偏好、长期记忆都是本地 Markdown 文件，每轮自动带上。
- **保险柜**：账号、密码、API key 在界面里弹出安全录入卡填写，加密存本地，不进对话、不进日志；脚本按名字引用。
- **连接器**：把你常用的服务接进来，它能自己添加、检测状态；缺凭据时自动弹保险柜向你要，不会空转猜密码。
- **不空转**：重复出错会强制换方法，再不行停下汇报卡点；每个任务有预算，留出收口份额，终局必须给结论。
- **同意机制**：默认直接执行；你也可以改成破坏性动作先弹窗同意，并选择保持同意一段时间。
- **3D 建模预览**：让它做模型（齿轮、支架、外壳这类），产物放沙箱 `workspace/models/<名字>/`，对话页常驻「预览模型」入口进可操控 3D 页：拖动旋转、缩放平移，侧边栏调灯光/材质/线框，风格预设（棚拍、卡通、动漫、黏土、电商白底等）与时段一键切换，可导入 glb/stl/obj、下载模型文件、导出当前视图 PNG。three.js 资产本地 vendored，不走 CDN。
- **Markdown 全面渲染**：对话汇总、你的气泡、任务卡、审批、轨迹、错误与值守描述都按 Markdown 渲染——标题、表格（对齐+横滚）、嵌套/任务列表、引用、围栏代码块（语言标签）、链接与图片；自写安全渲染器先转义防 XSS，链接只放行 http/https/mailto。日志与证据原文保持纯文本。

## 依赖

- **Open WebUI**（界面与登录依赖）：mentos 界面复用 Open WebUI 的管理员登录，Open WebUI 本身也可作为备用聊天入口。
- **llama.cpp**（或任何 OpenAI 兼容接口）：本地大模型推理，默认 `http://127.0.0.1:8080`。
- **Docker**：沙箱容器，限制内存和 CPU。
- Python 3.11+（守护进程只用标准库，无第三方依赖）。

## 快速开始

见 [docs/install.md](docs/install.md)。大意：

```bash
git clone https://github.com/mentos523/mentos-agent.git
cd mentos-agent
./install.sh          # 装守护进程、沙箱、systemd 用户服务
# 先起 Open WebUI 和 llama.cpp，再打开 mentos 界面
```

配置全走环境变量，见 [docs/config.md](docs/config.md)；连接器示例见 [docs/connectors.example.json](docs/connectors.example.json)。

## 界面

对话与任务轨迹：

![对话](screenshots/chat.png)

侧边栏（主聊 / 旁聊 / 选项卡）：

![侧边栏](screenshots/sidebar.png)

值守列表：

![值守](screenshots/watchers.png)

审批与设置：

![审批](screenshots/approvals.png)
![设置](screenshots/settings.png)

3D 预览风格预设（同一模型：棚拍 / 卡通 / 动漫 / 黏土 / 电商白底）：

![3D 棚拍](screenshots/3d-studio.png)
![3D 卡通](screenshots/3d-toon.png)
![3D 动漫](screenshots/3d-anime.png)
![3D 黏土](screenshots/3d-clay.png)
![3D 电商白底](screenshots/3d-ecommerce.png)

Markdown 渲染（手机宽度，表格横滚不溢出）：

![Markdown](screenshots/markdown-390.png)

## 提示词

系统提示词和派活模板在 [prompts/](prompts/)，记忆文件模板在 [mentos-home-template/](mentos-home-template/)，改成你自己的即可。

## 版本

语义化版本迭代，见 [CHANGELOG.md](CHANGELOG.md)。

## 打赏

如果这个项目对你有帮助，欢迎请作者喝杯咖啡。

微信：

![微信收款码](docs/donate-wechat.png)

支付宝：

![支付宝收款码](docs/donate-alipay.jpg)
