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
