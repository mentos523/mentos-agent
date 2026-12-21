# 配置（环境变量）

| 变量 | 默认 | 说明 |
|---|---|---|
| `MENTOS_PORT` | `8790` | 守护进程端口 |
| `MENTOS_BIND_HOSTS` | `127.0.0.1,172.17.0.1,172.21.0.1` | 监听地址（逗号分隔，含 Docker 网关方便 Open WebUI 容器调用） |
| `MENTOS_LLAMA_BASE` | `http://127.0.0.1:8080` | 本地模型 OpenAI 兼容接口 |
| `MENTOS_WEBUI_BASE` | `http://127.0.0.1:4000` | Open WebUI 地址（登录校验） |
| `MENTOS_HOME_DIR` | `~/mentos` | 数据目录（任务库、保险柜、令牌） |
| `MENTOS_MEMORY_HOME` | `~/mentos-home` | 记忆文件目录 |
| `MENTOS_WATCHERS_DIR` | `~/mentos-sandbox/workspace/watchers` | 值守脚本目录 |
| `MENTOS_STUCK_SEC` | `300` | 任务无活动超过此秒数标疑似卡住 |

连接器在界面里添加，或直接编辑 `~/mentos/connectors.json`，格式见 [connectors.example.json](connectors.example.json)。凭据不要写进连接器配置，只引用保险柜条目名。
