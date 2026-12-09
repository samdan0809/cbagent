# cbagents — CodeBuddy Agents Web 命令行客户端

用 Go 标准库实现的命令行工具（零第三方依赖），通过 WebSocket 连接本机
CodeBuddy 的 Agents Web 网关，让你在命令行/管道里直接调用本机 CodeBuddy 的 AI，
并提供一个 OpenAI 兼容的本地 API 服务。

## 工作原理（简述）

- 通过本机回环地址的 WebSocket 与 Agents Web 网关保持长连接；
- 在这条连接上完成一次性的配对授权（首次使用 `cbagents pair`，令牌保存在当前
  目录 `cbagents.json`）；
- 之后按请求-响应的方式发送提问、按事件流的方式接收 AI 的增量回答；
- **默认使用问答模式（ask）**：CodeBuddy 仅作为纯 LLM 回答问题，不会执行命令、
  修改文件（如需让它真正干活，用 `-mode craft` 显式开启完整 Agent 模式）；
- 连接异常（网关未启动、令牌过期等）时按内置策略自动恢复或给出明确提示。

## 使用（已实测通过）

```
1. 在 CodeBuddy 设置里打开 Agents Web 开关
2. cbagents pair       # 无参数自动配对：直接读 CodeBuddy 的 agents-web.json 状态文件拿令牌
   （也可 cbagents pair <链接或64位hex> 手动传令牌；clientToken 存当前目录 cbagents.json）
3. cbagents methods                       # 查看服务端实际暴露的方法/事件清单
4. cbagents sessions                      # 列出会话
5. cbagents ask "帮我写一个二分查找"       # 新会话提问，AI 回答流式打到 stdout（默认 ask 只回答模式）
   cbagents models                        # 列出可用模型（id/名称/积分倍率/当前默认）
   cbagents ask -model glm-5.3-flash "问题" # 指定模型
   cbagents ask -mode craft "问题"        # 切换为完整 Agent 模式（可执行命令/改文件，谨慎使用）
   cbagents ask -q -rm "问题"             # 静默模式：只输出最终答案，答完自动删除会话（适合管道/脚本高频调用）
   cbagents ask -cid <会话id> -model deepseek-v4.1-flash "继续"   # 追问时也可切换模型
   echo "问题" | cbagents ask             # 管道输入（注意编码，见下）
   cbagents sessions                      # 列出会话（含 id）
   cbagents rm <id> [ids...]              # 批量删除会话
   cbagents raw                           # 交互式原始帧调试
```

## 服务模式（OpenAI 兼容 API，已实测）

```
cbagents serve                             # 默认 :18080（监听所有网卡，含局域网访问）
cbagents serve -listen 127.0.0.1:18080     # 仅本机可用
cbagents serve -key my-secret              # 对外暴露时务必加 -key（Bearer 鉴权）；
                                           #   不加 -key 监听非回环地址会打印安全警告
```

端点：

- `POST /v1/chat/completions` — 完整 OpenAI 格式，支持 `stream:true`（SSE 流式）
  和非流式 JSON。messages 历史会被拼成一次新会话（无状态）。
- `GET /v1/models` — 返回可用模型列表。
- `GET /healthz` — 健康检查。
- **模型选择**：OpenAI `model` 字段直接填 CodeBuddy 的模型 id（见 `cbagents models`）；
  填 `codebuddy-agents` 或留空则用当前默认模型。
- **只回答模式**：serve 默认以 `ask` 模式建会话，CodeBuddy 仅作为纯 LLM 回答，
  不执行命令、不修改文件；如需完整 Agent 行为，启动时加 `-mode craft`。

接入示例：

```
curl -s -X POST http://127.0.0.1:18080/v1/chat/completions \
  -H "Content-Type: application/json" \
  -d '{"model":"codebuddy-agents","stream":true,"messages":[{"role":"user","content":"你好"}]}'
```

行为细节：

- 每个请求 = 一个新的 CodeBuddy 会话，答完默认自动删除（`-rm=false` 可保留），
  所以服务列表不会堆积。
- 多轮对话由客户端在 `messages` 里携带历史实现（标准 OpenAI 用法）。
- 每个请求独占一条到 Agents Web 的 WebSocket，可并发，但注意本机 AI 的配额。

## 注意

- clientToken 等于本机 Agents 的完全控制权，配置文件勿外传。配置保存在
  **当前目录 `cbagents.json`**（便携，拷贝目录即迁移）；旧位置仍作回退读取。
- **跨平台路径**（CodeBuddy 数据目录，按 VSCode 系惯例）：
  Windows `%APPDATA%\CodeBuddy CN\`、macOS `~/Library/Application Support/CodeBuddy CN/`、
  Linux `~/.config/CodeBuddy CN/`（均先探 CN 版再探国际版 `CodeBuddy\`，
  尊重 `XDG_CONFIG_HOME`）。CLI 已按 `runtime.GOOS` 自动适配。
- **连接失败自动恢复**（ask/serve/sessions 等所有命令）：
  - 令牌失效 → 自动重配对并重试；
  - 网关连接拒绝（CodeBuddy 没开或 Agents Web 被关）→ 若配置里开关是关的，
    交互终端会询问授权（`cbagents pair -enable` 可免询问）后自动开启并重试；
  - 配置已开启但网关仍不可达（CodeBuddy 进程没跑）→ **提示用户启动 CodeBuddy，
    绝不会自动拉起 IDE 进程**。
- PowerShell 管道给外部程序默认用 OEM 编码，中文会变问号。管道用法请先：
  `chcp 65001` + `$OutputEncoding=[Console]::InputEncoding=[Text.Encoding]::UTF8`，
  或者干脆用参数传 prompt / 改用 cmd 管道。

本工具仅供个人在本机使用，请勿做商业用途，请遵守 CodeBuddy 的用户协议。
