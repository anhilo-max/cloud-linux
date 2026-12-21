# cloud-linux

按需用 GitHub Actions 拉起 **3 台可分别启动**的 Linux 机器（Ubuntu），自动通过 **Cloudflare Mesh**（原 WARP Connector）加入私有组网，并支持 SSH 公钥登录。

- 3 个独立 workflow：`start-linux-1` / `start-linux-2` / `start-linux-3`（每次 Start 只启动其中 1 台，分 3 次启动）
- 每台机器对应一个预先创建好的固定 Mesh 节点（`gh-linux-1` / `gh-linux-2` / `gh-linux-3`）
- 注册状态（`/var/lib/cloudflare-warp`）通过 Actions Cache 按 runner 持久化，每次启动沿用同一注册身份，**Mesh IP 固定不变**
- 单机最长运行约 6 小时（GitHub Actions 单 job 上限 360 分钟，保持 355 分钟后自动保存状态并断开）
- 触发方式：`workflow_dispatch`（无参数，手动或由门户按钮调用）
- 每次启动会自动在机器上运行 `ai-task-worker/worker_node.py`（端口 `8001`，只经 Cloudflare Mesh 可达），并向 `cf-master` Worker 的 Durable Object 网关发送心跳。节点无需自建 gateway；Gateway 调度逻辑在 Cloudflare Worker 内，通过 Workers VPC binding 访问 Mesh
- 每次启动还会下载并校验 `cyber-harness v1.0.0-rc9` 的 `cyber-scan` 单二进制（包内文件名为 `aiscan`），注册 `agent_exec` 任务：Worker 把 prompt 分发给 `aiscan agent --output-format=json`，由节点侧模型自主写/跑代码并回传结果

## 工作方式

1. 触发对应 runner 的 workflow（例如 `start-linux-1`），只启动 1 个 job
2. runner 执行：
   - 从 Actions Cache 恢复该 runner 的 Mesh 注册状态（首次没有状态则用节点 token 注册）
   - 写入 `SSH_PUBLIC_KEY` 到 `runner` 用户的 `authorized_keys`，启动 sshd（仅密钥登录）
   - 安装 `cloudflare-mesh` 并连接，输出固定 Mesh IP（`100.96.0.0/12`）
   - 在 Job Summary 输出 Mesh IP 与 `ssh runner@<Mesh IP>` 命令
   - 安装 Python 依赖并启动 `ai-task-worker` FastAPI 节点；它向 Worker 注册为 `gh-linux-<n>`，在 `:8001` 接收 `/execute`
   - 安装 `cyber-harness v1.0.0-rc9` 到 `~/ai-task-worker/bin/aiscan`（SHA-256 校验）；节点同时声明 `cyber` 能力标签
   - 保持运行约 6 小时或直到被取消
   - 结束时断开连接、备份注册状态到 Actions Cache；不删除 Mesh 节点

节点执行 `echo`、`text_summarize`、`llm_remote`、`sandbox_exec`、`agent_exec` 五类任务，
不含 GPU 任务。`sandbox_exec` 不设命令名白名单，`argv` 直接执行（仍是进程/资源隔离，不是
恶意多租户安全容器）。

`agent_exec` 使用 cyber-harness 的模型配置：workflow 将仓库 secret `CYBER_API_KEY` 设为
`CYBER_API_KEY`，并固定 `CYBER_BASE_URL=https://ai.wof.de5.net/v1`、`CYBER_MODEL=auto`、
`CYBER_PROVIDER=openai`。模型调用发生在节点上；`agent_exec` 默认 1800 秒、最长 3600 秒，
节点进程池硬超时为 3660 秒；节点会在启动约 4h45m 后 drain（停止接新任务，在途任务继续，
最晚约 70 分钟后 runner 结束）。节点关闭 `RLIMIT_AS`
（cyber-harness 的 Go/WASM RE2 需要 4 GiB 虚拟地址空间），
仍保留超时、CPU 与文件大小限制。cyber-harness 可使用 shell/file 工具，属于受信任的个人
Agent，不是多租户安全沙箱。

提交任务时可选带 `session_id`（根 session handle）。同一 `session_id` 的任务会被 Gateway
粘到同一节点；`sandbox_exec` / `agent_exec` 在节点 `<work_dir>/<node>/sessions/<hash>/`
复用同一工作目录（`cwd` 和 `HOME`），因此同一 session 的文件、依赖与 `.cyber` 状态可跨任务
保留。无 `session_id` 的任务仍使用每任务一次性目录并结束后清理；session 目录默认 24 小时
过期，节点重启时清理过期目录。`agent_session_id` 仅作为子 agent 追踪字段，不参与调度。

## 使用

在 Actions 页面分别点击 `start-linux-1` / `start-linux-2` / `start-linux-3` 的 **Run workflow**，或手动：

```bash
gh workflow run linux-1.yml -R anhilo-max/cloud-linux
gh workflow run linux-2.yml -R anhilo-max/cloud-linux
gh workflow run linux-3.yml -R anhilo-max/cloud-linux
```

运行后在 Actions 页面的 Job Summary 查看：

```
ssh runner@<固定 Mesh IP>
```

AI 任务节点的健康状态、队列和最近任务可在 WOF SSO 门户的 **Workers 连接** 卡片
（`https://workers.wof.de5.net/`，受 Cloudflare Access 保护）查看。节点的任务 API
仍为 `https://cf-master.masktty.workers.dev`，Agent 使用 MCP `https://cf-master.masktty.workers.dev/mcp`。

> 本机需要先接入同一 Cloudflare Mesh（Cloudflare One Client / WARP）才能访问这些 Mesh IP。
> 机器生命周期最长约 6 小时，任务结束即销毁；不要放需要持久化的数据。

## 需要的仓库 Secrets

| Secret | 说明 |
|---|---|
| `SSH_PUBLIC_KEY` | 允许登录机器的 SSH 公钥（对应私钥在你自己电脑上） |
| `MESH_NODE_TOKEN_1` | 固定 Mesh 节点 `gh-linux-1` 的节点 token |
| `MESH_NODE_TOKEN_2` | 固定 Mesh 节点 `gh-linux-2` 的节点 token |
| `MESH_NODE_TOKEN_3` | 固定 Mesh 节点 `gh-linux-3` 的节点 token |
| `AI_TASK_AUTH_TOKEN` | cf-master Worker 的 `AUTH_TOKEN` secret，用于节点心跳、回调和结果上传 |
| `CYBER_API_KEY` | `agent_exec` 的模型 API key（`https://ai.wof.de5.net/v1`）；只在节点侧使用 |

Mesh 节点在 Cloudflare 控制台预先创建，workflow 只需节点 token，不持有 Cloudflare API Token。
`AI_TASK_AUTH_TOKEN` 是 cf-master Worker 的集群 Bearer，不进公开仓库；workflow 在日志里用 `add-mask` 隐藏它。

## 安全说明

- 仓库是公开的，但 workflow **只有 `workflow_dispatch`**，且 secrets 只在默认分支的 workflow 中可用；请**不要**给本仓库添加 `pull_request` / `pull_request_target` / `issue_comment` 等可被外部触发的事件，也不要在 workflow 里 checkout 并执行外部 PR 的代码。
- Mesh 节点 token 与 `AI_TASK_AUTH_TOKEN` 在日志中已 `add-mask`；节点 token 仅能注册对应节点。
- 注册状态缓存只包含对应 Mesh 节点的注册信息，仅本仓库默认分支的 workflow 可恢复。
- 机器只存在于 GitHub 的临时 runner 里，结束后完全销毁。
