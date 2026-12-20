# cloud-linux

按需用 GitHub Actions 拉起 **3 台可分别启动**的 Linux 机器（Ubuntu），自动通过 **Cloudflare Mesh**（原 WARP Connector）加入私有组网，并支持 SSH 公钥登录。

- 3 个独立 workflow：`start-linux-1` / `start-linux-2` / `start-linux-3`（每次 Start 只启动其中 1 台，分 3 次启动）
- 每台机器对应一个预先创建好的固定 Mesh 节点（`gh-linux-1` / `gh-linux-2` / `gh-linux-3`）
- 注册状态（`/var/lib/cloudflare-warp`）通过 Actions Cache 按 runner 持久化，每次启动沿用同一注册身份，**Mesh IP 固定不变**
- 单机最长运行约 6 小时（GitHub Actions 单 job 上限 360 分钟，保持 355 分钟后自动保存状态并断开）
- 触发方式：`workflow_dispatch`（无参数，手动或由门户按钮调用）

## 工作方式

1. 触发对应 runner 的 workflow（例如 `start-linux-1`），只启动 1 个 job
2. runner 执行：
   - 从 Actions Cache 恢复该 runner 的 Mesh 注册状态（首次没有状态则用节点 token 注册）
   - 写入 `SSH_PUBLIC_KEY` 到 `runner` 用户的 `authorized_keys`，启动 sshd（仅密钥登录）
   - 安装 `cloudflare-mesh` 并连接，输出固定 Mesh IP（`100.96.0.0/12`）
   - 在 Job Summary 输出 Mesh IP 与 `ssh runner@<Mesh IP>` 命令
   - 保持运行约 6 小时或直到被取消
   - 结束时断开连接、备份注册状态到 Actions Cache；不删除 Mesh 节点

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

> 本机需要先接入同一 Cloudflare Mesh（Cloudflare One Client / WARP）才能访问这些 Mesh IP。
> 机器生命周期最长约 6 小时，任务结束即销毁；不要放需要持久化的数据。

## 需要的仓库 Secrets

| Secret | 说明 |
|---|---|
| `SSH_PUBLIC_KEY` | 允许登录机器的 SSH 公钥（对应私钥在你自己电脑上） |
| `MESH_NODE_TOKEN_1` | 固定 Mesh 节点 `gh-linux-1` 的节点 token |
| `MESH_NODE_TOKEN_2` | 固定 Mesh 节点 `gh-linux-2` 的节点 token |
| `MESH_NODE_TOKEN_3` | 固定 Mesh 节点 `gh-linux-3` 的节点 token |

Mesh 节点在 Cloudflare 控制台预先创建，workflow 只需节点 token，不持有 Cloudflare API Token。

## 安全说明

- 仓库是公开的，但 workflow **只有 `workflow_dispatch`**，且 secrets 只在默认分支的 workflow 中可用；请**不要**给本仓库添加 `pull_request` / `pull_request_target` / `issue_comment` 等可被外部触发的事件，也不要在 workflow 里 checkout 并执行外部 PR 的代码。
- Mesh 节点 token 在日志中已 `add-mask`；节点 token 仅能注册对应节点。
- 注册状态缓存只包含对应 Mesh 节点的注册信息，仅本仓库默认分支的 workflow 可恢复。
- 机器只存在于 GitHub 的临时 runner 里，结束后完全销毁。
