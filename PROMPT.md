# Agent 适配指南：为本地 Hermes 接入 Discord 子代理私有子区

你的任务是参考本仓库 `reference/` 下的实现与补丁，为当前机器上的 `hermes-agent` 源码接入 **Discord 子代理私有子区（Subagent Child Threads）** 功能。

> **重要提醒**：不同日期拉取的 `hermes-agent` 分支结构可能略有差异，**严禁不看本地代码直接覆盖文件或强行 `git apply`**。请先对比本地源码与 `reference/core_wiring.patch` 的差异，按下方步骤安全适配。

---

## 第一步：备份与检查本地代码

1. 先检查用户本地 `hermes-agent` 的仓库路径（常见为 `~/.hermes/hermes-agent`）、当前分支及未提交改动。
2. **先做完整备份**（创建备份分支或独立 worktree，例如 `discord-port`），**不要直接在线上正在运行的服务目录里盲改**。
3. 确认 Discord 适配器、网关主循环、子代理工具在当前版本中的实际文件路径：
   - 适配器：`plugins/platforms/discord/adapter.py`（早期版本可能在 `gateway/platforms/discord_adapter/`）
   - 网关主循环：`gateway/run_turn.py`、`gateway/run_turn_runner.py`
   - 子代理运行与进度：`tools/delegate_tool_child_run.py`、`tools/delegate_tool_progress.py`、`tools/delegate_tool_registry.py`

---

## 第二步：理解四大核心闭环与文件分工

1. **派发与建区 + 实时进度（`adapter_child_threads.py`）**
   - 监听子代理生命周期事件（`subagent.start` / 进度 / `complete`），确保事件载荷里稳定携带 `subagent_id` 与 `child_session_id`。
   - 子代理启动时在当前 Discord 频道自动创建私有子区（Private Thread），直接用脱敏后的 `title`/`goal` + `subagent_id` 命名（不要额外调模型起名）。
   - 兜底鉴权：若允许名单仅配数字 ID 且未开 `Server Members` 意图，建区前兜底调用 `fetch_channel` / `fetch_member`。
   - 将中间步骤、工具活动和最终完整结果（自动分段防 Discord 2000 字截断）实时发进该子区。

2. **运行中插话纠偏 + 结束后续聊（`delegate_continuation_store.py` + `run_turn.py`）**
   - 持久化保存 `Discord Thread ID ↔ 子代理会话 / subagent_id / 所有者与工具权限快照`。
   - 当用户在子区里发消息时：
     - 若子代理仍在运行：直接调用 `steer_subagent` 注入指令，不污染主频道会话。
     - 若子代理已结束：通过原子认领锁捞回原会话上下文与原工具权限（禁止默认静默提权），接力续跑并把结果发回原子区。

3. **可验证的归档与安全清理（`adapter_child_thread_archive.py` + `adapter_child_thread_cleanup.py`）**
   - **只清理本功能创建且登记过的子区**，删除前必须重新从 Discord 拉取核对服务器、父频道、线程 ID 与 Bot 创建者身份，绝不波及用户手动创建的子区。
   - **先存档核验再删除**：完整拉取可读取的消息正文、作者/时间、编辑状态和附件后写入本地归档并校验无误，再执行删除；校验失败或有活跃/待处理消息时 **fail closed**（保留原线程）。
   - 删除认领与续聊认领共享同一份持久互斥锁，防止一边删子区一边触发续聊。

4. **核心接线（`reference/core_wiring.patch`）**
   - 对照 `core_wiring.patch` 的改动位置，将配置读取（`subagent_threads`、`subagent_thread_idle_seconds`）、事件回调、子区路由和清理周期任务接到本地对应入口。

---

## 第三步：配置与验证顺序（建议分步上线）

1. **跑通单元测试**：在隔离的测试环境运行相关网关/子代理测试，确认原有测试与新增子区测试全部通过。
2. **先开开关、暂缓短时自动删除**：
   - 参考 `config.example.yaml`，在 `~/.hermes/config.yaml` 的 `discord` 下先设置 `subagent_threads: true`，可先把 `subagent_thread_idle_seconds` 设大或暂时关闭清理。
   - 重启 Hermes Gateway 后，在测试频道派一个简单子任务，依次实测：**自动开私有子区 → 实时进度显示 → 运行中子区插话 → 任务结束后续聊 → 主频道保持干净**。
3. **开启自动清理观察**：确认归档文件正常落盘后，再调回 `subagent_thread_idle_seconds: 1800` 观察一轮自动清场。

---

## 安全与约束铁律

- **不写死任何真实 ID 或密钥**：所有频道 ID、用户 ID、Token 全部从配置读取。
- **严禁扩大续聊权限**：续聊恢复时必须按原任务的权限边界执行。
- **不把半成品当完成**：若本地版本缺少某个依赖接口导致部分功能（如结束后续聊）暂未接通，需如实告知用户并在子区提示「暂未开放」，不要静默失败或假装已完成。
