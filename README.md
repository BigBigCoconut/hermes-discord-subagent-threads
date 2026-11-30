# hermes-discord-subagent-threads · Discord 子任务私有子区改造方案

让 Hermes Agent 在 Discord 派发子代理（subagent）时，自动在当前频道下创建**专属私有子区（Thread）**，把桌面端才能看到的「实时进度」和「随时插话纠偏」带进手机端 Discord，并支持**任务结束后续聊**与**闲置自动存档清场**。

## 解决了什么痛点？

- **主频道不刷屏**：主频道只当指挥台，每个子任务各自进一个私有子区，多任务并行互不串台。
- **过程不再是黑盒**：子代理启动、调用工具、中间进度和完整结果（自动分段防截断）实时直播在子区里。
- **运行中随时插话（Steer）**：在子区里直接发消息，立刻路由给正在跑的那个子代理纠偏，不用干等。
- **结束后还能续聊**：任务跑完想追问或微调，直接在原子区发消息，后台自动捞回原会话上下文和权限接力续跑，不污染主频道。
- **用完自动存档清场**：默认闲置 30 分钟（可配置）后，先确认任务静止、把完整消息和附件保存进本地归档库核验无误，再自动删除 Discord 临时子区，不堆僵尸子区。

## 为什么没有做成「一键安装」的独立插件？

Hermes 目前的外部插件体系主要开放工具、钩子、命令和记忆后端；而本方案除了 Discord 适配器本身，还需要深入接入三处核心链路：
1. 子代理运行器（暴露 `subagent_id`、`child_session_id` 进度载荷与运行中 `steer_subagent`）
2. 续聊持久化存储（保存子会话身份、工具权限与互斥锁）
3. 网关主循环（把子区消息精准路由回对应子代理）

因此目前以**「改造思路 + 完整参考实现 + 核心接线补丁」**的形式开源。你不需要自己手改代码，直接把仓库丢给你自己的 Hermes Agent 让它对照本地源码适配即可。

## 怎么用（丢给你的 Agent 一句话）

直接把下面这句话发给你的 Hermes Agent：

> 请克隆 `https://github.com/BigBigCoconut/hermes-discord-subagent-threads`，先阅读里面的 `PROMPT.md` 和 `reference/` 下的参考实现，再对照我本地的 `hermes-agent` 源码做兼容性分析与适配。先在独立分支或备份后修改，跑通相关测试后再让我开启配置开关。

## 仓库结构

- `PROMPT.md`：写给 Agent 看的完整适配指南（架构拆解、接线点、防坑规则与验收清单）
- `config.example.yaml`：Discord 子区开关与闲置清理时间配置示例
- `reference/`：可直接参考的核心模块与接线补丁
  - `core_wiring.patch`：对 `run_turn` / `run_turn_runner` / `discord adapter` / `delegate_tool_*` 的核心接线 diff
  - `adapter_child_threads.py`：Discord 子区创建、实时进度直播、子区消息路由与 `steer` 协调
  - `adapter_child_thread_archive.py`：删除前对 Discord 历史消息与附件的完整性校验与本地归档
  - `adapter_child_thread_cleanup.py`：闲置计时与有界周期清理调度
  - `delegate_continuation_store.py`：子会话持久化、原子认领锁与权限隔离恢复

## License

MIT
