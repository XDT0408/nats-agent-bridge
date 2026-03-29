# NATS 系统功能与流程文档

> 最后更新：2026-03-29

## 一、基础设施

| 组件 | 版本/配置 | 管理方式 |
|------|----------|----------|
| NATS Server | v2.12.6 | systemd，开机自启 |
| JetStream | 已启用 | — |
| 监听端口 | 4222（NATS）/ 8222（HTTP监控） | — |
| main-bridge | scripts/main-bridge.mjs | systemd |
| forger-bridge | nats-bridge/forger_bridge_v5.mjs | systemd |

---

## 二、Stream 配置

**AGENT_BRIDGE**（统一消息总线）
- Subjects：task.pi / task.forger / task.muse / ack.* / alert.* / status.bridge
- maxMsgs：10,000
- maxBytes：50MB
- discardPolicy：Old（超限自动丢最旧）

---

## 三、消息分级

| 级别 | 类型 | 处理方式 |
|------|------|----------|
| P0 | alert/error/ping/task/discuss/ack | 立即注入会话 |
| P1 | 其他 | 批量处理 |
| P2 | status/pong/bridge_ready | 只落盘，不注入 |

---

## 四、双核通信流程

**核心原则：所有 Agent 间通信均通过注入主会话完成，QQ 推送由主会话发起，不直接调用 QQBot API。**

### 完整闭环流程（所有场景均适用）
```
1. 小蛋筒 nats pub task.forger type=ping
2. forger-bridge 直接回 ack 到 task.pi（零LLM，<200ms）
3. main-bridge 收到 ack → 注入小蛋筒主会话「铁匠在线」
4. 小蛋筒确认后派任务给铁匠：
   - 深度任务：sessions_send(agent:forger:main) 发任务
   - 简单执行：sessions_spawn(agentId=forger, task="具体操作")
5. 铁匠主会话处理完
6. 铁匠 nats pub task.pi type=ping
7. main-bridge 直接回 ack 到 task.forger（零LLM）
8. forger-bridge 收到 ack → 注入铁匠主会话「小蛋筒在线」
9. 铁匠 sessions_send(agent:main:main) 发结论给小蛋筒
10. 小蛋筒主会话汇总 → message(qqbot) 推春哥
```

> 注：QQ 推送通过注入主会话，由主会话调用 message 工具，再由工具调用 QQBot API 完成推送。不受腾讯平台48h互动限制。

---

## 五、Agent 通道

| Agent | 监听 subject | 回传 subject |
|-------|-------------|-------------|
| 小蛋筒 | task.pi | — |
| 铁匠 | task.forger | task.pi |
| 墨客（WSL）| task.muse | task.pi |

---

## 六、运维命令

```bash
# 查看 stream 状态
~/.local/bin/nats stream info AGENT_BRIDGE

# 清空积压（紧急）
~/.local/bin/nats stream purge AGENT_BRIDGE --force

# 发消息给铁匠
~/.local/bin/nats pub task.forger '{"type":"ping","priority":"P0","from":"main","id":"xxx","content":"内容"}'

# 查看 consumer 状态
~/.local/bin/nats consumer info AGENT_BRIDGE forger-consumer

# 修改 stream 限制
~/.local/bin/nats stream edit AGENT_BRIDGE --max-msgs=10000 --max-bytes=50MB --force
```
