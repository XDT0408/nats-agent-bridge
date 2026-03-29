#!/usr/bin/env node
/**
 * 小蛋筒 NATS Bridge v5.0 - Node.js 版
 * 零冷启动 + 幂等去重 + 三级投递
 * 无编码问题，无 venv，无依赖地狱
 */
import { createRequire } from 'module';
const require = createRequire(import.meta.url);
const { connect, StringCodec, JSONCodec, AckPolicy, DeliverPolicy } = require('/home/aass/.openclaw/workspace/node_modules/nats');
import { createWriteStream, appendFileSync, readFileSync, existsSync } from 'fs';
import { createHash } from 'crypto';

const NATS_SERVER = 'nats://localhost:4222';
const STREAM = 'AGENT_BRIDGE';
const SUBJECT = 'task.pi';
const CONSUMER = 'main-consumer';
const HOOKS_URL = 'http://localhost:18789/hooks/agent';
const SESSIONS_SEND_URL = 'http://localhost:18789/api/sessions/send';
const HOOKS_TOKEN = 'nats-bridge-2026';
const SESSION_STATE = '/home/aass/.openclaw/workspace/SESSION-STATE.md';
const INBOX = '/home/aass/.openclaw/workspace/agents/main/inbox.md';
const STATUS_LOG = '/home/aass/.openclaw/workspace/agents/main/bridge-status.jsonl';

// 内存去重 set（启动时可从 SQLite 加载，这里简化用 Set）
const processedIds = new Set();

function getP0Types() { return new Set(['alert','error','ping','task','discuss','decision_needed','ack']); }
function getP2Types() { return new Set(['status','stream_update','bridge_ready','pong']); }

function getPriority(type) {
  if (getP0Types().has(type)) return 'P0';
  if (getP2Types().has(type)) return 'P2';
  return 'P1';
}

function appendFile(path, content) {
  appendFileSync(path, content, 'utf8');
}

function logStatus(msgId, status, detail = '') {
  const entry = JSON.stringify({ ts: new Date().toISOString(), id: msgId, status, detail });
  appendFileSync(STATUS_LOG, entry + '\n', 'utf8');
}

async function injectHook(message) {
  try {
    const resp = await fetch(HOOKS_URL, {
      method: 'POST',
      headers: { 'Authorization': `Bearer ${HOOKS_TOKEN}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ message, agentId: 'main', wakeMode: 'now', deliver: false }),
      signal: AbortSignal.timeout(5000)
    });
    const data = await resp.json();
    return data.ok ? [true, data.runId || ''] : [false, JSON.stringify(data)];
  } catch (e) {
    return [false, e.message];
  }
}

// P1 批处理
let p1Buffer = [];
let p1LastFlush = Date.now();
const P1_BATCH_SIZE = 3;
const P1_BATCH_WINDOW = 30000; // 30秒

async function flushP1() {
  if (p1Buffer.length === 0) return;
  const summary = '【NATS摘要·批量】\n' + p1Buffer.map((m, i) => `${i+1}. [${m.type}] ${m.content.slice(0,80)}`).join('\n');
  const [ok, detail] = await injectHook(summary);
  p1Buffer.forEach(m => logStatus(m.id, ok ? 'injected_batch' : 'inject_failed', detail));
  console.log(`[Bridge v5] P1批量注入${ok ? '成功' : '失败'}: ${p1Buffer.length}条`);
  p1Buffer = [];
  p1LastFlush = Date.now();
}

async function main() {
  console.log(`[Bridge v5] 连接 NATS: ${NATS_SERVER}`);
  const nc = await connect({ servers: NATS_SERVER });
  const js = nc.jetstream();
  console.log('[Bridge v5] 已连接，初始化 consumer...');

  const jsm = await nc.jetstreamManager();
  try {
    await jsm.consumers.add(STREAM, {
      durable_name: CONSUMER,
      filter_subject: SUBJECT,
      deliver_policy: DeliverPolicy.New,
      ack_policy: AckPolicy.Explicit,
    });
  } catch (e) {
    console.log(`[Bridge v5] Consumer 已存在: ${e.message}`);
  }

  const consumer = await js.consumers.get(STREAM, CONSUMER);
  console.log(`[Bridge v5] 开始监听 ${SUBJECT}...`);

  // 定时 flush P1
  setInterval(async () => {
    if (p1Buffer.length > 0 && Date.now() - p1LastFlush >= P1_BATCH_WINDOW) {
      await flushP1();
    }
  }, 5000);

  const iter = await consumer.consume();
  for await (const msg of iter) {
    const raw = new TextDecoder().decode(msg.data);
    const ts = new Date().toLocaleString('zh-CN', { timeZone: 'Asia/Shanghai' });

    let parsed = {}, content = raw, sender = 'forger', msgType = 'message', msgId = ts;
    try {
      parsed = JSON.parse(raw);
      content = parsed.body?.content || parsed.msg || raw;
      sender = parsed.from || 'forger';
      msgType = parsed.type || 'message';
      msgId = parsed.id || ts;
    } catch (_) {}

    const priority = getPriority(msgType);
    console.log(`[Bridge v5] [${priority}] ${msgType}: ${content.slice(0,60)}`);

    // 幂等去重
    if (processedIds.has(msgId)) {
      console.log(`[Bridge v5] 重复跳过: ${msgId}`);
      msg.ack();
      continue;
    }

    // 落盘
    const entry = `\n## [${ts}] 铁匠NATS回传\n- 来源：${sender}\n- 类型：${msgType}\n- 优先级：${priority}\n- 内容：${content}\n`;
    appendFile(SESSION_STATE, entry);
    appendFile(INBOX, entry);
    logStatus(msgId, 'persisted');
    msg.ack();

    // 分级注入
    if (priority === 'P0') {
      // ping 消息：bridge层直接回 ack 到 task.forger，不注入主会话，零LLM握手
      if (msgType === 'ping') {
        try {
          const nc2 = await connect({ servers: NATS_SERVER });
          const sc = StringCodec();
          await nc2.publish('task.forger', sc.encode(JSON.stringify({
            type: 'ack', from: 'main-bridge', id: `ack-${msgId}`,
            content: '小蛋筒在线，可接受任务'
          })));
          await nc2.drain();
          logStatus(msgId, 'ack_sent');
          processedIds.add(msgId);
          console.log('[Bridge v5] ping→ack 已回传铁匠');
        } catch(e) {
          console.log('[Bridge v5] ack回传失败:', e.message);
        }
        continue;
      }
      const hookMsg = `【${sender}·${msgType}】${content}\n\n[系统指令] 这是来自 ${sender} 的重要消息，请立即用 message(channel=qqbot, to=qqbot:c2c:F2531F0E2453D3B382888E17E3488581) 推送摘要给春哥，格式：【Agent通信】${sender}→小蛋筒 / 类型：${msgType} / 内容：${content.slice(0,100)}`;
      const [ok, detail] = await injectHook(hookMsg);
      logStatus(msgId, ok ? 'injected_p0' : 'inject_failed', detail);
      if (ok) processedIds.add(msgId);
      console.log(`[Bridge v5] P0注入${ok ? '成功' : '失败'}`);
    } else if (priority === 'P1') {
      p1Buffer.push({ id: msgId, type: msgType, content });
      if (p1Buffer.length >= P1_BATCH_SIZE) await flushP1();
      processedIds.add(msgId);
    } else {
      logStatus(msgId, 'persisted_p2');
      processedIds.add(msgId);
    }
  }
}

main().catch(e => { console.error('[Bridge v5] 致命错误:', e); process.exit(1); });
