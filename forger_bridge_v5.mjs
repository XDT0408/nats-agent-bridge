#!/usr/bin/env node
/**
 * 铁匠 NATS Bridge v5.1 - 对照双核协议文档更新
 * 零冷启动 + 幂等去重 + 三级投递 + ping/ack 零LLM握手
 * 更新：2026-03-29 按双核协调协议 v3.0 规范
 */
import { createRequire } from 'module';
const require = createRequire(import.meta.url);
const { connect, StringCodec, JSONCodec, AckPolicy, DeliverPolicy } = require('/home/aass/.openclaw/workspace/node_modules/nats');
import { appendFileSync } from 'fs';
import { createHash } from 'crypto';

const NATS_SERVER = 'nats://localhost:4222';
const STREAM = 'AGENT_BRIDGE';
const SUBJECT = 'task.forger';
const CONSUMER = 'forger-consumer';
const HOOKS_URL = 'http://localhost:18789/hooks/agent';
const HOOKS_TOKEN = 'nats-bridge-2026';
const INBOX = '/home/aass/.openclaw/workspace/agents/forger/nats-inbox.jsonl';
const STATUS_LOG = '/home/aass/.openclaw/workspace/agents/forger/bridge-status.jsonl';

// 内存去重
const processedIds = new Set();

/**
 * 消息分级（对照双核协议文档）：
 * P0：alert / error / ping / task / discuss / ack / decision_needed → 立即注入会话
 * P1：其他 → 批量处理
 * P2：status / pong / bridge_ready → 只落盘
 */
function getP0Types() { return new Set(['alert','error','ping','task','discuss','ack','decision_needed']); }
function getP2Types() { return new Set(['status','pong','bridge_ready','stream_update']); }

function getPriority(type) {
  if (getP0Types().has(type)) return 'P0';
  if (getP2Types().has(type)) return 'P2';
  return 'P1';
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
      body: JSON.stringify({ message, agentId: 'forger', wakeMode: 'now', deliver: true }),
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
const P1_BATCH_WINDOW = 30000;

async function flushP1(nc) {
  if (p1Buffer.length === 0) return;
  const summary = '【NATS摘要·批量】\n' + p1Buffer.map((m, i) => `${i+1}. [${m.type}] ${m.content.slice(0,80)}`).join('\n');
  const [ok, detail] = await injectHook(summary);
  p1Buffer.forEach(m => logStatus(m.id, ok ? 'injected_batch' : 'inject_failed', detail));
  console.log(`[ForgerBridge v5.1] P1批量注入${ok ? '成功' : '失败'}: ${p1Buffer.length}条`);
  p1Buffer = [];
  p1LastFlush = Date.now();
}

/**
 * ping→ack 零LLM握手（复用主连接）
 * forger-bridge 收到 ping → 直接回 ack 到 task.pi，不注入铁匠会话，不调模型
 */
async function handlePing(nc, msgId) {
  try {
    const sc = StringCodec();
    await nc.publish('task.pi', sc.encode(JSON.stringify({
      type: 'ack',
      from: 'forger-bridge',
      id: `ack-${msgId}`,
      content: '铁匠在线，可接受任务',
      ts: new Date().toLocaleString('zh-CN', { timeZone: 'Asia/Shanghai' })
    })));
    logStatus(msgId, 'ack_sent');
    processedIds.add(msgId);
    console.log('[ForgerBridge v5.1] ping→ack 已回传（零LLM，<200ms）');
  } catch(e) {
    console.log('[ForgerBridge v5.1] ack回传失败:', e.message);
    logStatus(msgId, 'ack_failed', e.message);
  }
}

async function main() {
  console.log(`[ForgerBridge v5.1] 连接 NATS: ${NATS_SERVER}`);
  const nc = await connect({ servers: NATS_SERVER });
  const js = nc.jetstream();
  console.log('[ForgerBridge v5.1] 已连接，初始化 consumer...');

  const jsm = await nc.jetstreamManager();
  try {
    await jsm.consumers.add(STREAM, {
      durable_name: CONSUMER,
      filter_subject: SUBJECT,
      deliver_policy: DeliverPolicy.New,
      ack_policy: AckPolicy.Explicit,
    });
  } catch (e) {
    console.log(`[ForgerBridge v5.1] Consumer 已存在: ${e.message}`);
  }

  const consumer = await js.consumers.get(STREAM, CONSUMER);
  console.log(`[ForgerBridge v5.1] 开始监听 ${SUBJECT}...`);

  setInterval(async () => {
    if (p1Buffer.length > 0 && Date.now() - p1LastFlush >= P1_BATCH_WINDOW) {
      await flushP1(nc);
    }
  }, 5000);

  const iter = await consumer.consume();
  for await (const msg of iter) {
    const raw = new TextDecoder().decode(msg.data);
    const ts = new Date().toLocaleString('zh-CN', { timeZone: 'Asia/Shanghai' });

    let parsed = {}, content = raw, sender = 'main', msgType = 'message', msgId = ts;
    try {
      parsed = JSON.parse(raw);
      content = parsed.content || parsed.body?.content || parsed.msg || raw;
      sender = parsed.from || 'main';
      msgType = parsed.type || 'message';
      msgId = parsed.id || parsed.timestamp || ts;
    } catch (_) {}

    const priority = getPriority(msgType);
    console.log(`[ForgerBridge v5.1] [${priority}] ${msgType}: ${content.slice(0,60)}`);

    // 幂等去重
    if (processedIds.has(msgId)) {
      console.log(`[ForgerBridge v5.1] 重复跳过: ${msgId}`);
      msg.ack();
      continue;
    }

    // 落盘
    const entry = JSON.stringify({ ts, from: sender, type: msgType, priority, content }) + '\n';
    appendFileSync(INBOX, entry, 'utf8');
    logStatus(msgId, 'persisted');
    msg.ack();

    // 分级处理
    if (priority === 'P0') {
      // ping：零LLM握手，直接回 ack，不注入铁匠会话
      if (msgType === 'ping') {
        await handlePing(nc, msgId);
        continue;
      }
      // ack：记录即可，不需要注入会话（铁匠收到 ack 说明小蛋筒在线）
      if (msgType === 'ack') {
        logStatus(msgId, 'ack_received');
        processedIds.add(msgId);
        console.log('[ForgerBridge v5.1] 收到小蛋筒 ack，链路确认正常');
        continue;
      }
      // 其他 P0（task/discuss/alert/error）：注入铁匠主会话
      const [ok, detail] = await injectHook(`【${sender}·${msgType}】${content}`);
      logStatus(msgId, ok ? 'injected_p0' : 'inject_failed', detail);
      if (ok) processedIds.add(msgId);
      console.log(`[ForgerBridge v5.1] P0注入${ok ? '成功' : '失败'}`);
    } else if (priority === 'P1') {
      p1Buffer.push({ id: msgId, type: msgType, content });
      if (p1Buffer.length >= P1_BATCH_SIZE) await flushP1(nc);
      processedIds.add(msgId);
    } else {
      // P2：只落盘，不注入
      logStatus(msgId, 'persisted_p2');
      processedIds.add(msgId);
    }
  }
}

main().catch(e => { console.error('[ForgerBridge v5.1] 致命错误:', e); process.exit(1); });
