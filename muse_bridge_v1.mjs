#!/usr/bin/env node
/**
 * 墨客 NATS Bridge v1.0
 * 对照双核协议文档实现，与 forger-bridge 结构一致
 * 监听 task.muse，回传 task.pi
 * 更新：2026-03-29
 */
import { createRequire } from 'module';
const require = createRequire(import.meta.url);
const { connect, StringCodec, AckPolicy, DeliverPolicy } = require('nats');
import { appendFileSync, mkdirSync } from 'fs';
import { existsSync } from 'fs';

const NATS_SERVER = process.env.NATS_SERVER || 'nats://100.99.121.125:4222'; // Pi 的 Tailscale IP
const STREAM = 'AGENT_BRIDGE';
const SUBJECT = 'task.muse';
const CONSUMER = 'muse-consumer';
const HOOKS_URL = process.env.HOOKS_URL || 'http://localhost:18789/hooks/agent';
const HOOKS_TOKEN = process.env.HOOKS_TOKEN || 'nats-bridge-2026';
const LOG_DIR = process.env.LOG_DIR || '/home/aass/.openclaw/workspace/agents/muse';
const INBOX = `${LOG_DIR}/nats-inbox.jsonl`;
const STATUS_LOG = `${LOG_DIR}/bridge-status.jsonl`;

// 确保日志目录存在
if (!existsSync(LOG_DIR)) mkdirSync(LOG_DIR, { recursive: true });

// 内存去重
const processedIds = new Set();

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
      body: JSON.stringify({ message, agentId: 'muse', wakeMode: 'now', deliver: true }),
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

async function flushP1() {
  if (p1Buffer.length === 0) return;
  const summary = '【NATS摘要·批量】\n' + p1Buffer.map((m, i) => `${i+1}. [${m.type}] ${m.content.slice(0,80)}`).join('\n');
  const [ok, detail] = await injectHook(summary);
  p1Buffer.forEach(m => logStatus(m.id, ok ? 'injected_batch' : 'inject_failed', detail));
  console.log(`[MuseBridge v1.0] P1批量注入${ok ? '成功' : '失败'}: ${p1Buffer.length}条`);
  p1Buffer = [];
  p1LastFlush = Date.now();
}

/**
 * ping→ack 零LLM握手
 * muse-bridge 收到 ping → 直接回 ack 到 task.pi，不注入墨客会话
 */
async function handlePing(nc, msgId) {
  try {
    const sc = StringCodec();
    await nc.publish('task.pi', sc.encode(JSON.stringify({
      type: 'ack',
      from: 'muse-bridge',
      id: `ack-${msgId}`,
      content: '墨客在线，可接受任务',
      ts: new Date().toLocaleString('zh-CN', { timeZone: 'Asia/Shanghai' })
    })));
    logStatus(msgId, 'ack_sent');
    processedIds.add(msgId);
    console.log('[MuseBridge v1.0] ping→ack 已回传（零LLM，<200ms）');
  } catch(e) {
    console.log('[MuseBridge v1.0] ack回传失败:', e.message);
    logStatus(msgId, 'ack_failed', e.message);
  }
}

async function main() {
  console.log(`[MuseBridge v1.0] 连接 NATS: ${NATS_SERVER}`);
  const nc = await connect({ servers: NATS_SERVER });
  const js = nc.jetstream();
  console.log('[MuseBridge v1.0] 已连接，初始化 consumer...');

  const jsm = await nc.jetstreamManager();
  try {
    await jsm.consumers.add(STREAM, {
      durable_name: CONSUMER,
      filter_subject: SUBJECT,
      deliver_policy: DeliverPolicy.New,
      ack_policy: AckPolicy.Explicit,
    });
  } catch (e) {
    console.log(`[MuseBridge v1.0] Consumer 已存在: ${e.message}`);
  }

  const consumer = await js.consumers.get(STREAM, CONSUMER);
  console.log(`[MuseBridge v1.0] 开始监听 ${SUBJECT}...`);

  setInterval(async () => {
    if (p1Buffer.length > 0 && Date.now() - p1LastFlush >= P1_BATCH_WINDOW) {
      await flushP1();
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
    console.log(`[MuseBridge v1.0] [${priority}] ${msgType}: ${content.slice(0,60)}`);

    // 幂等去重
    if (processedIds.has(msgId)) {
      console.log(`[MuseBridge v1.0] 重复跳过: ${msgId}`);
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
      if (msgType === 'ping') {
        await handlePing(nc, msgId);
        continue;
      }
      if (msgType === 'ack') {
        logStatus(msgId, 'ack_received');
        processedIds.add(msgId);
        console.log('[MuseBridge v1.0] 收到小蛋筒 ack，链路确认正常');
        continue;
      }
      // 其他 P0：注入墨客主会话
      const [ok, detail] = await injectHook(`【${sender}·${msgType}】${content}`);
      logStatus(msgId, ok ? 'injected_p0' : 'inject_failed', detail);
      if (ok) processedIds.add(msgId);
      console.log(`[MuseBridge v1.0] P0注入${ok ? '成功' : '失败'}`);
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

main().catch(e => { console.error('[MuseBridge v1.0] 致命错误:', e); process.exit(1); });
