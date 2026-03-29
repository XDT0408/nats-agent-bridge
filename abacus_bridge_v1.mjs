#!/usr/bin/env node
/**
 * 算盘 NATS Bridge v1.0
 * 对照双核协议文档实现，与 muse-bridge 结构一致
 * 监听 task.abacus，回传 task.pi
 * 更新：2026-03-29
 */
import { createRequire } from 'module';
const require = createRequire(import.meta.url);
const { connect, StringCodec, AckPolicy, DeliverPolicy } = require('nats');
import { appendFileSync, mkdirSync } from 'fs';
import { existsSync } from 'fs';

const NATS_SERVER = process.env.NATS_SERVER || 'nats://100.99.121.125:4222';
const STREAM = 'AGENT_BRIDGE';
const SUBJECT = 'task.abacus';
const CONSUMER = 'abacus-consumer';
const HOOKS_URL = process.env.HOOKS_URL || 'http://localhost:18789/hooks/agent';
const HOOKS_TOKEN = process.env.HOOKS_TOKEN || 'nats-bridge-2026';
const LOG_DIR = process.env.LOG_DIR || '/root/.openclaw/workspace/agents/abacus';
const INBOX = `${LOG_DIR}/nats-inbox.jsonl`;
const STATUS_LOG = `${LOG_DIR}/bridge-status.jsonl`;

if (!existsSync(LOG_DIR)) mkdirSync(LOG_DIR, { recursive: true });

const processedIds = new Set();

function getP0Types() { return new Set(['alert','error','ping','task','discuss','ack','decision_needed']); }
function getP2Types() { return new Set(['status','pong','bridge_ready','stream_update']); }

function getPriority(type) {
  if (getP0Types().has(type)) return 'P0';
  if (getP2Types().has(type)) return 'P2';
  return 'P1';
}

function logStatus(msgId, status, detail = '') {
  appendFileSync(STATUS_LOG, JSON.stringify({ ts: new Date().toISOString(), id: msgId, status, detail }) + '\n', 'utf8');
}

async function injectHook(message) {
  try {
    const resp = await fetch(HOOKS_URL, {
      method: 'POST',
      headers: { 'Authorization': `Bearer ${HOOKS_TOKEN}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ message, agentId: 'abacus', wakeMode: 'now', deliver: true }),
      signal: AbortSignal.timeout(5000)
    });
    const data = await resp.json();
    return data.ok ? [true, data.runId || ''] : [false, JSON.stringify(data)];
  } catch(e) {
    return [false, e.message];
  }
}

async function main() {
  console.log('[AbacusBridge v1.0] 连接 NATS:', NATS_SERVER);
  const nc = await connect({ servers: NATS_SERVER });
  console.log('[AbacusBridge v1.0] 已连接，初始化 consumer...');
  const js = nc.jetstream();
  let psub;
  try {
    psub = await js.pullSubscribe(SUBJECT, {
      config: { durable_name: CONSUMER, ack_policy: AckPolicy.Explicit, deliver_policy: DeliverPolicy.New },
      stream: STREAM
    });
  } catch(e) {
    psub = await js.pullSubscribe(SUBJECT, { config: { durable_name: CONSUMER }, stream: STREAM });
    console.log('[AbacusBridge v1.0] Consumer 已存在:', e.message);
  }
  console.log('[AbacusBridge v1.0] 开始监听 task.abacus...');
  while (true) {
    try {
      const msgs = await psub.fetch(10, { timeout: 3000 });
      for await (const msg of msgs) {
        await msg.ack();
        const raw = msg.data ? new TextDecoder().decode(msg.data) : '';
        let parsed = {};
        try { parsed = JSON.parse(raw); } catch { parsed = { type: 'raw', content: raw }; }
        const msgId = parsed.id || `auto-${Date.now()}`;
        if (processedIds.has(msgId)) continue;
        const msgType = (parsed.type || 'unknown').toLowerCase();
        const priority = getPriority(msgType);
        const sender = parsed.from || 'unknown';
        const content = parsed.content || parsed.body?.content || raw;
        appendFileSync(INBOX, JSON.stringify({ ts: new Date().toISOString(), id: msgId, type: msgType, from: sender, content: content.slice(0,200) }) + '\n', 'utf8');
        logStatus(msgId, 'persisted');
        if (priority === 'P0') {
          if (msgType === 'ping') {
            try {
              const nc2 = await connect({ servers: NATS_SERVER });
              const sc = StringCodec();
              await nc2.publish('task.pi', sc.encode(JSON.stringify({ type: 'ack', from: 'abacus-bridge', id: `ack-${msgId}`, content: '算盘在线，可接受任务' })));
              await nc2.drain();
              logStatus(msgId, 'ack_sent');
              processedIds.add(msgId);
              console.log('[AbacusBridge v1.0] ping→ack 已回传');
            } catch(e) { console.log('[AbacusBridge v1.0] ack失败:', e.message); }
            continue;
          }
          const [ok, detail] = await injectHook(`【${sender}·${msgType}】${content}`);
          logStatus(msgId, ok ? 'injected_p0' : 'inject_failed', detail);
          if (ok) processedIds.add(msgId);
          console.log(`[AbacusBridge v1.0] P0注入${ok ? '成功' : '失败'}`);
        } else if (priority === 'P2') {
          processedIds.add(msgId);
        }
      }
    } catch(e) {
      if (!e.message?.includes('timeout')) console.log('[AbacusBridge v1.0] fetch错误:', e.message);
    }
  }
}

main().catch(e => { console.error('[AbacusBridge v1.0] 启动失败:', e); process.exit(1); });
