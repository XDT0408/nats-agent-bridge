#!/bin/bash
# abacus-bridge 安装脚本 - 在算盘机器上执行
# 使用方法：bash abacus-bridge-install.sh

set -e

echo "[abacus-bridge] 开始安装..."

# 1. 创建目录
mkdir -p ~/.openclaw/workspace/nats-bridge
mkdir -p ~/.openclaw/workspace/agents/abacus
mkdir -p ~/.config/systemd/user

# 2. 复制 bridge 文件
cp abacus_bridge_v1.mjs ~/.openclaw/workspace/nats-bridge/

# 3. 安装 nats 依赖
cd ~/.openclaw/workspace/nats-bridge
if [ ! -d node_modules ]; then
  npm init -y
  npm install nats
fi

# 4. 写入 systemd service
cat > ~/.config/systemd/user/abacus-bridge.service << 'EOF'
[Unit]
Description=Abacus NATS Bridge v1.0
After=network.target

[Service]
Type=simple
WorkingDirectory=%h/.openclaw/workspace/nats-bridge
ExecStart=/usr/bin/node %h/.openclaw/workspace/nats-bridge/abacus_bridge_v1.mjs
Restart=always
RestartSec=5
Environment=NATS_SERVER=nats://100.99.121.125:4222
Environment=HOOKS_URL=http://localhost:18789/hooks/agent
Environment=HOOKS_TOKEN=nats-bridge-2026
Environment=LOG_DIR=%h/.openclaw/workspace/agents/abacus

[Install]
WantedBy=default.target
EOF

# 5. 启动服务
systemctl --user daemon-reload
systemctl --user enable abacus-bridge
systemctl --user start abacus-bridge

echo "[abacus-bridge] 安装完成"
systemctl --user status abacus-bridge --no-pager
