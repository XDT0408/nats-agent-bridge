#!/bin/bash
# muse-bridge 安装脚本 - 在墨客 WSL 上执行
# 使用方法：bash muse-bridge-install.sh

set -e

echo "[muse-bridge] 开始安装..."

# 1. 创建目录
mkdir -p ~/.openclaw/workspace/nats-bridge
mkdir -p ~/.openclaw/workspace/agents/muse
mkdir -p ~/.config/systemd/user

# 2. 复制 bridge 文件（从 Pi 复制或手动放置）
# 假设文件已经在当前目录
cp muse_bridge_v1.mjs ~/.openclaw/workspace/nats-bridge/

# 3. 安装 nats 依赖
cd ~/.openclaw/workspace/nats-bridge
if [ ! -d node_modules ]; then
  npm init -y
  npm install nats
fi

# 4. 写入 systemd service
cat > ~/.config/systemd/user/muse-bridge.service << 'EOF'
[Unit]
Description=Muse NATS Bridge v1.0
After=network.target

[Service]
Type=simple
WorkingDirectory=/root/.openclaw/workspace/nats-bridge
ExecStart=/usr/bin/node /root/.openclaw/workspace/nats-bridge/muse_bridge_v1.mjs
Restart=always
RestartSec=5
Environment=NATS_SERVER=nats://100.99.121.125:4222
Environment=HOOKS_URL=http://localhost:18789/hooks/agent
Environment=HOOKS_TOKEN=nats-bridge-2026
Environment=LOG_DIR=/root/.openclaw/workspace/agents/muse

[Install]
WantedBy=default.target
EOF

# 5. 启动服务
systemctl --user daemon-reload
systemctl --user enable muse-bridge
systemctl --user start muse-bridge

echo "[muse-bridge] 安装完成"
systemctl --user status muse-bridge --no-pager
