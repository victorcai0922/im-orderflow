#!/usr/bin/env bash
# 在 Mac 上运行：把 IM 需要的代码和配置同步到服务器（不动服务器上的 out_im / logs / run / venv）
#   SERVER=user@host DIR=/opt/im_orderflow ./deploy_im_linux/push_to_server.sh
set -euo pipefail
: "${SERVER:?设置 SERVER=user@host}"; DIR=${DIR:-/opt/im_orderflow}
cd "$(dirname "$0")/.."
ssh "$SERVER" "mkdir -p $DIR/run"
rsync -av orderflow_core.py orderflow_trader.py im_trader.py ec_notify.py autorun.py im_simnow.json trend.json \
      deploy_im_linux/setup.sh deploy_im_linux/im-autorun.service "$SERVER:$DIR/"
rsync -av deploy_im_linux/autorun.json "$SERVER:$DIR/autorun.json"
rsync -av run/calendar.json "$SERVER:$DIR/run/calendar.json"
echo "已同步到 $SERVER:$DIR（代码改动后重跑本脚本；守护进程会在下个时段用新代码启动 IM）"
