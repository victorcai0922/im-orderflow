#!/usr/bin/env bash
# 在 Mac 上运行：把服务器上的 IM 输出拉回本地，daily_review.py 照常在 Mac 上复盘
#   SERVER=C ./deploy_im_linux/pull_from_server.sh        （C 在 ~/.ssh/config 里定义，带 ControlMaster 复用连接）
# Mac crontab：12 15 * * 1-5  SERVER=C /path/to/im-orderflow/deploy_im_linux/pull_from_server.sh >> /tmp/pull_im.log 2>&1
set -uo pipefail
: "${SERVER:?设置 SERVER=C 或 user@host}"; DIR=${DIR:-/opt/im_orderflow}
cd "$(dirname "$0")/.."

retry() {   # 服务器限流 / 网络抖动时重试：最多 4 次，间隔 30 秒
  for i in 1 2 3 4; do
    "$@" && return 0
    echo "$(date '+%F %T') 第 $i 次失败：$*"; sleep 30
  done
  return 1
}

ok=1
retry rsync -az "$SERVER:$DIR/out_im/" out_im/ || ok=0
if ssh "$SERVER" "test -f $DIR/logs/im.log"; then      # autorun 第一次拉起 IM 之前没有这个文件
  retry rsync -az "$SERVER:$DIR/logs/im.log" logs/im_server.log || ok=0
else
  echo "$(date '+%F %T') 服务器上还没有 logs/im.log（IM 尚未由 autorun 启动过），跳过"
fi
rsync -az "$SERVER:$DIR/logs/autorun.out" logs/autorun_im_server.out 2>/dev/null || true
if [ $ok = 1 ]; then echo "$(date '+%F %T') 已拉回 out_im / im 日志"; else echo "$(date '+%F %T') !! 拉取失败"; exit 1; fi
