#!/usr/bin/env bash
# 在 Linux 服务器上、IM 部署目录里运行一次：检查环境、建 venv、装 openctp-ctp、做一次登录自检
set -euo pipefail
cd "$(dirname "$0")"

echo "== 时区 / 时钟（程序按本机时间判断交易时段，必须是 Asia/Shanghai 且已对时）"
date; (timedatectl 2>/dev/null | grep -E "Time zone|synchronized") || true
if [ "$(date +%z)" != "+0800" ]; then echo "!! 时区不是 +0800：sudo timedatectl set-timezone Asia/Shanghai"; exit 1; fi

PY=${PY:-python3}
echo "== Python：$($PY -V 2>&1)（要求 ≥ 3.8；CentOS 7 自带 3.6 不够，先装 Miniconda 再用 PY=~/miniconda3/bin/python3 ./setup.sh）"
$PY -c 'import sys; sys.exit(0 if sys.version_info >= (3, 8) else 1)' || { echo "!! Python 版本太低"; exit 1; }
echo "   glibc：$(ldd --version | head -1)"

echo "== locale（CTP 动态库启动时要用；ssh 从 Mac 带来的 LC_CTYPE=UTF-8 在 Linux 上无效）"
export LANG=en_US.UTF-8 LC_ALL=en_US.UTF-8
if ! locale -a 2>/dev/null | grep -qi "zh_CN.gb18030" || ! locale -a 2>/dev/null | grep -qi "en_US.utf"; then
  echo "!! 缺语言包：sudo dnf install -y glibc-langpack-zh glibc-langpack-en"; exit 1
fi

[ -d venv ] || $PY -m venv venv
venv/bin/pip install -q --upgrade pip
venv/bin/pip install -q openctp-ctp
venv/bin/python -c "from openctp_ctp import tdapi, mdapi; print('openctp-ctp OK')"

mkdir -p run logs out_im ctp_flow_im
echo "== 网络：SimNow 前置"
for hp in 182.254.243.31:30001 182.254.243.31:30011; do
  h=${hp%:*}; p=${hp#*:}
  if timeout 3 bash -c "</dev/tcp/$h/$p" 2>/dev/null; then echo "   $hp 通"; else echo "!! $hp 不通（机房出口没开公网？）"; fi
done
echo "== 完成。下一步：./venv/bin/python autorun.py plan $(date +%Y%m%d)  看计划；按 README 做登录自检"
