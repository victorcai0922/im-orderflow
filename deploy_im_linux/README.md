# IM 订单流迁到 Linux 服务器

IM 单独在服务器上跑（自己一个 autorun 守护进程，只启停 IM）；Mac 上的 autorun 继续跑商品，复盘仍在 Mac。

## 1. 服务器准备（一次）
要求：Asia/Shanghai 时区且已对时（chrony）、Python ≥ 3.8、能访问 SimNow 前置 182.254.243.31:30001/30011。
CentOS 7 自带 Python 3.6 不够：装 Miniconda（glibc 2.17 要选老版本安装包），再 `PY=~/miniconda3/bin/python3 ./setup.sh`。

## 2. 从 Mac 同步代码
    cd /path/to/im-orderflow
    SERVER=user@host DIR=/opt/im_orderflow ./deploy_im_linux/push_to_server.sh
同步的文件：orderflow_core.py orderflow_trader.py im_trader.py ec_notify.py autorun.py im_simnow.json trend.json
+ 本目录的 autorun.json（只含 IM）、setup.sh、im-autorun.service、run/calendar.json。

## 3. 服务器上安装 + 自检（夜间做，IM 没有夜盘，不和 Mac 抢）
    sudo dnf install -y glibc-langpack-zh glibc-langpack-en      # CTP 库需要 zh_CN.GB18030 locale
    export LANG=en_US.UTF-8 LC_ALL=en_US.UTF-8                   # 手动运行前都要有（systemd 服务里已设置）
    cd /opt/im_orderflow && ./setup.sh
    ./venv/bin/python im_trader.py trade --config im_simnow.json --env simnow --dry-run
看到登录、结算确认、查到合约、查持仓后 Ctrl+C。
    ./venv/bin/python autorun.py plan 20261210     # 应只显示 im 日盘 08:55→15:00

## 4. 切换（顺序不能反：同一 SimNow 账户两边都启动 = 重复下单 / 互相踢下线）
1. Mac：autorun.json 里 "im" 改成 "enabled": false（守护进程 15 秒内生效，不用重启）
2. Mac：确认 `python autorun.py status` 里 im 显示"停用 未运行"
3. 服务器：改 im-autorun.service 的 User，然后
       sudo cp im-autorun.service /etc/systemd/system/ && sudo systemctl daemon-reload
       sudo systemctl enable --now im-autorun
       ./venv/bin/python autorun.py status
回滚：服务器 `sudo systemctl disable --now im-autorun`（确认 im_trader 已退出），再把 Mac 的 im 改回 true。

## 5. 每天把结果拉回 Mac
Mac crontab（15:12，在 15:20 复盘之前）：
    12 15 * * 1-5  SERVER=user@host /path/to/im-orderflow/deploy_im_linux/pull_from_server.sh >> /tmp/pull_im.log 2>&1
需要 Mac 能免密 ssh 到服务器（ssh-copy-id）。

## 注意
- 代码改动后在 Mac 上重跑 push_to_server.sh；守护进程会在下个时段用新代码起 IM（改 autorun.py 本身要 `sudo systemctl restart im-autorun`）。
- 交易日历缓存只到 2026-12-31：2027 年节假日要么在服务器装 akshare（venv/bin/pip install akshare），要么把春节等日期补进 autorun.json 的 holidays。
- IM2612 12-18 到期：换月时改 im_simnow.json 的 instrument / spread_leg，再 push。
