<div align="center">

# IM Order Flow · 中证1000股指期货订单流日内交易框架

**Tick-level order-flow signals + CTP auto-execution + risk control + daily review for CSI 1000 index futures (CFFEX IM)**

从逐笔快照还原 **多开 / 空开 / 多平 / 空平**，识别"多头被清""空头回补""增仓突破"，
接 CTP 自动下单、本地止损、合规计数、企业微信推送，收盘后自动复盘"被拦掉的信号如果做了会怎样"。

[![CI](https://github.com/victorcai0922/im-orderflow/actions/workflows/ci.yml/badge.svg)](https://github.com/victorcai0922/im-orderflow/actions)
![Python](https://img.shields.io/badge/python-3.8%2B-blue)
![CTP](https://img.shields.io/badge/CTP-openctp--ctp%206.7-orange)
![Exchange](https://img.shields.io/badge/CFFEX-IM%20%E4%B8%AD%E8%AF%811000-red)
![License](https://img.shields.io/badge/license-MIT-green)

[中文快速开始](#快速开始5-分钟跑通-simnow) · [How it works](#how-it-works--信号逻辑) · [风控](#风控) · [部署到-linux](#部署到-linux-服务器systemd)

</div>

> ⚠️ **只用于研究和学习。** 默认连接 SimNow 仿真；实盘需要显式打开两道开关。期货交易有亏损风险，本项目不承诺任何收益，使用者自负盈亏。

---

## Why · 为什么做这个

K 线只告诉你价格怎么走，**订单流告诉你是谁在推**：同样是新低，是多头止损被清（往往是底），还是空头增仓（往往还要跌）？
CTP 只给 500ms 快照，没有逐笔方向。本框架用相邻快照的 **成交量 + 持仓变化 + 主动方向** 还原每一笔是开仓还是平仓、多还是空，
在此基础上做规则化信号，并把从信号到下单、风控、复盘的整条链路打通。

## Features · 功能

- 🔍 **逐笔还原**：成交量 / Δ持仓 / 买卖盘 → 多开、空开、多平、空平四类成交，大单识别
- 📐 **四类信号**：L1 多头被清后收回、S2 空头回补后回落（反转）；L2 / S1 均价同侧增仓突破（趋势）；外加均价回踩
- 🧮 **扣费盈亏比过滤**：中金所平今手续费万分之 2.3，扣完费盈亏比 < 1 的信号不做
- 🤖 **CTP 自动执行**：穿透式认证、结算确认、限价开仓 + 超时撤单、成交即挂止盈、本地止损 FAK 加滑点重试、14:55 强平、午休前平仓
- 🛡️ **风控**：持仓 / 开仓 / 报撤单预算、日亏损上限、**累计亏损上限**、连续止损、自成交防护、行情延迟、价格合理性、KILL 文件一键停
- 📋 **合规计数**：撤单、大额撤单、自成交、1 秒高频、信息量，贴近交易所程序化交易监管口径
- 🔁 **断点续跑**：盘中重启恢复当日盈亏、开仓数、报撤单计数和 σ，风控不清零
- ⏰ **守护进程**：按交易日历自动启停（节假日、夜盘有无自动判断），崩溃重启，systemd 部署
- 📊 **每日复盘**：成交明细 + **被拦信号回放**（每条过滤规则拦掉的信号合计盈亏，>0 说明拦错了）+ 运行异常 + 20 日累计
- 📲 **企业微信推送**：信号、成交、每笔结果、停机、通道错误

## How it works · 信号逻辑

```mermaid
flowchart LR
    A[CTP 行情快照<br/>500ms] --> B[逐笔还原<br/>多开/空开/多平/空平]
    B --> C{信号}
    C -->|新低处多平集中| L1[L1 布防 → 收回 → 做多]
    C -->|新高处空平集中| S2[S2 布防 → 回落 → 做空]
    C -->|均价上方 增仓破15分钟高| L2[L2 做多]
    C -->|均价下方 增仓破15分钟低| S1[S1 做空]
    L1 & S2 & L2 & S1 --> F[过滤<br/>扣费盈亏比 · 时间窗 · 量能/价差<br/>大势 · 偏离均价 · 合规]
    F --> E[下单器<br/>限价开仓 · 挂止盈 · 本地止损 · 强平]
    E --> R[日志 → daily_review 复盘]
```

| 信号 | 条件（简化） | 止损 | 目标 |
|---|---|---|---|
| **L1** | 创新低时 20 秒内多平占比 ≥ 40% 且有大单多平 → 布防；价格收回 ≥ 25 点且 30 秒内空平+多开占优 | 低点 − 缓冲 | 均价 / 均价 + σ |
| **S2** | L1 的镜像（空头回补冲高后回落） | 高点 + 缓冲 | 均价 / 均价 − σ |
| **L2** | 价在均价上方、5 分钟增仓 ≥ 阈值、多开/空开 ≥ 1.5、突破 15 分钟高 | max(均价−缓冲, 入场−25) | 入场 + max(σ, 30) |
| **S1** | L2 的镜像 | — | — |

IM 参数（`orderflow_core.py` → `PROFILES["im"]`）：每点 200 元、一跳 0.2，入场窗口 10:00–14:30，14:55 强平，不隔夜。

## 快速开始（5 分钟跑通 SimNow）

```bash
git clone https://github.com/victorcai0922/im-orderflow.git && cd im-orderflow
pip install -r requirements.txt          # macOS 用 openctp-ctp==6.7.7.*
cp im_simnow.example.json im_simnow.json # 填 SimNow 账号密码（在 simnow.com.cn 注册）

# 1) 只看信号，不下单
python im_orderflow.py signal --config im_simnow.json

# 2) 自动下单，但订单只写日志不发送
python im_trader.py trade --config im_simnow.json --env simnow --dry-run

# 3) SimNow 真实发单
python im_trader.py trade --config im_simnow.json --env simnow

# 离线回放录下来的 tick（程序运行时自动录到 out_im/ticks_*.csv）
python im_trader.py backtest --config im_simnow.json --csv out_im/ticks_IM2701_20261217.csv

# 收盘后复盘
python daily_review.py --root . --date 20261217
```

> Linux 上 CTP 动态库需要 `zh_CN.GB18030` locale（CentOS/RHEL：`glibc-langpack-zh`），并设置 `LANG=en_US.UTF-8`。

## 风控

| 参数（`trading` 段） | 默认（IM） | 说明 |
|---|---|---|
| `lots` / `max_position` | 1 / 1 | 每笔手数 / 最大持仓 |
| `max_daily_open` | 2 | 日内开仓手数上限 |
| `max_daily_loss` | 15000 | 日内净亏损（含费）到了不再开仓 |
| `max_total_loss` | 0（关） | 历史累计 + 今日净亏损到了不再开仓（实盘建议打开） |
| `max_consecutive_stops` | 3 | 连续止损次数 |
| `flatten_time` / `break_flatten` | 14:55 / 11:28 | 收盘强平 / 午休前平仓 |
| `allow_live` | false | 实盘总开关；实盘还需 `--env live --live-confirm <资金账号>` |

紧急停止：在运行目录 `touch KILL` → 撤单 + 平仓 + 停止开仓。

## 部署到 Linux 服务器（systemd）

见 [`deploy_im_linux/README.md`](deploy_im_linux/README.md)：`setup.sh` 建 venv 和自检，`im-autorun.service` 开机自启，
`autorun.py` 按交易日历在 08:55 拉起、15:00 平仓退出，`pull_from_server.sh` 每天把结果拉回本地复盘。

## 项目结构

```
orderflow_core.py     信号引擎：逐笔还原、信号、纸面跟踪、合规计数、CTP 行情（多品种 PROFILES，IM 为其一）
orderflow_trader.py   下单器：CTP 交易、执行状态机、风控、断点续跑、离线回放撮合
im_orderflow.py       IM 信号入口（只出信号）
im_trader.py          IM 下单入口
autorun.py            守护进程：交易日历、定时启停、崩溃重启、盘前任务
daily_review.py       每日复盘（成交、被拦信号回放、异常、累计）
trend_daily.py        大势标签（日线，Tushare）→ trend.json（IM 默认不启用大势过滤）
ec_notify.py          企业微信机器人推送
deploy_im_linux/      Linux 部署脚本与 systemd 服务
tests/                冒烟测试（无需账号）
```

## FAQ

- **为什么不用 tick 逐笔数据？** 国内期货 CTP 只推 500ms 快照（中金所同样），逐笔需要 Level-2 付费行情。本框架在快照上做还原，误差在"同一快照内多空同时开平"时存在，量大时属可接受范围。
- **能用在其他品种吗？** 可以。`orderflow_core.PROFILES` 里加一个品种（乘数、跳、手续费、阈值），再写两行入口文件即可；`calib` 子命令可用录到的 tick 给出阈值建议。
- **有回测收益曲线吗？** 有意不放。日内订单流对成交质量极其敏感，仿真结果不代表实盘，请用自己的 SimNow 运行和 `daily_review.py` 评估。

## Roadmap

- [ ] 订单流可视化面板（足迹图 / Δ持仓热力）
- [ ] 多品种组合风控
- [ ] Level-2 逐笔数据源适配

## Contributing

欢迎 Issue / PR：新品种参数、信号改进、Bug 修复。提 PR 前请 `pytest -q tests`。
**请勿在 Issue 里贴账号、密码、AuthCode、Webhook。**

如果这个项目对你有帮助，**点个 ⭐ Star** 是对作者最大的支持。

## Disclaimer

本项目仅供学习研究，不构成任何投资建议。程序化交易需遵守交易所及期货公司的程序化交易报备与监管要求。

## License

[MIT](LICENSE)
