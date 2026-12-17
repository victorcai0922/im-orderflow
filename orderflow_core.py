#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
订单流信号 公共模块（欧线 EC / 生猪 LH 共用）—— 只出信号，不下单

由 ec_orderflow.py 抽出，品种差异全部放在 PROFILES 里：
  - 合约乘数、最小变动价位、价格小数位、手续费
  - 点数类阈值（收回点数、止损缓冲、最小目标……）与量能类阈值（大单、1分钟量、Δ持仓）
  - 现货锚（EC = SCFIS；LH = 现货均价），交易所日内开仓限额
其余逻辑（逐笔还原、四类信号、纸面跟踪、合规计数、CTP 连接与穿透式认证）两边完全一致，改一处两边生效。

品种入口：im_orderflow.py（profile="im"，中金所中证1000股指期货，09:30-11:30 / 13:00-15:00）。

夜盘品种（配置了 night_no_new_after 的品种，目前为棕榈油、甲醇、LPG、镍）：
  - 交易日 = 前一晚夜盘 21:00-23:00 + 当天日盘，均价/日内高低点/全天持仓变化/信号与止损计数都按交易日累计
    （与交易所口径一致：CTP 快照的累计成交量、成交额、最高最低价本就从夜盘开盘算起）
  - 每个时段收盘前都强平、不留过时段：夜盘 22:50 后不新开、22:55 强平（镍夜盘到 01:00：00:50 / 00:55）；日盘 14:50 / 14:55
  - 输出文件、当日状态按"交易日"命名（20:00 以后启动 → 下一个工作日）；交易日切换时程序自动退出

本模块新增（相对原 ec_orderflow.py）：
  - 登录接口版本兼容：openctp-ctp 6.7.11（Linux/Windows）ReqUserLogin(req, id)，
    6.7.7（macOS）ReqUserLogin(req, id, 0, "")，自动识别
  - 行情来源 --source td：走交易前置（穿透式认证 → 登录 → 结算确认）轮询深度行情快照，
    用于只有交易前置权限的情况；快照比 md 稀疏（约 每合约 N 秒一笔）
  - calib 子命令：用录制的 ticks 统计量能/价差/振幅分位数，给出该品种阈值建议
  - 企业微信推送（可选）：配置 "notify_webhook": "<机器人 Webhook 地址>"，或与欧线共用 "notify" 段
    （同目录有 ec_notify.py 时直接用它）。推送：可执行信号；下单器还推送开仓/平仓成交、每笔结果、
    止盈单被拒、停机、交易通道错误
"""
import argparse
import copy
import csv
import json
import math
import os
import sys
import threading
import time
from collections import defaultdict, deque
from datetime import date, datetime

INVALID = 1e300  # CTP 无效价为 DBL_MAX


def ok(x):
    return x is not None and abs(x) < INVALID and x == x


# ============ 品种参数 ============
# 所有点数类参数单位均为"价格点"（EC 0.1 一跳，LH 5 一跳）
PROFILES = {
    # ---- 中金所 中证1000股指期货 IM：09:30-11:30、13:00-15:00，无夜盘；09:25 集合竞价 ----
    "im": dict(
        name="中证1000股指", exchange="CFFEX", default_inst="IM2612", default_leg="IM2703",
        cfg=dict(
            multiplier=200,         # 每点 200 元
            tick=0.2,
            px_dec=1,
            day_open="09:30:00",
            day_sessions=[["09:30:00", "11:30:00"], ["13:00:00", "15:00:00"]],
            # 点数阈值按 ~7000 点、日内振幅常超 200 点（约 3%）设初值；量能阈值按主力日成交 15~25 万手设初值；
            # 录满一周 tick 后用 calib 校准
            big_print=20,
            min_vol_per_min=150,
            max_spread=1.0,         # 5 跳
            oi_trend=300,
            flush_win=20,
            flush_share=0.4,
            reclaim=25.0,           # ≈0.35%
            arm_window=120,
            hl_lookback=900,
            stop_buf=12.0,
            l2_stop_max=25.0,
            s1_ratio=2.0,
            l2_ratio=1.5,
            min_target=30.0,
            t1_min_gap=2.0,
            regime_min_doi=80,
            l2_need_day_oi=False,
            cooldown=300,
            max_stops=3,
            print_every=15,
            # 中金所股指：开仓 成交金额万分之 0.23，平今 万分之 2.3（日内来回约 1.8 点 ≈ 9 跳），平昨同开仓
            fee_open=0.000023,
            fee_close_today=0.00023,
            fee_close_yday=0.000023,
            broker_fee_per_side=0.0,
            lots=1,
            min_net_rr=1.0,
            spot=0.0,               # 中证1000 现货指数（点；0 = 不启用）
            min_spot_gap=0.0,
            no_new_before="10:00:00",   # 入场窗口 10:00-14:30（与 IM 日内策略一致）
            no_new_after="14:30:00",    # 14:55 仍按时强平
            max_signals_per_day=10,
            daily_open_limit=0,
            open_limit_warn=0.8,
        ),
        anchor_key="spot", anchor_gap_key="min_spot_gap", anchor_name="现货指数",
        # 中金所股指单个品种日内开仓超过 500 手视为过度交易（以中金所最新规定为准）
        open_limits=[("2023-01-01", {"*": 500})],
    ),
}

TREND_FILTER_KEYS = {"trend_block_chase", "counter_rr", "chase_max_z", "am_no_new_after", "ref_price", "auto_scale",
                     "pullback", "pullback_live", "pb_run_min", "pb_k_in", "pb_k_stop", "pb_max_per_session"}
# 趋势日回踩 L3/S3（12-02 起，影子信号：只写 signals / features，不下单）
#   趋势日：最近 pb_run_min 分钟收盘都在均价同侧，且 30 分钟内创过日内新高/新低
#   入场：价格回到 均价 ~ 均价 ± pb_k_in·σ；止损 均价 ∓ pb_k_stop·σ；不设固定目标，持有到收盘前（研究口径）
#   10-29~12-02 tick 回测（45 分钟 / 0.8σ / 0.5σ）：IM 7 笔 +37,770（集中在 11-24、11-27）
PULLBACK_DEFAULTS = dict(pullback=True, pullback_live=False, pb_run_min=45, pb_k_in=0.8, pb_k_stop=0.5,
                         pb_max_per_session=2)
SCALE_KEYS = ("reclaim", "stop_buf", "l2_stop_max", "min_target", "t1_min_gap")


# 品种 -> (trend.json 里的品种键, 板块键)
TREND_KEYS = {"im": ("im", "index")}
TREND_ZH = dict(up="上涨", down="下跌", neutral="中性")


# trend.json 过期天数（自然日，按交易日计算）：超过即视为过期，大势过滤停用。daily_review.py 的过期提示也用这个值
TREND_MAX_AGE_DAYS = 5


def load_trend(profile, path="trend.json", max_age_days=TREND_MAX_AGE_DAYS, log=print):
    """读 trend_daily.py 生成的大势标签；文件不存在或太旧返回 None（信号照常，只是不标大势）"""
    if not path or not os.path.exists(path):
        log(f"大势标签：未找到 {path}（先跑 python trend_daily.py；不影响交易）")
        return None
    try:
        with open(path, encoding="utf-8") as f:
            d = json.load(f)
        age = (trading_day() - datetime.strptime(d["data_date"], "%Y%m%d").date()).days
    except Exception as e:
        log(f"大势标签读取失败（不影响交易）: {e}")
        return None
    if age > max_age_days:
        log(f"大势标签：{path} 数据日 {d['data_date']} 已过 {age} 天，忽略（请重新跑 trend_daily.py）")
        return None
    pk, sk = TREND_KEYS.get(profile, (profile, None))
    p, sec = d.get("products", {}).get(pk), d.get("sectors", {}).get(sk) if sk else None
    t = dict(prod=p["label"] if p else None, sec=sec["label"] if sec else None,
             sec_name=sec["name"] if sec else "", date=d["data_date"])
    flt = PROFILES[profile]["cfg"].get("trend_block_chase")
    log(f"大势标签（数据日 {t['date']}）：品种 {TREND_ZH.get(t['prod'], '无')}"
        + (f"，{t['sec_name']}板块 {TREND_ZH.get(t['sec'], '无')}" if sec else "")
        + ("（逆势不追 L2/S1；逆势 L1/S2 要求更高盈亏比）" if flt else "（只标注信号，不拦截）"))
    return t


def trend_align(side, label):
    if not label:
        return ""
    if label == "neutral":
        return "中性"
    return "顺势" if (label == "up") == (side > 0) else "逆势"


def resolve_open_limit(profile, inst, today=None):
    today = (today or trading_day()).isoformat()
    lim = 0
    for since, table in PROFILES[profile]["open_limits"]:
        if today >= since:
            lim = table.get(inst.lower(), table.get("*", 0))
    return lim


# ============ 交易日 / 时段 ============
def is_night(hms):
    """夜盘时段的时间戳（20:00 之后，或凌晨 03:00 之前）"""
    h = hms[:8]
    return h >= "20:00:00" or h < "03:00:00"


def open_append(path):
    """追加打开 CSV 记录文件。上次进程被强杀（kill / 断电）时文件可能停在半行，
    先补一个换行，免得新数据接在半行后面拼成一条坏行（12-10 IM 10:06 卡死后重启，ticks 第 8674 行 21 列）"""
    f = open(path, "a", newline="", encoding="utf-8")
    if f.tell() > 0:
        with open(path, "rb") as r:
            r.seek(-1, os.SEEK_END)
            if r.read(1) != b"\n":
                f.write("\n")
    return f


def trading_day(dt=None):
    """交易日：20:00 以后（夜盘）算下一个工作日；周五夜盘 → 下周一。节假日前交易所不开夜盘，无需特殊处理"""
    from datetime import timedelta
    dt = dt or datetime.now()
    d = dt.date()
    if dt.hour >= 20:
        d += timedelta(days=1)
    while d.weekday() >= 5:
        d += timedelta(days=1)
    return d


def tday_str(dt=None):
    return trading_day(dt).strftime("%Y%m%d")


def night_norm(hms):
    """夜盘跨午夜的时间排序用：00:00-02:59 记成 24:00-26:59，21:00 → 00:50 才能直接比较大小"""
    h = hms[:8]
    return f"{int(h[:2]) + 24:02d}{h[2:]}" if h < "03:00:00" else h


COMMODITY_SESSIONS = (("09:00:00", "10:15:00"), ("10:30:00", "11:30:00"), ("13:30:00", "15:00:00"))


def pre_open(hms, day_open="09:00:00"):
    """非连续交易时段的快照（开盘前推送、集合竞价、收盘后推送）：03:00-开盘、15:00:01-20:59。
    商品期货开盘 09:00；中金所股指 09:30（09:25 集合竞价的快照也在这里被排除）"""
    h = hms[:8]
    return "03:00:00" <= h < day_open or "15:00:01" <= h < "20:59:00"


def in_session(hms, night_end="", day_sessions=None):
    """连续交易时段内（不含各时段收盘那一刻的快照）。night_end 为空 = 不做夜盘；
    day_sessions 默认商品期货时段，中金所股指为 09:30-11:30、13:00-15:00"""
    h = hms[:8]
    if any(a <= h < b for a, b in (day_sessions or COMMODITY_SESSIONS)):
        return True
    return bool(night_end) and "21:00:00" <= night_norm(h) < night_norm(night_end)


def plus30(hms):
    """开盘时间 + 30 秒（判断"盘中启动"用）"""
    h, m, _ = hms.split(":")
    return f"{h}:{m}:30"


def past_cutoff(hms, day_cut, night_cut="", day_open="09:00:00"):
    """是否已过本时段的截止时间（不新开 / 强平）。
    日盘：hms >= day_cut；15:00-21:00 无交易时段 → 视为已过；
    夜盘：未配置 night_cut 的品种（不做夜盘）一律视为已过；配置了则按跨午夜排序比较
    （棕榈油 22:50：过午夜一律已过；镍 00:50：23:30 未过、00:50 已过）"""
    h = hms[:8]
    if "15:00:00" <= h < "21:00:00" or "03:00:00" <= h < day_open:   # 收盘后 / 开盘前，没有连续交易
        return True
    if is_night(h):
        if not night_cut:
            return True
        return night_norm(h) >= night_norm(night_cut)
    return h >= day_cut


def md_lag(s):
    """本地收到快照的时刻 − 交易所时间戳（秒，含本地时钟误差）。只对实盘快照有意义（ts = 本地接收时间）"""
    try:
        h, m, rest = s.hms.split(":")
        ex = int(h) * 3600 + int(m) * 60 + float(rest)
    except (ValueError, AttributeError):
        return 0.0
    lt = datetime.fromtimestamp(s.ts)
    d = lt.hour * 3600 + lt.minute * 60 + lt.second + lt.microsecond / 1e6 - ex
    return (d + 43200) % 86400 - 43200


def disable_quickedit(log=print):
    """Windows 控制台"快速编辑模式"：鼠标在窗口里点一下/选中文字，程序的下一次 print 就会卡住，
    直到按 Esc/回车。打印发生在 CTP 回调线程里 → 行情停更、止损不动、回报积压、心跳超时断线（8193）。
    启动时关掉它（只影响本窗口）"""
    if os.name != "nt":
        return
    try:
        import ctypes
        k32 = ctypes.windll.kernel32
        h = k32.GetStdHandle(-10)                       # STD_INPUT_HANDLE
        mode = ctypes.c_uint32()
        if k32.GetConsoleMode(h, ctypes.byref(mode)):
            new = (mode.value & ~0x0040) | 0x0080       # 去掉 ENABLE_QUICK_EDIT_MODE，保留 EXTENDED_FLAGS
            if new != mode.value and k32.SetConsoleMode(h, new):
                log("已关闭控制台快速编辑模式（防止点击窗口导致程序暂停）")
    except Exception as e:
        log(f"关闭控制台快速编辑模式失败（不影响运行）: {e}")


class DayLock:
    """同一合约同一输出目录只允许一个进程（夜盘程序跑到次日日盘时，防止 08:50 计划任务再起一个重复下单）。
    用心跳文件实现（跨平台；Windows 上不能用 os.kill(pid, 0) 探活）"""

    def __init__(self, out, inst, stale=30):
        self.path = os.path.join(out, f"RUNNING_{inst}.lock")
        if os.path.exists(self.path) and time.time() - os.path.getmtime(self.path) < stale:
            raise SystemExit(f"{inst} 已有程序在运行（{self.path} {stale} 秒内有心跳）。"
                             f"确认没有其他进程后删除该文件再启动")
        self.beat()

    def beat(self):
        with open(self.path, "w") as f:
            f.write(f"{os.getpid()} {datetime.now():%Y-%m-%d %H:%M:%S}\n")

    def release(self):
        try:
            os.remove(self.path)
        except OSError:
            pass


# ============ 逐笔还原 ============
class Snap:
    __slots__ = ("ts", "last", "vol", "oi", "turn", "bid", "ask", "bidv", "askv", "hms", "hi", "lo", "preoi")

    def __init__(self, ts, last, vol, oi, turn, bid, ask, bidv, askv, hms, hi=None, lo=None, preoi=None):
        self.ts, self.last, self.vol, self.oi, self.turn = ts, last, vol, oi, turn
        self.bid, self.ask, self.bidv, self.askv, self.hms = bid, ask, bidv, askv, hms
        self.hi, self.lo = hi, lo      # 交易所给的当日最高/最低（实时行情有；回放 CSV 没有）
        self.preoi = preoi             # 昨收持仓（PreOpenInterest），算全天持仓变化用


class Trade:
    __slots__ = ("ts", "hms", "price", "vol", "doi", "opn", "cls", "side", "kind")


def classify(prev: Snap, cur: Snap, last_side: int):
    dv = int(round(cur.vol - prev.vol))
    if dv <= 0:
        return None, last_side
    doi = int(round(cur.oi - prev.oi))
    p = cur.last
    side = 0
    if ok(prev.ask) and p >= prev.ask - 1e-9:
        side = 1
    elif ok(prev.bid) and p <= prev.bid + 1e-9:
        side = -1
    elif ok(prev.ask) and ok(prev.bid):
        mid = (prev.ask + prev.bid) / 2
        side = 1 if p > mid else (-1 if p < mid else 0)
    if side == 0:
        side = 1 if p > prev.last else (-1 if p < prev.last else last_side or 1)

    t = Trade()
    t.ts, t.hms, t.price, t.vol, t.doi = cur.ts, cur.hms, p, dv, doi
    t.opn, t.cls, t.side = dv + doi, dv - doi, side
    if doi >= dv:
        t.kind = "双开"
    elif doi <= -dv:
        t.kind = "双平"
    elif doi > 0:
        t.kind = "多开" if side > 0 else "空开"
    elif doi < 0:
        t.kind = "空平" if side > 0 else "多平"
    else:
        t.kind = "多换" if side > 0 else "空换"
    return t, side


# ============ 引擎 ============
class Paper:
    def __init__(self, sig, side, entry, stop, t1, t2, ts):
        self.sig, self.side, self.entry, self.stop = sig, side, entry, stop
        self.t1, self.t2, self.ts, self.hit_t1, self.done = t1, t2, ts, False, False


FEAT_FIELDS = [
    "day", "hms", "inst", "sig", "side", "entry", "stop", "t1", "t2",
    "risk_t", "t1_t", "cost_t", "net_rr", "night",
    "vwap", "sd_t", "z", "dvw_t", "ret5_t",
    "day_rng_t", "pos_rng", "dhi_t", "dlo_t", "hi15_t", "lo15_t", "rng15_t",
    "spread_t", "vol1", "vol5", "doi1", "doi5", "lo5", "so5", "lc5", "sc5",
    "fvol", "flo", "fso", "flc", "fsc", "fbig_lc", "fbig_sc",
    "vol30", "dom30", "day_doi", "oi", "day_vol",
    "trend_p", "trend_s", "align_p", "align_s", "blocked", "executed",
]


class Engine:
    def __init__(self, inst, cfg, log_dir=".", profile="im"):
        self.inst, self.c = inst, cfg
        self.prof = PROFILES[profile]
        self.trend = None              # 大势标签（load_trend 的结果；None = 不标注）
        self.d = int(cfg.get("px_dec", 1))   # 价格小数位
        self.prev = None
        self.last_side = 0
        self.trades = deque()          # 5 分钟
        self.prices = deque()          # (ts, price) 15 分钟
        self.day_hi = -math.inf
        self.day_lo = math.inf
        self.vwap = None
        self.sig_sd = 0.0
        self.base_turn = self.base_vol = None
        self.sum_vp2 = 0.0
        self.sum_vp = 0.0
        self.sum_v = 0.0
        self.armed_L1 = None           # (flush_low, ts)
        self.armed_S2 = None           # (spike_high, ts)
        self.last_sig = {}
        self.papers = []
        self.stops = 0
        self.n_exec = 0
        self.opened_lots = 0
        self.paper_pnl = 0.0
        self.ext_block = None     # 外部拦截（合规监控）：callable(inst) -> [原因]
        self.ext_status = None    # 外部状态行：callable(inst) -> str
        self.on_exec = None       # 可执行信号回调（交易模块）：callable(dict)
        self.notify = None        # 推送器：.send(title, lines, level)，见 make_notifier
        self.muted = False
        self.late_start = False
        self.oi0 = None
        self.t0 = None
        self.last_print = 0
        self.cur = None
        day = tday_str()
        self.sig_f = open(os.path.join(log_dir, f"signals_{inst}_{day}.csv"), "a", newline="", encoding="utf-8")
        self.sig_w = csv.writer(self.sig_f)
        # 特征记录：每个候选信号（含被拦下的）记一行完整特征数值，供以后训练"信号好坏"模型（只记录，不影响交易）
        fp = os.path.join(log_dir, f"features_{inst}_{day}.csv")
        new = not os.path.exists(fp) or os.path.getsize(fp) == 0
        self.feat_f = open(fp, "a", newline="", encoding="utf-8")
        self.feat_w = csv.DictWriter(self.feat_f, fieldnames=FEAT_FIELDS)
        if new:
            self.feat_w.writeheader()
        self._ctx = None

    def f(self, x):
        return f"{x:.{self.d}f}"

    # ---- 滚动统计 ----
    def window(self, sec):
        now = self.cur.ts
        agg = dict(vol=0, doi=0, buy=0, sell=0, 多开=0, 空开=0, 多平=0, 空平=0,
                   多换=0, 空换=0, 双开=0, 双平=0, big_多平=0, big_空平=0)
        for t in reversed(self.trades):
            if now - t.ts > sec:
                break
            agg["vol"] += t.vol
            agg["doi"] += t.doi
            agg["buy" if t.side > 0 else "sell"] += t.vol
            agg[t.kind] += t.vol
            if t.vol >= self.c["big_print"] and t.kind in ("多平", "空平"):
                agg["big_" + t.kind] = max(agg["big_" + t.kind], t.vol)
        return agg

    def hl(self, sec, exclude=5):
        now = self.cur.ts
        hi, lo = -math.inf, math.inf
        for ts, p in self.prices:
            if now - ts > sec:
                continue
            if now - ts < exclude:
                continue
            hi, lo = max(hi, p), min(lo, p)
        return hi, lo

    def _first_snap_night(self, s):
        """夜盘品种的首个快照：交易所最高/最低本就是交易日（含夜盘）区间，可以直接用；
        但 15:00-20:59 推来的是上一交易日的收盘快照，不能用。正在交易的时段中途启动 → 预热"""
        h = s.hms[:8]
        if ok(s.hi) and ok(s.lo) and s.hi >= s.lo > 0 and not ("15:00:00" <= h < "20:59:00"):
            self.day_hi, self.day_lo = s.hi, s.lo
            self.info(f"交易日区间按交易所 {self.f(s.lo)}-{self.f(s.hi)}（含夜盘）")
        wall = datetime.fromtimestamp(s.ts).strftime("%H:%M:%S")
        gap = abs((datetime.strptime(wall, "%H:%M:%S") - datetime.strptime(h, "%H:%M:%S")).total_seconds())
        fresh = min(gap, 86400 - gap) < 300
        night_end = night_norm(self.c.get("night_end", "23:00:00"))
        if fresh and (("21:00:30" <= night_norm(h) < night_end) or (plus30(self.c.get("day_open", "09:00:00")) <= h < "15:00:00")):
            self.late_start = True
            self.info(f"盘中启动（{h}）：预热期前 5 分钟不出可执行信号，前 {self.c['hl_lookback'] // 60} 分钟不出 L2/S1")

    # ---- 主入口 ----
    def on_snap(self, s: Snap):
        if not ok(s.last) or s.vol <= 0:
            return
        self.cur = s
        if self.prev is None:
            self.prev = s
            self.base_vol, self.base_turn = s.vol, s.turn
            self.oi0 = s.preoi if ok(s.preoi) and s.preoi > 0 else s.oi   # 全天持仓变化的基准
            self.t0 = s.ts
            self._auto_scale(s)
            if self.c.get("night_no_new_after"):
                self._first_snap_night(s)
            elif ok(s.hi) and ok(s.lo) and s.hi >= s.lo > 0 and s.hms[:8] > plus30(self.c.get("day_open", "09:00:00")) \
                    and not pre_open(s.hms, self.c.get("day_open", "09:00:00")):
                # 盘中启动：日内高低点用交易所当日最高/最低，避免把"启动后的低点"当成"日内新低"去布防 L1/S2
                self.day_hi, self.day_lo = s.hi, s.lo
                self.late_start = True
                self.info(f"盘中启动：日内区间按交易所当日 {self.f(s.lo)}-{self.f(s.hi)}；"
                          f"预热期：前 5 分钟不出可执行信号，前 {self.c['hl_lookback'] // 60} 分钟不出 L2/S1"
                          f"（15 分钟高低点与 5 分钟统计未攒满）")
            return
        if pre_open(s.hms, self.c.get("day_open", "09:00:00")):
            # 开盘前/收盘后推送的快照（如夜盘品种 08:59 的快照，成交量可能比昨夜最后一笔大）不是盘中成交，
            # 只当作下一笔的基准，不拿来分类、不出信号
            self.prev = s
            return
        t, self.last_side = classify(self.prev, s, self.last_side)
        self.prev = s
        if s.vol > 0 and ok(s.turn) and s.turn > 0:     # 交易所口径：交易日均价（夜盘品种含夜盘）
            # 郑商所 CTP 行情的成交额不乘合约乘数（成交额/成交量 = 价格），其他交易所乘了
            self.vwap = s.turn / (s.vol * self.c.get("turnover_mult", self.c["multiplier"]))
        if t:
            self.trades.append(t)
            self.sum_v += t.vol
            self.sum_vp += t.vol * t.price
            self.sum_vp2 += t.vol * t.price * t.price
            m = self.sum_vp / self.sum_v
            var = self.sum_vp2 / self.sum_v - m * m
            self.sig_sd = math.sqrt(var) if var > 0 else 0.0
        while self.trades and s.ts - self.trades[0].ts > 300:
            self.trades.popleft()
        self.prices.append((s.ts, s.last))
        while self.prices and s.ts - self.prices[0][0] > self.c["hl_lookback"]:
            self.prices.popleft()
        new_lo = s.last < self.day_lo
        new_hi = s.last > self.day_hi
        self.day_hi, self.day_lo = max(self.day_hi, s.last), min(self.day_lo, s.last)

        self.track_papers(s)
        self.detect(s, t, new_lo, new_hi)
        if s.ts - self.last_print >= self.c["print_every"]:
            self.print_state()
            self.last_print = s.ts

    # ---- 信号 ----
    def detect(self, s, t, new_lo, new_hi):
        c, f = self.c, self.f
        w1, w5 = self.window(60), self.window(300)
        wf = self.window(c["flush_win"])
        spread = (s.ask - s.bid) if ok(s.ask) and ok(s.bid) else 0
        tradable = w1["vol"] >= c["min_vol_per_min"] and spread < c["max_spread"] + 1e-9
        paused = os.path.exists("PAUSE")
        p, vw = s.last, self.vwap or s.last
        tg, gap1 = c["min_target"], c["t1_min_gap"]

        if (new_lo or p <= self.day_lo + 2 * c["tick"]) and wf["vol"] > 0:
            if wf["多平"] / wf["vol"] >= c["flush_share"] and wf["多平"] >= wf["空开"] \
                    and wf["big_多平"] >= c["big_print"]:
                if not self.armed_L1 or self.day_lo < self.armed_L1[0]:
                    self.armed_L1 = (self.day_lo, s.ts)
                    self.info(f"L1 布防：多头被清 低点 {f(self.day_lo)}（{c['flush_win']}秒内多平 {wf['多平']}/"
                              f"{wf['vol']} 手，空开 {wf['空开']}，最大单笔多平 {wf['big_多平']}）")
        if (new_hi or p >= self.day_hi - 2 * c["tick"]) and wf["vol"] > 0:
            if wf["空平"] / wf["vol"] >= c["flush_share"] and wf["空平"] >= wf["多开"] \
                    and wf["big_空平"] >= c["big_print"]:
                if not self.armed_S2 or self.day_hi > self.armed_S2[0]:
                    self.armed_S2 = (self.day_hi, s.ts)
                    self.info(f"S2 布防：空头回补 高点 {f(self.day_hi)}（{c['flush_win']}秒内空平 {wf['空平']}/"
                              f"{wf['vol']} 手，多开 {wf['多开']}）")

        cands = []
        self._ctx = dict(w1=w1, w5=w5, wf=wf, spread=spread)
        pb = self._pullback(s, p, vw)
        if pb:
            cands.append(pb)
        if self.armed_L1:
            lo, ts0 = self.armed_L1
            if s.ts - ts0 > c["arm_window"]:
                self.armed_L1 = None
            elif p >= lo + c["reclaim"]:
                w30 = self.window(30)
                if w30["空平"] + w30["多开"] > w30["多平"] + w30["空开"]:
                    stop = lo - c["stop_buf"]
                    t1 = vw if vw > p + gap1 else vw + self.sig_sd
                    cands.append(("L1", 1, p, stop, t1, t1 + self.sig_sd,
                                  f"多头被清后收回 +{f(p - lo)}，30秒内空平+多开占优"))
                    self.armed_L1 = None
        if self.armed_S2:
            hi, ts0 = self.armed_S2
            if s.ts - ts0 > c["arm_window"]:
                self.armed_S2 = None
            elif p <= hi - c["reclaim"]:
                w30 = self.window(30)
                if w30["多平"] + w30["空开"] > w30["空平"] + w30["多开"]:
                    stop = hi + c["stop_buf"]
                    t1 = vw if vw < p - gap1 else vw - self.sig_sd
                    cands.append(("S2", -1, p, stop, t1, t1 - self.sig_sd,
                                  f"空头回补冲高后回落 −{f(hi - p)}，30秒内多平+空开占优"))
                    self.armed_S2 = None
        hi15, lo15 = self.hl(c["hl_lookback"])
        self._ctx.update(hi15=hi15, lo15=lo15)
        if p > vw and w5["doi"] >= c["oi_trend"] and w5["多开"] >= c["l2_ratio"] * max(w5["空开"], 1) \
                and hi15 > -math.inf and p > hi15 and wf["空平"] < wf["多开"]:
            stop = max(vw - c["stop_buf"], p - c["l2_stop_max"])
            cands.append(("L2", 1, p, stop, p + max(self.sig_sd, tg), p + 2 * max(self.sig_sd, tg),
                          f"均价上方破15分钟高 {f(hi15)}，5分钟Δ持仓 +{w5['doi']}，多开/空开 {w5['多开']}/{w5['空开']}"))
        if p < vw and w5["doi"] >= c["oi_trend"] and w5["空开"] >= c["s1_ratio"] * max(w5["多开"], 1) \
                and lo15 < math.inf and p < lo15 and wf["多平"] < wf["空开"]:
            stop = min(vw + c["stop_buf"], p + c["l2_stop_max"])
            cands.append(("S1", -1, p, stop, p - max(self.sig_sd, tg), p - 2 * max(self.sig_sd, tg),
                          f"均价下方破15分钟低 {f(lo15)}，5分钟Δ持仓 +{w5['doi']}，空开/多开 {w5['空开']}/{w5['多开']}"))

        for sig, side, e, st, t1, t2, why in cands:
            if s.ts - self.last_sig.get(sig, -1e9) < c["cooldown"]:
                continue
            self.last_sig[sig] = s.ts
            blocked = []
            if (side > 0 and t1 < e + c["tick"]) or (side < 0 and t1 > e - c["tick"]):
                if (t1 - e) * side <= 0:
                    blocked.append(f"T1 {self.f(t1)} 不在盈利方向（均价在入场价另一侧且 σ 太小）")
                else:                                   # 在盈利一侧但不到 1 跳（12-07 lh S2：入场 9205、T1 9201、跳 5）
                    blocked.append(f"T1 {t1:.{self.d + 2}f} 离入场价不到 1 跳（只差 {abs(t1 - e) / c['tick']:.2f} 跳，"
                                   f"没有止盈空间）")
            if self.late_start:
                el = s.ts - self.t0
                if el < 300:
                    blocked.append(f"盘中启动预热中（已 {el / 60:.0f}/5 分钟）")
                elif sig in ("L2", "S1") and el < c["hl_lookback"]:
                    blocked.append(f"盘中启动预热中：15 分钟高低点未攒满（已 {el / 60:.0f}/{c['hl_lookback'] // 60} 分钟）")
            if sig in ("L3", "S3") and not self._pbc("pullback_live"):
                blocked.append("趋势回踩：影子信号，只记录")
            mz = c.get("chase_max_z")
            if mz and sig in ("L2", "S1") and self.sig_sd > 0 and abs(e - vw) / self.sig_sd > mz:
                blocked.append(f"已偏离均价 {(e - vw) / self.sig_sd:+.2f}σ（>{mz}σ 不追突破）")
            if sig in ("L2", "S1") and not c.get("enable_trend", True):
                blocked.append("顺势信号未启用（enable_trend=false）")
            if sig == "L2" and c.get("l2_need_day_oi") and self.oi0 and s.oi - self.oi0 <= 0:
                blocked.append(f"全天持仓 {s.oi - self.oi0:+.0f} 手（价涨仓减多为空头回补），不追多")
            if not tradable:
                blocked.append(f"量能/价差不足(1分钟 {w1['vol']} 手, 价差 {f(spread)})")
            if paused:
                blocked.append("PAUSE")
            if self.muted:
                blocked.append(f"已止损 {self.stops} 次，静音")
            amc = c.get("am_no_new_after", "11:15:00")
            if amc and not is_night(s.hms) and amc <= s.hms[:8] < "13:00:00":
                blocked.append(f"{amc} 后到午休前不新开（不带仓过午休：止损是本地监控，午休跳空可越过止损）")
            if c.get("no_new_before") and not is_night(s.hms) and s.hms[:8] < c["no_new_before"]:
                blocked.append(f"{c['no_new_before']} 前不新开（开盘初段波动大、价差宽）")
            if past_cutoff(s.hms, c["no_new_after"], c.get("night_no_new_after", ""), c.get("day_open", "09:00:00")):
                cut = c.get("night_no_new_after") if is_night(s.hms) else c["no_new_after"]
                blocked.append(f"{cut or '夜盘'} 后不新开（收盘前强平，不留过时段）")
            if self.n_exec >= c["max_signals_per_day"]:
                blocked.append(f"已达日内信号上限 {c['max_signals_per_day']}")
            if self.ext_block:
                blocked.extend(self.ext_block(self.inst))
            lim = c["daily_open_limit"]
            if lim and self.opened_lots + c["lots"] > lim * c["open_limit_warn"]:
                blocked.append(f"日内开仓将达 {self.opened_lots + c['lots']}/{lim} 手，超过限额的 {c['open_limit_warn']:.0%}")
            anchor = c[self.prof["anchor_key"]]
            if anchor > 0:
                gap = e - anchor
                if side < 0 and gap < c[self.prof["anchor_gap_key"]]:
                    blocked.append(f"升水 {self.prof['anchor_name']} {f(anchor)} 只剩 {gap:+.{self.d}f} 点，追空空间有限")
            self.emit(sig, side, e, st, t1, t2, why, blocked)

    def emit(self, sig, side, e, st, t1, t2, why, blocked):
        s, c, f = self.cur, self.c, self.f
        tag = "做多" if side > 0 else "做空"
        risk = abs(e - st)
        rr = abs(t1 - e) / risk if risk else 0
        cost = self.cost_pts(e, today=True)
        cost_on = self.cost_pts(e, today=False)
        net_rr = (abs(t1 - e) - cost) / (risk + cost) if risk else 0
        tr_p = trend_align(side, self.trend["prod"]) if self.trend else ""
        tr_s = trend_align(side, self.trend["sec"]) if self.trend else ""
        need = c["min_net_rr"]
        if tr_p == "逆势":
            if sig in ("L2", "S1") and c.get("trend_block_chase"):
                blocked.append(f"大势逆势不追（品种{TREND_ZH.get(self.trend['prod'])}，不做{'追多' if side > 0 else '追空'}）")
            elif sig in ("L1", "S2") and c.get("counter_rr"):
                need = max(need, c["counter_rr"])
        if net_rr < need:
            blocked.append(f"扣费后盈亏比 {net_rr:.2f} < {need}" + ("（逆势反转单要求更高）" if need > c["min_net_rr"] else ""))
        status = "（仅提示，不建议执行：" + "；".join(blocked) + "）" if blocked else ""
        m = c["multiplier"]
        msg = (f"\n{'=' * 70}\n[{s.hms}] 信号 {sig} {tag} @ {f(e)}  止损 {f(st)}（{f(risk)} 点 / 每手 "
               f"{risk * m:.0f} 元）  T1 {f(t1)}  T2 {f(t2)}\n"
               f"  毛盈亏比 {rr:.2f} → 扣费后 {net_rr:.2f}  日内来回手续费 {cost:.1f} 点（{cost * m:.0f} 元/手），"
               f"隔夜平仓 {cost_on:.1f} 点（{cost_on * m:.0f} 元/手）\n"
               f"  扣费后：到 T1 每手 {(abs(t1 - e) - cost) * m:+.0f} 元，止损每手 {-(risk + cost) * m:.0f} 元\n"
               f"  理由：{why}{status}\n{'=' * 70}")
        if sig in ("L3", "S3") and any("影子信号" in b for b in blocked):   # 影子信号只打一行、不响铃
            print(f"[{s.hms}] 影子信号 {sig} {tag} @ {f(e)}  止损 {f(st)}  —— {why}", flush=True)
        else:
            print(msg, flush=True)
            sys.stdout.write("\a")
        if self.trend:
            why += f"（大势：品种{TREND_ZH.get(self.trend['prod'], '无')}→{tr_p or '—'}" + (
                f"，{self.trend['sec_name']}{TREND_ZH.get(self.trend['sec'], '无')}→{tr_s or '—'}" if self.trend["sec"] else "") + "）"
        self.sig_w.writerow([s.hms, self.inst, sig, tag, f(e), f(st), f(t1), f(t2), why, "|".join(blocked)])
        self.sig_f.flush()
        taken = False
        if not blocked:
            taken = True
            if self.on_exec:
                # 接了下单器时：只有下单器真正报出开仓单的信号才计入纸面跟踪/静音/信号计数，
                # 否则"同时只做一笔"被跳过的信号止损，也会把引擎静音，和实际持仓对不上
                taken = self.on_exec(dict(sig=sig, side=side, entry=e, stop=st, t1=t1, t2=t2, cost=cost,
                                          hms=s.hms, trend=tr_p, trend_sec=tr_s)) is not False
            if taken:
                self.n_exec += 1
                self.opened_lots += c["lots"]
                pp = Paper(sig, side, e, st, t1, t2, s.ts)
                pp.cost = cost
                pp.open_lots = pp.lots = c["lots"]
                self.papers.append(pp)
                if self.notify:
                    self.notify.send(f"{self.inst.upper()} 日内信号 {sig} {tag}",
                                     [f"价格 {f(e)}  止损 {f(st)}（{f(risk)} 点）  T1 {f(t1)}  T2 {f(t2)}",
                                      f"扣费后盈亏比 {net_rr:.2f}  {s.hms[:8]}", why], "alert")
        try:
            self._write_feat(sig, side, e, st, t1, t2, net_rr, cost, blocked, taken and not blocked, tr_p, tr_s)
        except Exception as ex:                 # 特征记录出错不能影响交易
            print(f"特征记录失败（不影响交易）：{ex}", flush=True)

    def seed_sigma(self, path):
        """盘中重启：用当天已录的 tick 恢复成交加权 σ。
        σ 原来只按本进程启动后的成交累计，重启后从 0 开始，偏离度被放大到 7–9σ（12-03 SA 21:32 重启后
        +2.8σ → +8.7σ），偏离过大不追、回踩带宽都会失真。均价用交易所成交额，本来就不受重启影响。"""
        if not path or not os.path.exists(path):
            return 0
        n, pv, pv2, sv = 0, 0.0, 0.0, 0.0
        last_vol = None
        day_open = self.c.get("day_open", "09:00:00")
        with open(path, encoding="utf-8") as fh:
            for r in csv.DictReader(fh):
                try:
                    if r.get("inst") != self.inst or pre_open(r["hms"], day_open):
                        continue
                    px, vol = float(r["last"]), float(r["vol"])
                except (KeyError, ValueError, TypeError):
                    continue
                if last_vol is not None and vol > last_vol and ok(px):
                    dv = vol - last_vol
                    sv += dv
                    pv += dv * px
                    pv2 += dv * px * px
                    n += 1
                if vol > 0:
                    last_vol = vol
        if sv <= 0:
            return 0
        self.sum_v, self.sum_vp, self.sum_vp2 = sv, pv, pv2
        m = pv / sv
        var = pv2 / sv - m * m
        self.sig_sd = math.sqrt(var) if var > 0 else 0.0
        print(f"[{self.inst}] 按今日 tick 记录恢复 σ = {self.f(self.sig_sd)}（{n} 笔成交，{sv:.0f} 手）", flush=True)
        return n

    def _pbc(self, k):
        return self.c.get(k, PULLBACK_DEFAULTS[k])

    def _pullback(self, s, p, vw):
        """趋势日回踩候选（L3 多 / S3 空）。按 1 分钟收盘统计价格在均价同侧的连续分钟数"""
        if not self._pbc("pullback") or not ok(p):
            return None
        b = getattr(self, "_pb", None)
        if b is None:
            b = self._pb = dict(min=None, px=None, vw=None, run=0, side=0, hi_ts=-1e18, lo_ts=-1e18,
                                used={}, armed={1: True, -1: True})
        tk = self.c["tick"]
        if p >= self.day_hi - 1e-9:
            b["hi_ts"] = s.ts
        if p <= self.day_lo + 1e-9:
            b["lo_ts"] = s.ts
        m = s.hms[:5]
        if b["min"] != m:
            if b["min"] is not None and b["px"] is not None and b["vw"]:
                sd_ = 1 if b["px"] > b["vw"] else (-1 if b["px"] < b["vw"] else 0)
                b["run"] = b["run"] + 1 if sd_ and sd_ == b["side"] else (1 if sd_ else 0)
                b["side"] = sd_
            b["min"] = m
        b["px"], b["vw"] = p, vw
        side, sd = b["side"], self.sig_sd
        if not side or sd <= 0 or b["run"] < self._pbc("pb_run_min"):
            return None
        if s.ts - (b["hi_ts"] if side > 0 else b["lo_ts"]) > 1800:
            return None
        band = (p - vw) * side
        k_in, k_st = self._pbc("pb_k_in"), self._pbc("pb_k_stop")
        if band > k_in * sd or band < -k_st * sd:          # 离开回踩区（往上走远或已破止损）→ 重新布防
            b["armed"][side] = True
            return None
        key = ("N" if is_night(s.hms) else "D", side)
        if band < -1e-9 or not b["armed"][side] or b["used"].get(key, 0) >= self._pbc("pb_max_per_session"):
            return None
        b["armed"][side] = False
        b["used"][key] = b["used"].get(key, 0) + 1
        stop = round((vw - side * k_st * sd) / tk) * tk
        ext = self.day_hi if side > 0 else self.day_lo
        t1 = ext if (ext - p) * side > max(sd * 0.5, tk) else p + side * sd
        return ("L3" if side > 0 else "S3", side, p, stop, t1, p + side * 2 * sd,
                f"趋势日回踩：已连续 {b['run']} 分钟在均价{'上' if side > 0 else '下'}方，离均价 {band / sd:.2f}σ")

    def _auto_scale(self, s):
        """auto_scale：开盘第一笔价与 ref_price 偏离 >10% 时，点数阈值按价格比例缩放（按跳取整，至少 1 跳）"""
        c = self.c
        ref = c.get("ref_price")
        if not c.get("auto_scale") or not ref or not ok(s.last) or s.last <= 0 or getattr(self, "_scaled", False):
            return
        self._scaled = True
        k = s.last / ref
        if abs(k - 1) <= 0.10:
            return
        tk = c["tick"]
        old = {key: c[key] for key in SCALE_KEYS}
        for key in SCALE_KEYS:
            c[key] = max(tk, round(c[key] * k / tk) * tk)
        print(f"[阈值缩放] 实际价 {s.last:g} / 参考价 {ref:g} = {k:.2f}：" +
              "  ".join(f"{key} {old[key]:g}→{c[key]:g}" for key in SCALE_KEYS), flush=True)

    def _write_feat(self, sig, side, e, st, t1, t2, net_rr, cost, blocked, executed, tr_p, tr_s):
        s, c, x = self.cur, self.c, self._ctx or {}
        tk = c["tick"]
        T = lambda v: round(v / tk, 2)
        fin = lambda v: v not in (math.inf, -math.inf) and v is not None
        vw, sd = self.vwap or s.last, self.sig_sd
        w1, w5, wf = x.get("w1") or self.window(60), x.get("w5") or self.window(300), x.get("wf") or self.window(c["flush_win"])
        w30 = self.window(30)
        hi15, lo15 = x.get("hi15", -math.inf), x.get("lo15", math.inf)
        p5 = next((p for ts, p in self.prices if s.ts - ts <= 300), s.last)
        rng = self.day_hi - self.day_lo if fin(self.day_hi) and fin(self.day_lo) else 0
        row = dict(
            day=tday_str(), hms=s.hms, inst=self.inst, sig=sig, side=side, entry=e, stop=st, t1=round(t1, 4), t2=round(t2, 4),
            risk_t=T(abs(e - st)), t1_t=T(abs(t1 - e)), cost_t=T(cost), net_rr=round(net_rr, 3), night=int(is_night(s.hms)),
            vwap=round(vw, 4), sd_t=T(sd), z=round((e - vw) / sd, 3) if sd > 0 else "",
            dvw_t=T((e - vw) * side), ret5_t=T((e - p5) * side),          # 带 _t 的是跳数；dvw/ret5 已按信号方向取正负
            day_rng_t=T(rng), pos_rng=round((e - self.day_lo) / rng, 3) if rng > 0 else "",
            dhi_t=T(self.day_hi - e) if fin(self.day_hi) else "", dlo_t=T(e - self.day_lo) if fin(self.day_lo) else "",
            hi15_t=T(e - hi15) if fin(hi15) else "", lo15_t=T(e - lo15) if fin(lo15) else "",
            rng15_t=T(hi15 - lo15) if fin(hi15) and fin(lo15) else "",
            spread_t=T(x.get("spread", 0)), vol1=w1["vol"], vol5=w5["vol"], doi1=w1["doi"], doi5=w5["doi"],
            lo5=w5["多开"], so5=w5["空开"], lc5=w5["多平"], sc5=w5["空平"],
            fvol=wf["vol"], flo=wf["多开"], fso=wf["空开"], flc=wf["多平"], fsc=wf["空平"],
            fbig_lc=wf["big_多平"], fbig_sc=wf["big_空平"],
            vol30=w30["vol"], dom30=(w30["空平"] + w30["多开"] - w30["多平"] - w30["空开"]) * side,
            day_doi=s.oi - self.oi0 if self.oi0 else "", oi=s.oi, day_vol=s.vol,
            trend_p=self.trend["prod"] if self.trend else "", trend_s=self.trend["sec"] if self.trend else "",
            align_p=tr_p, align_s=tr_s, blocked="|".join(blocked), executed=int(executed))
        self.feat_w.writerow(row)
        self.feat_f.flush()

    def cost_pts(self, price, today=True):
        c = self.c
        rate = c["fee_open"] + (c["fee_close_today"] if today else c["fee_close_yday"])
        per_lot = c.get("fee_per_lot_open", 0.0) + c.get(
            "fee_per_lot_close_today" if today else "fee_per_lot_close_yday", 0.0)   # 按手收费的品种（棕榈油等）
        return price * rate + (per_lot + 2 * c["broker_fee_per_side"]) / c["multiplier"]

    def book(self, pp, price, lots, why):
        m = self.c["multiplier"]
        pnl = (price - pp.entry) * pp.side * m * lots - pp.cost * m * lots
        pp.lots -= lots
        self.paper_pnl += pnl
        self.info(f"{pp.sig} {why} 平 {lots} 手 @ {self.f(price)}，净 {pnl:+.0f} 元；今日纸面净盈亏 {self.paper_pnl:+.0f} 元")

    def track_papers(self, s):
        for pp in self.papers:
            if pp.done:
                continue
            p = s.last
            if (pp.side > 0 and p <= pp.stop) or (pp.side < 0 and p >= pp.stop):
                pp.done = True
                if pp.hit_t1:
                    self.book(pp, p, pp.lots, "T1 后回到保本止损")
                else:
                    self.book(pp, p, pp.lots, "止损")
                    self.stops += 1
                    self.info(f"今日第 {self.stops} 次止损")
                    if self.stops >= self.c["max_stops"]:
                        self.muted = True
                        self.info("已达止损上限：今日盘面没读对，后续信号静音")
            elif not pp.hit_t1 and ((pp.side > 0 and p >= pp.t1) or (pp.side < 0 and p <= pp.t1)):
                pp.hit_t1 = True
                if pp.lots < 2:
                    pp.done = True
                    self.book(pp, p, pp.lots, "到 T1（1 手不分批）全平")
                else:
                    half = pp.lots // 2
                    self.book(pp, p, half, "到 T1 平一半")
                    pp.stop = pp.entry + pp.side * pp.cost
                    self.info(f"{pp.sig} 剩余止损移到含费保本价 {self.f(pp.stop)}")
            elif pp.hit_t1 and ((pp.side > 0 and p >= pp.t2) or (pp.side < 0 and p <= pp.t2)):
                pp.done = True
                self.book(pp, p, pp.lots, "到 T2 全部了结")

    # ---- 输出 ----
    def info(self, m):
        print(f"[{self.cur.hms}] {m}", flush=True)

    def state_line(self):
        s, f = self.cur, self.f
        w1, w5 = self.window(60), self.window(300)
        vw = self.vwap or s.last
        p5 = next((p for ts, p in self.prices if s.ts - ts <= 300), s.last)
        up = s.last >= p5
        nz = self.c.get("regime_min_doi", 0)
        if abs(w5["doi"]) <= nz and nz:
            regime = "持仓基本不变"
        elif w5["doi"] > 0:
            regime = "价涨仓增=新多" if up else "价跌仓增=新空"
        elif w5["doi"] < 0:
            regime = "价涨仓减=空回补" if up else "价跌仓减=多离场"
        else:
            regime = "无新资金"
        regime = f"5分钟价 {s.last - p5:+.{self.d}f}，" + regime
        return (f"[{s.hms}] {self.inst} {f(s.last)}  均价 {f(vw)}({s.last - vw:+.{self.d}f})  σ {f(self.sig_sd)}  "
                f"日内 {f(self.day_lo)}-{f(self.day_hi)}  持仓 {s.oi:.0f}\n"
                f"   1分钟: 量 {w1['vol']:>4}  Δ仓 {w1['doi']:+4d}  外-内 {w1['buy'] - w1['sell']:+4d}  "
                f"新资金(多开-空开) {w1['多开'] - w1['空开']:+4d}  平仓(空平-多平) {w1['空平'] - w1['多平']:+4d}\n"
                f"   5分钟: 量 {w5['vol']:>4}  Δ仓 {w5['doi']:+4d}  外-内 {w5['buy'] - w5['sell']:+4d}  "
                f"新资金 {w5['多开'] - w5['空开']:+4d}  平仓 {w5['空平'] - w5['多平']:+4d}  → {regime}"
                + ("   [PAUSE]" if os.path.exists("PAUSE") else "")
                + ("   [静音]" if self.muted else "")
                + f"\n   今日：可执行信号 {self.n_exec}/{self.c['max_signals_per_day']}  纸面开仓 {self.opened_lots} 手"
                + (f"/{self.c['daily_open_limit']}" if self.c['daily_open_limit'] else "")
                + f"  纸面净盈亏 {self.paper_pnl:+.0f} 元"
                + (("\n   " + self.ext_status(self.inst)) if self.ext_status else ""))

    def print_state(self):
        print(self.state_line(), flush=True)


# ============ 月差监控 ============
class SpreadWatch:
    def __init__(self, a, b, dec=1):
        self.a, self.b, self.pa, self.pb, self.d = a, b, None, None, dec

    def update(self, inst, price):
        if inst == self.a:
            self.pa = price
        elif inst == self.b:
            self.pb = price

    def text(self):
        if self.pa and self.pb:
            return f"   月差 {self.a}-{self.b}: {self.pa - self.pb:+.{self.d}f}"
        return ""


# ============ 配置 ============
CTP_KEYS = ("front", "td_front", "broker_id", "user_id", "password", "app_id", "auth_code",
            "user_product_info", "flow_dir")
SECRET_KEYS = ("password", "auth_code")
ENV_MAP = {"front": "CTP_MD_FRONT", "td_front": "CTP_TD_FRONT", "broker_id": "CTP_BROKER_ID",
           "user_id": "CTP_USER_ID", "password": "CTP_PASSWORD", "app_id": "CTP_APP_ID",
           "auth_code": "CTP_AUTH_CODE", "user_product_info": "CTP_USER_PRODUCT_INFO",
           "flow_dir": "CTP_FLOW_DIR"}

COMPLIANCE_DEFAULT = dict(
    enabled=False,            # True 时用 td_front 只读登录，接收本账户回报做实时计数（不报单、不撤单、不查询）
    cancel_limit=500,
    big_cancel_lots=300,
    big_cancel_limit=50,
    self_trade_limit=5,
    burst_per_sec=10,
    burst_days_limit=10,
    info_free=4000,
    daily_open_limit=0,       # 交易所日内开仓限额（手/合约；0 = 按品种 open_limits 自动取）
    warn_ratio=0.6,
    stop_ratio=0.8,
    exclude_hedge=True,
)


def default_conf(profile):
    P = PROFILES[profile]
    return {
        "ctp": {"front": "", "td_front": "", "broker_id": "", "user_id": "", "password": "",
                "app_id": "", "auth_code": "", "user_product_info": "", "flow_dir": "./ctp_flow"},
        "instrument": P["default_inst"],
        "spread_leg": P["default_leg"],
        "output_dir": ".",
        "trend_file": "trend.json",
        "notify_webhook": "",
        "notify": {},
        "poll_gap": 1.1,           # --source td：两次深度行情查询的间隔秒（CTP 查询流控约 1 次/秒）
        "strategy": {},
        "compliance": {},
    }


def load_conf(args, profile="im"):
    """优先级：命令行 > 环境变量 > 配置文件 > 默认值"""
    conf = copy.deepcopy(default_conf(profile))
    cfg0 = PROFILES[profile]["cfg"]
    if getattr(args, "config", None):
        with open(args.config, encoding="utf-8") as f:
            user = json.load(f)
        conf["ctp"].update(user.get("ctp", {}))
        for k in ("instrument", "spread_leg", "output_dir", "notify_webhook", "poll_gap", "trend_file"):
            if k in user:
                conf[k] = user[k]
        conf["strategy"].update(user.get("strategy", {}))
        conf["compliance"].update(user.get("compliance", {}))
        conf["notify"].update(user.get("notify", {}))
    for k, env in ENV_MAP.items():
        if os.environ.get(env):
            conf["ctp"][k] = os.environ[env]
    for k in CTP_KEYS:
        v = getattr(args, k, None)
        if v:
            conf["ctp"][k] = v
    if getattr(args, "inst", None):
        conf["instrument"] = args.inst
    if getattr(args, "spread_leg", None) is not None:
        conf["spread_leg"] = args.spread_leg
    if PROFILES[profile]["exchange"] in ("CZCE", "CFFEX"):
        # 郑商所/中金所合约代码大写（MA701、IM2612）；CTP 行情/报单按原样匹配，写成小写会收不到行情
        conf["instrument"] = conf["instrument"].upper()
        conf["spread_leg"] = (conf["spread_leg"] or "").upper()
    # 所有品种都可用的可选项：enable_trend=false 关闭 L2/S1；no_new_before="HH:MM:SS" 日盘此前不新开
    unknown = set(conf["strategy"]) - set(cfg0) - {"enable_trend", "no_new_before"} - TREND_FILTER_KEYS
    if unknown:
        raise SystemExit(f"strategy 中有未知参数: {sorted(unknown)}，可用参数: {sorted(cfg0)}")
    unknown = set(conf["compliance"]) - set(COMPLIANCE_DEFAULT)
    if unknown:
        raise SystemExit(f"compliance 中有未知参数: {sorted(unknown)}，可用参数: {sorted(COMPLIANCE_DEFAULT)}")
    conf["compliance"] = {**COMPLIANCE_DEFAULT, **conf["compliance"]}
    # 交易所日内开仓限额：配置里没填（0）就按品种公告自动取
    auto = resolve_open_limit(profile, conf["instrument"])
    if auto:
        if not conf["strategy"].get("daily_open_limit"):
            conf["strategy"]["daily_open_limit"] = auto
        if not conf["compliance"]["daily_open_limit"]:
            conf["compliance"]["daily_open_limit"] = auto
    mn = PROFILES[profile].get("min_open_lots", 1)
    lots = conf["strategy"].get("lots", PROFILES[profile]["cfg"]["lots"])
    if lots < mn:
        raise SystemExit(f"{PROFILES[profile]['name']} 每次最小开仓 {mn} 手，strategy.lots={lots} 不合规")
    conf["profile"] = profile
    return conf


def show_conf(conf):
    prof = conf.get("profile", "im")
    cfg0 = PROFILES[prof]["cfg"]
    c = dict(conf["ctp"])
    for k in SECRET_KEYS:
        if c.get(k):
            c[k] = "******"
    print("行情配置:", c)
    print(f"合约: {conf['instrument']}  月差腿: {conf['spread_leg'] or '无'}  输出目录: {conf['output_dir']}")
    eff = {**cfg0, **conf["strategy"]}
    changed = {k: v for k, v in conf["strategy"].items() if cfg0.get(k) != v}
    print("策略参数（与默认不同的项）:", changed or "无，全部默认")
    cp = conf["compliance"]
    print(f"合规监控: {'开启（交易前置只读回报）' if cp['enabled'] else '关闭'}  撤单 {cp['cancel_limit']} 次 / "
          f"大额撤单(≥{cp['big_cancel_lots']}手) {cp['big_cancel_limit']} 次 / 自成交 {cp['self_trade_limit']} 次 / "
          f"1秒≥{cp['burst_per_sec']}笔 {cp['burst_days_limit']} 次 / 信息量免费 {cp['info_free']} 笔 / "
          f"日内开仓限额 {cp['daily_open_limit'] or '未设置'}")
    if conf["spread_leg"] and conf["spread_leg"] == conf["instrument"]:
        print("提示：月差腿与主合约相同，月差将不显示，请检查 spread_leg")
    return eff


# ============ CTP 版本兼容 ============
def req_login(api, req, rid):
    """openctp-ctp 6.7.11（Linux/Windows）：ReqUserLogin(req, id)；6.7.7（macOS）：ReqUserLogin(req, id, 0, "")"""
    try:
        return api.ReqUserLogin(req, rid)
    except TypeError:
        return api.ReqUserLogin(req, rid, 0, "")


def fill_login(req, ctp):
    req.BrokerID, req.UserID, req.Password = ctp["broker_id"], ctp["user_id"], ctp["password"]
    if ctp.get("user_product_info"):
        req.UserProductInfo = ctp["user_product_info"]
    return req


def fill_auth(req, ctp):
    req.BrokerID, req.UserID = ctp["broker_id"], ctp["user_id"]
    req.AppID, req.AuthCode = ctp["app_id"], ctp["auth_code"]
    if ctp.get("user_product_info"):
        req.UserProductInfo = ctp["user_product_info"]
    return req


AUTH_KEYS = ("td_front", "broker_id", "user_id", "password", "app_id", "auth_code")


def need_auth(ctp, what):
    miss = [k for k in AUTH_KEYS if not ctp.get(k)]
    if miss:
        raise SystemExit(f"{what}需要交易前置穿透式认证，缺少: {miss}")


# ============ 合规监控（本账户实际报单/撤单/成交计数） ============
class ComplianceMonitor:
    METRICS = ("cancels", "big_cancels", "self_trades", "bursts", "info", "opened")

    def __init__(self, cp, log=print):
        self.cp, self.log = cp, log
        self.st = {}
        self.alerted = set()

    def _s(self, inst):
        if inst not in self.st:
            self.st[inst] = dict(orders={}, inserts=0, cancels=0, big_cancels=0, trades=0, traded=0,
                                 opened=0, self_trades=0, sec=defaultdict(int), bursts=0,
                                 trade_dirs={}, hedge_skip=0)
        return self.st[inst]

    def _action(self, st, hms):
        st["sec"][hms] += 1
        if st["sec"][hms] == self.cp["burst_per_sec"]:
            st["bursts"] += 1
            self.log(f"[合规] 1 秒内报撤单达 {self.cp['burst_per_sec']} 笔（{hms}），今日第 {st['bursts']} 次")

    def on_order(self, o):
        st = self._s(o["inst"])
        if self.cp["exclude_hedge"] and o.get("hedge") == "3":
            st["hedge_skip"] += 1
            return
        rec = st["orders"].setdefault(o["key"], {"ins": False, "cxl": False})
        if o["sysid"] and not rec["ins"]:
            rec["ins"] = True
            st["inserts"] += 1
            self._action(st, o["insert_time"])
        if o["status"] == "5" and o["sysid"] and not rec["cxl"]:
            rec["cxl"] = True
            st["cancels"] += 1
            self._action(st, o.get("cancel_time") or o["insert_time"])
            if o["vol_left"] >= self.cp["big_cancel_lots"]:
                st["big_cancels"] += 1
        self.check(o["inst"])

    def on_trade(self, t):
        st = self._s(t["inst"])
        if self.cp["exclude_hedge"] and t.get("hedge") == "3":
            return
        k = (t["exch"], t["trade_id"])
        dirs = st["trade_dirs"].setdefault(k, set())
        if t["direction"] in dirs:
            return
        dirs.add(t["direction"])
        if len(dirs) == 2:
            st["self_trades"] += 1
            self.log(f"[合规] 检测到自成交 {t['inst']} 成交号 {t['trade_id']}，今日第 {st['self_trades']} 次")
        else:
            st["trades"] += 1
        st["traded"] += t["volume"]
        if t["offset"] == "0":
            st["opened"] += t["volume"]
        self.check(t["inst"])

    def limits(self):
        cp = self.cp
        return dict(cancels=cp["cancel_limit"], big_cancels=cp["big_cancel_limit"],
                    self_trades=cp["self_trade_limit"], bursts=cp["burst_days_limit"],
                    info=cp["info_free"], opened=cp["daily_open_limit"])

    def values(self, inst):
        st = self._s(inst)
        return dict(cancels=st["cancels"], big_cancels=st["big_cancels"], self_trades=st["self_trades"],
                    bursts=st["bursts"], info=st["inserts"] + st["cancels"], opened=st["opened"])

    NAMES = dict(cancels="撤单", big_cancels="大额撤单", self_trades="自成交", bursts="1秒高频",
                 info="信息量(免费额度)", opened="日内开仓")

    def check(self, inst):
        v, lim = self.values(inst), self.limits()
        for m in self.METRICS:
            if not lim[m]:
                continue
            r = v[m] / lim[m]
            for lvl, th in (("红线", 1.0), ("停止开仓", self.cp["stop_ratio"]), ("预警", self.cp["warn_ratio"])):
                if r >= th and (inst, m, lvl) not in self.alerted:
                    self.alerted.add((inst, m, lvl))
                    self.log(f"\n{'!' * 70}\n[合规{lvl}] {inst} {self.NAMES[m]} {v[m]}/{lim[m]}（{r:.0%}）\n{'!' * 70}")
                    sys.stdout.write("\a")
                    break

    def block_reasons(self, inst):
        v, lim = self.values(inst), self.limits()
        out = []
        for m in self.METRICS:
            if lim[m] and m != "info" and v[m] >= lim[m] * self.cp["stop_ratio"]:
                out.append(f"合规：{self.NAMES[m]} {v[m]}/{lim[m]}")
        return out

    def status(self, inst):
        st, v, lim = self._s(inst), self.values(inst), self.limits()
        otr = v["info"] / st["trades"] if st["trades"] else float("inf") if v["info"] else 0
        parts = [f"{self.NAMES[m]} {v[m]}" + (f"/{lim[m]}" if lim[m] else "") for m in self.METRICS]
        return "合规: " + "  ".join(parts) + f"  报单成交比 {otr:.1f}" + \
            (f"  套保单未计 {st['hedge_skip']}" if st["hedge_skip"] else "")


# ============ 交易前置会话（穿透式认证 → 登录 → [结算确认]） ============
def _depth_to_snap(d):
    return Snap(time.time(), d.LastPrice, d.Volume, d.OpenInterest, d.Turnover,
                d.BidPrice1, d.AskPrice1, d.BidVolume1, d.AskVolume1,
                f"{d.UpdateTime}.{int(d.UpdateMillisec):03d}",
                getattr(d, "HighestPrice", None), getattr(d, "LowestPrice", None),
                getattr(d, "PreOpenInterest", None))


def start_td_session(conf, lock, mon=None, poll_insts=None, on_depth=None, poll_gap=1.1, log=None):
    """一个交易前置会话兼做两件事（都不报单、不撤单）：
       mon        ：接收私有流回报做合规计数（RESTART 从当日开始重放）
       poll_insts ：登录并确认结算单后，轮询 ReqQryDepthMarketData 取深度快照 → on_depth(d)
    """
    ctp = conf["ctp"]
    need_auth(ctp, "合规监控 / --source td ")
    from openctp_ctp import tdapi
    log = log or (lambda m: print(m, flush=True))
    T = tdapi

    class TdSpi(T.CThostFtdcTraderSpi):
        def __init__(self):
            super().__init__()
            self.ready = False
            self.rid = 100
            self.stop = False
            flow = os.path.join(ctp["flow_dir"], "td", "")
            os.makedirs(flow, exist_ok=True)
            self.api = T.CThostFtdcTraderApi.CreateFtdcTraderApi(flow)
            self.api.RegisterSpi(self)
            self.api.RegisterFront(ctp["td_front"])
            self.api.SubscribePrivateTopic(T.THOST_TERT_RESTART if mon else T.THOST_TERT_QUICK)
            self.api.SubscribePublicTopic(T.THOST_TERT_QUICK)
            self.api.Init()
            if poll_insts:
                threading.Thread(target=self._poll, daemon=True).start()

        def nid(self):
            self.rid += 1
            return self.rid

        def OnFrontConnected(self):
            log("[交易前置] 已连接，穿透式认证中…")
            self.api.ReqAuthenticate(fill_auth(T.CThostFtdcReqAuthenticateField(), ctp), self.nid())

        def OnFrontDisconnected(self, reason):
            self.ready = False
            log(f"[交易前置] 断开 reason={reason}，自动重连中（合规计数保留，重放回报按编号去重）")

        def OnRspAuthenticate(self, rsp, info, rid, last):
            if info and info.ErrorID:
                log(f"[交易前置] 认证失败 {info.ErrorID}: {info.ErrorMsg}")
                return
            req_login(self.api, fill_login(T.CThostFtdcReqUserLoginField(), ctp), self.nid())

        def OnRspUserLogin(self, rsp, info, rid, last):
            if info and info.ErrorID:
                log(f"[交易前置] 登录失败 {info.ErrorID}: {info.ErrorMsg}")
                return
            log(f"[交易前置] 认证+登录成功，交易日 {rsp.TradingDay}" + ("，合规只读回报已连接" if mon else ""))
            if poll_insts:
                r = T.CThostFtdcSettlementInfoConfirmField()
                r.BrokerID, r.InvestorID = ctp["broker_id"], ctp.get("investor_id") or ctp["user_id"]
                self.api.ReqSettlementInfoConfirm(r, self.nid())
            else:
                self.ready = True

        def OnRspSettlementInfoConfirm(self, rsp, info, rid, last):
            if info and info.ErrorID:
                log(f"[交易前置] 结算单确认失败 {info.ErrorID}: {info.ErrorMsg}（继续尝试查询行情）")
            self.ready = True
            if poll_insts:
                log(f"[交易前置] 开始轮询深度行情 {poll_insts}（每 {poll_gap:.1f} 秒查一个合约）")

        def OnRspQryDepthMarketData(self, d, info, rid, last):
            if d is None or not d.InstrumentID or on_depth is None:
                return
            try:
                on_depth(d)
            except Exception as e:
                log(f"[交易前置] 行情处理异常: {e}")

        def _poll(self):
            i = 0
            while not self.stop:
                time.sleep(poll_gap)
                if not self.ready:
                    continue
                q = T.CThostFtdcQryDepthMarketDataField()
                q.InstrumentID = poll_insts[i % len(poll_insts)]
                i += 1
                ret = self.api.ReqQryDepthMarketData(q, self.nid())
                if ret in (-2, -3):            # 查询流控：多等一会
                    time.sleep(poll_gap)

        def OnRtnOrder(self, o):
            if not mon:
                return
            try:
                d = dict(inst=o.InstrumentID, key=f"{o.FrontID}:{o.SessionID}:{o.OrderRef.strip()}",
                         sysid=o.OrderSysID.strip(), status=o.OrderStatus, vol_left=int(o.VolumeTotal),
                         insert_time=o.InsertTime, cancel_time=o.CancelTime, hedge=(o.CombHedgeFlag or " ")[0])
                with lock:
                    mon.on_order(d)
            except Exception as e:
                log(f"[合规] 报单回报处理异常: {e}")

        def OnRtnTrade(self, t):
            if not mon:
                return
            try:
                d = dict(inst=t.InstrumentID, exch=t.ExchangeID, trade_id=t.TradeID.strip(),
                         direction=t.Direction, offset=t.OffsetFlag, volume=int(t.Volume), hedge=t.HedgeFlag)
                with lock:
                    mon.on_trade(d)
            except Exception as e:
                log(f"[合规] 成交回报处理异常: {e}")

    return TdSpi()


def start_td_listener(conf, mon, lock):
    """兼容旧接口：只读交易前置，只做合规计数"""
    return start_td_session(conf, lock, mon=mon)


# ============ 行情前置 ============
def start_md(conf, insts, on_depth, log=None, flow_sub=""):
    ctp = conf["ctp"]
    from openctp_ctp import mdapi
    log = log or (lambda m: print(m, flush=True))

    class Spi(mdapi.CThostFtdcMdSpi):
        def __init__(self):
            super().__init__()
            flow = os.path.join(ctp["flow_dir"], flow_sub, "")
            os.makedirs(flow, exist_ok=True)
            self.api = mdapi.CThostFtdcMdApi.CreateFtdcMdApi(flow)
            self.api.RegisterSpi(self)
            self.api.RegisterFront(ctp["front"])
            self.api.Init()

        def OnFrontConnected(self):
            log("行情前置已连接，登录中…")
            req_login(self.api, fill_login(mdapi.CThostFtdcReqUserLoginField(), ctp), 0)

        def OnFrontDisconnected(self, reason):
            log(f"行情前置断开 reason={reason}，等待自动重连…")

        def OnRspUserLogin(self, rsp, info, rid, last):
            if info and info.ErrorID:
                log(f"登录失败 {info.ErrorID}: {info.ErrorMsg}")
                return
            log(f"登录成功，订阅 {insts}")
            self.api.SubscribeMarketData([i.encode() for i in insts], len(insts))

        def OnRspSubMarketData(self, sub, info, rid, last):
            if info and info.ErrorID:
                log(f"订阅失败 {info.ErrorID}: {info.ErrorMsg}")

        def OnRtnDepthMarketData(self, d):
            try:
                on_depth(d)
            except Exception as e:  # 不让回调异常杀掉行情线程
                log(f"处理行情异常: {e}")

    return Spi()


# ============ 推送 ============
class _WeCom:
    """企业微信群机器人（markdown 消息，后台线程发送，失败只打印不影响交易）"""
    COLORS = dict(info="info", warn="warning", alert="warning")

    def __init__(self, url, prefix="", log=print):
        self.url, self.prefix, self.log, self.enabled = url, prefix, log, True

    def send(self, title, lines=(), level="info"):
        import urllib.request
        if isinstance(lines, str):
            lines = [lines]
        md = f'<font color="{self.COLORS.get(level, "info")}">{self.prefix}{title}</font>\n' + \
             "\n".join(f"> {x}" for x in lines) + f"\n> {datetime.now().strftime('%H:%M:%S')}"

        def _go():
            try:
                body = json.dumps({"msgtype": "markdown", "markdown": {"content": md}}).encode()
                urllib.request.urlopen(urllib.request.Request(self.url, body, {"Content-Type": "application/json"}),
                                       timeout=5)
            except Exception as e:
                self.log(f"企业微信推送失败: {e}")
        threading.Thread(target=_go, daemon=True).start()


class _AsyncNotifier:
    """把任意推送器包成"后台单线程排队发送"。
    推送是在 CTP 回调线程里触发的：同步 HTTP 一卡住，后续成交/报单回报全部排队，久了心跳超时断线（8193）。
    这里保证 send() 立刻返回；队列满（网络长时间不通）时丢弃新消息而不是阻塞交易"""

    def __init__(self, inner, log=print, maxsize=200):
        import queue
        self.inner, self.log, self.enabled = inner, log, True
        self.q = queue.Queue(maxsize=maxsize)
        threading.Thread(target=self._run, daemon=True).start()

    def send(self, title, lines=(), level="info"):
        try:
            self.q.put_nowait((title, lines, level))
        except Exception:
            self.log(f"推送队列已满，丢弃：{title}")

    def _run(self):
        while True:
            title, lines, level = self.q.get()
            t0 = time.time()
            try:
                self.inner.send(title, lines, level)
            except Exception as e:
                self.log(f"推送失败: {e}")
            if time.time() - t0 > 3:
                self.log(f"推送耗时 {time.time() - t0:.1f} 秒（网络慢；已在后台，不影响交易）")


def make_notifier(conf, log=None):
    """优先与欧线共用 ec_notify.py（配置 "notify" 段）；否则用 notify_webhook / notify.webhook 直接推送。未配置返回 None。
    返回的推送器一律后台发送，不会阻塞 CTP 回调"""
    log = log or (lambda m: print(m, flush=True))
    nc = conf.get("notify") or {}
    if nc:
        try:
            from ec_notify import from_conf
            n = from_conf(conf, log=log)
            if getattr(n, "enabled", False):
                return _AsyncNotifier(n, log=log)
        except ImportError:
            pass
    url = conf.get("notify_webhook") or nc.get("webhook") or nc.get("wecom_webhook") or nc.get("url")
    if not url:
        return None
    return _WeCom(url, prefix=nc.get("prefix", ""), log=log)


# ============ 实时信号（不报单） ============
TICK_HEADER = ["inst", "hms", "ms", "last", "vol", "oi", "turnover", "bid1", "ask1", "bidv1", "askv1",
               "hi", "lo", "preoi"]   # hi/lo = 交易所当日最高/最低，回放盘中启动时用（旧文件没有这两列也能回放）


def run_signal(conf, source="md"):
    cfg = show_conf(conf)
    prof = conf.get("profile", "im")
    ctp = conf["ctp"]
    if source == "md" and not ctp["front"]:
        raise SystemExit("未配置行情前置 front（配置文件 ctp.front / 环境变量 CTP_MD_FRONT / --front）；"
                         "只有交易前置时用 --source td")
    if source == "td":
        need_auth(ctp, "--source td ")
    try:
        import openctp_ctp  # noqa: F401
    except ImportError:
        raise SystemExit("缺少依赖：pip install openctp-ctp（版本与前置 CTP 版本一致）")

    inst, leg = conf["instrument"], conf["spread_leg"]
    insts = [inst] + ([leg] if leg else [])
    out = conf["output_dir"]
    os.makedirs(out, exist_ok=True)
    eng = Engine(inst, cfg=cfg, log_dir=out, profile=prof)
    eng.trend = load_trend(prof, conf.get("trend_file") or "trend.json")
    eng.notify = make_notifier(conf)
    if eng.notify:
        print("企业微信通知：已启用（可执行信号会推送）", flush=True)
    sw = SpreadWatch(inst, leg, cfg["px_dec"]) if leg else None
    day = tday_str()
    dlock = DayLock(out, inst)
    rec_f = open_append(os.path.join(out, f"ticks_{inst}_{day}.csv"))
    rec = csv.writer(rec_f)
    if rec_f.tell() == 0:
        rec.writerow(TICK_HEADER)
    lock = threading.Lock()
    last_key = {}

    def on_depth(d):
        code = d.InstrumentID
        key = (d.UpdateTime, d.UpdateMillisec, d.Volume)
        if last_key.get(code) == key:      # td 轮询会拿到重复快照
            return
        last_key[code] = key
        s = _depth_to_snap(d)
        with lock:
            rec.writerow([code, d.UpdateTime, d.UpdateMillisec, d.LastPrice, d.Volume, d.OpenInterest,
                          d.Turnover, d.BidPrice1, d.AskPrice1, d.BidVolume1, d.AskVolume1,
                          d.HighestPrice, d.LowestPrice, d.PreOpenInterest])
            if sw:
                sw.update(code, d.LastPrice if ok(d.LastPrice) else None)
            if code == inst:
                before = eng.last_print
                eng.on_snap(s)
                if sw and eng.last_print != before:
                    print(sw.text(), flush=True)

    mon = None
    if conf["compliance"]["enabled"]:
        mon = ComplianceMonitor(conf["compliance"], log=lambda m: print(m, flush=True))
        eng.ext_block, eng.ext_status = mon.block_reasons, mon.status
    keep = []
    if source == "td":
        keep.append(start_td_session(conf, lock, mon=mon, poll_insts=insts, on_depth=on_depth,
                                     poll_gap=float(conf.get("poll_gap", 1.1))))
    else:
        if mon:
            keep.append(start_td_session(conf, lock, mon=mon))
        keep.append(start_md(conf, insts, on_depth))
    print(f"只读行情（{'交易前置轮询' if source == 'td' else '行情前置推送'}）、只出信号，不下单。"
          "Ctrl+C 退出；建 PAUSE 文件可暂停信号。", flush=True)
    try:
        n = 0
        while True:
            time.sleep(1)
            n += 1
            with lock:
                rec_f.flush()
            if n % 5 == 0:
                dlock.beat()
            if tday_str() != day:
                print(f"交易日切换 {day} → {tday_str()}，程序退出（请按新交易日重新启动）", flush=True)
                break
    except KeyboardInterrupt:
        print("已退出")
    finally:
        rec_f.close()
        dlock.release()


# ============ 穿透式认证检查 ============
def run_auth_check(conf, timeout=20):
    ctp = conf["ctp"]
    miss = [k for k in AUTH_KEYS if not ctp[k]]
    if miss:
        raise SystemExit(f"认证检查缺少: {miss}")
    try:
        from openctp_ctp import tdapi
    except ImportError:
        raise SystemExit("缺少依赖：pip install openctp-ctp")
    done = threading.Event()
    result = {}

    class TdSpi(tdapi.CThostFtdcTraderSpi):
        def __init__(self):
            super().__init__()
            flow = os.path.join(ctp["flow_dir"], "td", "")
            os.makedirs(flow, exist_ok=True)
            self.api = tdapi.CThostFtdcTraderApi.CreateFtdcTraderApi(flow)
            self.api.RegisterSpi(self)
            self.api.RegisterFront(ctp["td_front"])
            self.api.SubscribePrivateTopic(tdapi.THOST_TERT_QUICK)
            self.api.SubscribePublicTopic(tdapi.THOST_TERT_QUICK)
            self.api.Init()

        def OnFrontConnected(self):
            print("交易前置已连接，穿透式认证中…", flush=True)
            self.api.ReqAuthenticate(fill_auth(tdapi.CThostFtdcReqAuthenticateField(), ctp), 1)

        def OnFrontDisconnected(self, reason):
            result.setdefault("err", f"交易前置断开 reason={reason}")
            done.set()

        def OnRspAuthenticate(self, rsp, info, rid, last):
            if info and info.ErrorID:
                result["err"] = f"认证失败 {info.ErrorID}: {info.ErrorMsg}"
                done.set()
                return
            print("认证通过（AppID/AuthCode 正确），登录中…", flush=True)
            req_login(self.api, fill_login(tdapi.CThostFtdcReqUserLoginField(), ctp), 2)

        def OnRspUserLogin(self, rsp, info, rid, last):
            if info and info.ErrorID:
                result["err"] = f"登录失败 {info.ErrorID}: {info.ErrorMsg}"
            else:
                result["ok"] = f"登录成功，交易日 {rsp.TradingDay}"
            done.set()

    spi = TdSpi()
    if not done.wait(timeout):
        result["err"] = f"{timeout} 秒内无响应，检查 td_front 地址/网络"
    try:
        spi.api.Release()
    except Exception:
        pass
    print(result.get("ok") or result.get("err"), flush=True)
    return "ok" in result


# ============ 回放 ============
def csv_ts(base_day, hms, ms):
    """录制文件只有时分秒：夜盘行（20:00 以后）记到前一天，保证"夜盘 → 日盘"时间单调递增"""
    from datetime import timedelta
    h, m, sec = map(int, hms.split(":"))
    d = base_day - timedelta(days=1) if h >= 20 else base_day
    return datetime(d.year, d.month, d.day, h, m, sec).timestamp() + int(ms) / 1000


def iter_csv_snaps(path, base_day=None):
    """读 ticks CSV（支持通配符，按文件名排序；每个文件当作独立交易日）→ (文件, code, Snap)"""
    import glob
    files = sorted(glob.glob(path)) or [path]
    base_day = base_day or datetime.now().date()
    for fn in files:
        with open(fn, encoding="utf-8") as f:
            for r in csv.DictReader(f):
                ts = csv_ts(base_day, r["hms"], r["ms"])

                def fl(k):
                    return float(r[k]) if r[k] not in ("", None) else None
                hl = (fl("hi"), fl("lo")) if r.get("hi") not in (None, "") else (None, None)
                po = fl("preoi") if r.get("preoi") not in (None, "") else None
                yield fn, r["inst"], Snap(ts, fl("last"), fl("vol"), fl("oi"), fl("turnover"), fl("bid1"),
                                          fl("ask1"), fl("bidv1"), fl("askv1"), f"{r['hms']}.{int(r['ms']):03d}", *hl, po)


def run_replay(args, conf):
    prof = conf.get("profile", "im")
    cfg = {**PROFILES[prof]["cfg"], **conf["strategy"]}
    inst, leg = conf["instrument"], args.spread_leg
    eng = Engine(inst, cfg=cfg, log_dir=os.path.dirname(os.path.abspath(args.csv)), profile=prof)
    sw = SpreadWatch(inst, leg, cfg["px_dec"]) if leg else None
    for _, code, s in iter_csv_snaps(args.csv):
        if sw:
            sw.update(code, s.last)
        if code != inst:
            continue
        before = eng.last_print
        eng.on_snap(s)
        if sw and eng.last_print != before:
            print(sw.text())
    eng.print_state()


# ============ 阈值校准 ============
def _q(xs, qs):
    xs = sorted(xs)
    if not xs:
        return [float("nan")] * len(qs)
    return [xs[min(len(xs) - 1, int(q * (len(xs) - 1)))] for q in qs]


def run_calib(args, conf):
    """按录制的 ticks 统计分布，给出量能/价差/振幅类阈值建议（点数类按 σ 换算，仅供参考）"""
    prof = conf.get("profile", "im")
    cfg = {**PROFILES[prof]["cfg"], **conf["strategy"]}
    inst = conf["instrument"]
    tick, d = cfg["tick"], cfg["px_dec"]
    prints, spreads, vol1, doi5, rng1, sds = [], [], [], [], [], []
    by_file = defaultdict(list)
    for fn, code, s in iter_csv_snaps(args.csv):
        if code == inst and ok(s.last) and s.vol and s.vol > 0:
            by_file[fn].append(s)
    if not by_file:
        raise SystemExit(f"{args.csv} 中没有 {inst} 的有效快照")
    for fn, snaps in by_file.items():
        prev = None
        bars = defaultdict(lambda: dict(v=0, doi=0, hi=-math.inf, lo=math.inf))
        sv = svp = svp2 = 0.0
        for s in snaps:
            if ok(s.bid) and ok(s.ask) and s.ask > s.bid:
                spreads.append(s.ask - s.bid)
            if prev is not None:
                dv = s.vol - prev.vol
                if dv > 0:
                    prints.append(dv)
                    k = s.hms[:5]
                    b = bars[k]
                    b["v"] += dv
                    b["doi"] += s.oi - prev.oi
                    sv += dv
                    svp += dv * s.last
                    svp2 += dv * s.last * s.last
                b = bars[s.hms[:5]]
                b["hi"], b["lo"] = max(b["hi"], s.last), min(b["lo"], s.last)
            prev = s
        ks = sorted(bars)
        for i, k in enumerate(ks):
            vol1.append(bars[k]["v"])
            if bars[k]["hi"] > -math.inf:
                rng1.append(bars[k]["hi"] - bars[k]["lo"])
            if i >= 4:
                doi5.append(abs(sum(bars[x]["doi"] for x in ks[i - 4:i + 1])))
        if sv:
            m = svp / sv
            sds.append(math.sqrt(max(svp2 / sv - m * m, 0)))
    qs = (0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99)
    show = lambda name, xs, fmt="{:.0f}": print(f"  {name:<22}" + "  ".join(
        f"p{int(q * 100)}=" + fmt.format(v) for q, v in zip(qs, _q(xs, qs))) + f"   (n={len(xs)})")
    print(f"\n{inst}：{len(by_file)} 个文件 / {sum(len(v) for v in by_file.values())} 笔快照")
    show("每笔成交(手)", prints)
    show("1分钟成交(手)", vol1)
    show("5分钟|Δ持仓|(手)", doi5)
    show("买卖价差(点)", spreads, "{:." + str(d) + "f}")
    show("1分钟振幅(点)", rng1, "{:." + str(d) + "f}")
    sd = _q(sds, (0.5,))[0]
    print(f"  日内成交价σ(点) 中位 {sd:.{d}f}")

    def rt(x):  # 取整到最小变动价位
        return round(round(x / tick) * tick, max(d, 0))
    r1 = _q(rng1, (0.5,))[0]
    sug = dict(
        big_print=int(_q(prints, (0.99,))[0]),
        min_vol_per_min=int(_q(vol1, (0.25,))[0]),
        oi_trend=int(_q(doi5, (0.75,))[0]),
        max_spread=rt(max(_q(spreads, (0.95,))[0], 2 * tick)),
        reclaim=rt(max(2 * r1, 2 * tick)),
        stop_buf=rt(max(r1, tick)),
        l2_stop_max=rt(max(1.6 * r1, 2 * tick)),
        min_target=rt(max(2 * r1, 2 * tick)),
        t1_min_gap=rt(max(0.4 * r1, tick)),
    )
    print("\n建议阈值（与当前值对比；点数类按 1 分钟振幅中位数换算，换算比例参照 EC 原始校准）：")
    for k, v in sug.items():
        print(f"  {k:<16} 当前 {cfg[k]!s:<8} 建议 {v}")
    print('\n写入配置文件 "strategy" 段即可生效，例如：')
    print("  " + json.dumps({"strategy": sug}, ensure_ascii=False))


# ============ 命令行 ============
def build_parser(desc, profile):
    P = PROFILES[profile]
    ap = argparse.ArgumentParser(description=desc)
    sub = ap.add_subparsers(dest="mode", required=True)

    sg = sub.add_parser("signal", help="接 CTP 行情实时出信号")
    sg.add_argument("--config", help="JSON 配置文件")
    sg.add_argument("--source", choices=("md", "td"), default="md",
                    help="md=行情前置推送（默认）；td=交易前置穿透式认证后轮询快照")
    sg.add_argument("--front", help="行情前置，如 tcp://x.x.x.x:port")
    sg.add_argument("--td-front", dest="td_front", help="交易前置（--auth-check / --source td / 合规监控 使用）")
    sg.add_argument("--app-id", dest="app_id")
    sg.add_argument("--auth-code", dest="auth_code", help="建议用环境变量 CTP_AUTH_CODE 代替")
    sg.add_argument("--user-product-info", dest="user_product_info")
    sg.add_argument("--broker-id", dest="broker_id")
    sg.add_argument("--user-id", dest="user_id")
    sg.add_argument("--password", help="建议用环境变量 CTP_PASSWORD 代替")
    sg.add_argument("--flow-dir", dest="flow_dir")
    sg.add_argument("--inst", help=f"默认 {P['default_inst']}")
    sg.add_argument("--spread-leg", dest="spread_leg", help=f"默认 {P['default_leg']}；传空字符串关闭")
    sg.add_argument("--check", action="store_true", help="只检查并打印生效配置，不连接任何前置")
    sg.add_argument("--auth-check", action="store_true",
                    help="连交易前置验证 AppID/AuthCode 与账号密码后断开（不查询、不报单）")

    rp = sub.add_parser("replay", help="回放已记录的 ticks CSV")
    rp.add_argument("--csv", required=True)
    rp.add_argument("--config", help="可选：读取其中的 strategy 参数")
    rp.add_argument("--inst")
    rp.add_argument("--spread-leg", dest="spread_leg", default="")

    cb = sub.add_parser("calib", help="用录制的 ticks 统计分布，给出阈值建议")
    cb.add_argument("--csv", required=True, help='可用通配符，如 "ticks_lh2701_*.csv"')
    cb.add_argument("--config")
    cb.add_argument("--inst")
    return ap


def main(profile="im", desc=None):
    ap = build_parser(desc or f"{PROFILES[profile]['name']} 订单流信号器（只出信号，不下单）", profile)
    a = ap.parse_args()
    conf = load_conf(a, profile)
    if a.mode == "signal":
        disable_quickedit()
        if a.check:
            show_conf(conf)
            c = conf["ctp"]
            bad = lambda k: not c[k] or not c[k].isascii()
            if a.source == "md":
                miss = [k for k in ("front", "broker_id", "user_id") if bad(k)]
            else:
                miss = [k for k in AUTH_KEYS if bad(k)]
            for k in ("front", "td_front"):
                if c[k] and not c[k].startswith(("tcp://", "ssl://")):
                    miss.append(f"{k} 需以 tcp:// 开头")
            print(f"--source {a.source} 必填项缺少或未填写:", miss if miss else "无")
            auth_miss = [k for k in ("td_front", "app_id", "auth_code", "password") if bad(k)]
            print("穿透式认证（--auth-check / --source td / 合规监控）缺少:", auth_miss if auth_miss else "无")
            return
        if a.auth_check:
            show_conf(conf)
            sys.exit(0 if run_auth_check(conf) else 1)
        run_signal(conf, source=a.source)
    elif a.mode == "calib":
        run_calib(a, conf)
    else:
        run_replay(a, conf)