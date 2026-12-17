#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
订单流框架 每日复盘（自动化）
================================================================
扫描目录下各品种当天的 orders / signals / features / exec_state / ticks 文件，生成：
  reports/review_<日期>.md / .html   日报（人看）
  reports/review_<日期>.json         结构化结果（给 Claude 点评、给控制台）
  reports/review_history.csv         逐日逐品种累计（追加，同一天重跑会覆盖当天）

内容
  1. 成交：每笔信号、方向、大势标签、净盈亏（按 orders 里 closed 行的 realized 累计差）
  2. 被拦信号回放：features 里没执行的候选信号，用当天 tick 推算"如果做了"的结果
       先到止损 / 先到 T1 / 午休前 11:28 / 收盘前强平；成本 = 手续费 + 入场 1 跳滑点
     按拦截原因分组：每条规则拦掉的信号合计盈亏（>0 = 拦错了，<0 = 拦对了）
  3. 运行异常：断线、登录失败 60、行情延迟、停机、撤单未确认、拒单、收盘后持仓、夜盘无数据、trend.json 过期
  4. 近 20 个交易日累计（读 review_history.csv）

用法
  python daily_review.py                       # 当前目录递归查找，日期取最新一天
  python daily_review.py --root . --date 20261201
  python daily_review.py --notify-config im_simnow.json   # 摘要推送企业微信（复用该配置里的 notify_webhook / notify 段）
定时：日盘 15:20、夜盘 02:40 各跑一次（夜盘跑的是"下一交易日"的文件，日期按文件名自动取最新）
"""
import argparse
import ast
import csv
import glob
import html
import json
import os
import re
import sys
from collections import Counter, defaultdict
from datetime import datetime, timedelta

import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
try:
    import orderflow_core as oc
except Exception:              # 没有框架文件时只做统计，不做回放成本
    oc = None
# trend.json 过期天数：和引擎 orderflow_core.load_trend 共用一个值（框架文件缺失时退回 5）
TREND_MAX_AGE_DAYS = getattr(oc, "TREND_MAX_AGE_DAYS", 5) if oc else 5

# 合约前缀 → 框架 profile
PREFIX = {"im": "im"}
NIGHT_FLAT = {}
TICK_OVR = {}
FILE_RE = re.compile(r"(orders|signals|features|exec_state|ticks)_([A-Za-z]+\d+)_(\d{8})(?:_dry)?\.(csv|json)$")  # EC 只记录模式的状态文件带 _dry

# 拦截原因 → 规则类别（一个信号可同时属于多个类别）
CATS = [
    ("偏离过大不追", ["偏离均价"]),
    ("大势逆势不追", ["大势逆势不追"]),
    ("逆势反转盈亏比", ["逆势反转单要求更高"]),
    ("新资金主导(regime)", ["主导，不逆势"]),
    ("午休前不开", ["午休前不新开"]),
    ("收盘前不开", ["后不新开"]),
    ("开盘初段不开", ["前不新开（开盘初段"]),        # 不能只写"前不新开"：会误配"午休前不新开"
    ("扣费盈亏比", ["扣费后盈亏比"]),
    ("量能/价差", ["量能/价差不足"]),
    ("止损静音", ["静音"]),
    ("预热", ["预热"]),
    ("T1方向", ["不在盈利方向", "离入场价不到 1 跳"]),
    ("全天持仓不追", ["不追多"]),
    ("影子信号", ["影子信号"]),
    ("日内开仓上限", ["日内开仓将超"]),          # max_daily_open（影子品种设 0）
    ("开仓超时未成交", ["开仓超时未成交"]),       # 放行了、挂单没成交被撤（不是规则拦的）
    ("下单器跳过", ["__skip__"]),
]


def nn(h):
    h = str(h)
    return (str(int(h[:2]) + 24) + h[2:]) if h[:2] in ("00", "01", "02") else h


def is_night(h):
    return str(h)[:2] >= "20" or str(h)[:2] in ("00", "01", "02")


def tkey(h):
    """交易日内的先后顺序：夜盘（21:00→次日 02:30）在前，日盘在后"""
    h = str(h)
    return ("0" + nn(h)) if is_night(h) else ("1" + h)


def prof_of(inst):
    return PREFIX.get(re.match(r"[A-Za-z]+", inst).group().lower())


def categorize(reasons):
    cats = []
    for name, keys in CATS:
        if any(k in reasons for k in keys):
            cats.append(name)
    return cats or (["其他"] if reasons else [])


# ---------------------------------------------------------------- 文件发现
def discover(root):
    """{date: {inst: {kind: path}}}，同名多份取修改时间最新的"""
    out = defaultdict(lambda: defaultdict(dict))
    for f in glob.glob(os.path.join(root, "**", "*_*_2*.*"), recursive=True):
        m = FILE_RE.search(os.path.basename(f))
        if not m or "reports" in f.split(os.sep):
            continue
        kind, inst, day = m.group(1), m.group(2), m.group(3)
        if "backtest" in os.path.basename(f):
            continue
        old = out[day][inst].get(kind)
        if old is None or os.path.getmtime(f) > os.path.getmtime(old):
            out[day][inst][kind] = f
    return out


# ---------------------------------------------------------------- orders 解析
def parse_orders(path):
    trades, ops = [], dict(disc=Counter(), login_fail=Counter(), lag_max=0.0, lag_n30=0, halts=[], cxl_unack=0,
                           rejects=Counter(), adopt=[], carry=[], skips=Counter(), errors=Counter(), last_pos=None,
                           lag_n=0, skip_by_hms={}, entry_timeouts=[])
    if not path:
        return trades, ops
    with open(path, encoding="utf-8") as f:
        rows = list(csv.reader(f))[1:]
    last_real, cur = 0.0, None
    filled = {r[2] for r in rows if len(r) >= 4 and r[1] == "trade"}
    for r in rows:
        if len(r) < 4:
            continue
        t, ev, det = r[0], r[1], r[3]
        if ev == "trade" and det.startswith("ENTRY"):
            if cur is None:
                m = re.search(r"ENTRY (买|卖) (\d+)@([\d.]+)", det)
                cur = dict(entry_t=t, side=1 if m and m.group(1) == "买" else -1,
                           entry=float(m.group(3)) if m else None, exit=None, exit_t=None)
        elif ev == "trade" and cur is not None:
            m = re.search(r"(买|卖) \d+@([\d.]+)", det)
            if m:
                cur["exit"], cur["exit_t"] = float(m.group(2)), t
            cur["exit_kind"] = det.split()[0]
        elif ev == "closed":
            m = re.search(r"realized=([-\d.]+)", det)
            real = float(m.group(1)) if m else last_real
            sig = re.search(r"sig=(\w+)", det)
            tr = re.search(r"大势=(\S+)", det)
            d = dict(cur or {})
            d.update(pnl=round(real - last_real, 1), sig=sig.group(1) if sig else "",
                     trend=tr.group(1) if tr else "", closed_t=t)
            trades.append(d)
            last_real, cur = real, None
        elif ev == "cancel" and "开仓超时" in det and r[2] not in filled:
            ops["entry_timeouts"].append(str(t)[:8])        # 开仓单挂到超时撤掉、一手没成交
        elif ev == "error":
            m = re.search(r"reason=(\d+)", det)
            if m:
                ops["disc"][m.group(1)] += 1
            elif "登录失败" in det or "认证失败" in det:
                ops["login_fail"][det[:30]] += 1
            else:
                ops["errors"][det[:40]] += 1
        elif ev == "lag":
            m = re.search(r"行情延迟 ([\d.]+) 秒", det)
            if m:
                v = float(m.group(1))
                ops["lag_max"] = max(ops["lag_max"], v)
                ops["lag_n"] += 1
                ops["lag_n30"] += v >= 30
            elif "未确认" in det:
                ops["cxl_unack"] += 1
        elif ev == "halt":
            ops["halts"].append(f"{t} {det}")
        elif ev == "reject":
            ops["rejects"][det.split(":", 1)[-1].strip()[:40]] += 1
        elif ev == "adopt":
            ops["adopt"].append(f"{t} {det}")
        elif ev == "carry":
            ops["carry"].append(f"{t} {det}")
        elif ev == "skip":
            why = _skip_reasons(det)
            ops["skips"][why[:50]] += 1
            mh = re.search(r"'hms': '([\d:]{8})", det)
            if mh:
                ops["skip_by_hms"][mh.group(1)] = why
            else:                                   # "L2 卖一 5760.0 高于信号价+2.5，放弃" 不带信号时间：按本机时间对
                ops["skip_by_hms"].setdefault(str(t)[:8], why)
        elif ev == "positions":
            ops["last_pos"] = (t, det)
    return trades, ops


def own_position(ops, inst):
    if not ops["last_pos"]:
        return None
    t, det = ops["last_pos"]
    try:
        lst = eval(det, {"__builtins__": {}}) if det.startswith("[") else []
    except Exception:
        return None
    n = sum(int(x.get("pos", 0)) * (1 if str(x.get("dir")) == "2" else -1)
            for x in lst if str(x.get("inst", "")).lower() == inst.lower())
    return (t, n)


# ---------------------------------------------------------------- 回放
def load_ticks(path, inst):
    if not path:
        return None
    # 进程被强杀后重启，文件里可能有半行拼接出的坏行（12-10 IM 第 8674 行 21 列）：跳过坏行，数值列强制转数字
    t = pd.read_csv(path, usecols=lambda c: c in ("inst", "hms", "last", "vol", "bid1", "ask1"),
                    on_bad_lines="skip", engine="python", dtype=str)
    for c in ("last", "vol", "bid1", "ask1"):
        if c in t.columns:
            t[c] = pd.to_numeric(t[c], errors="coerce")
    t = t[(t.inst == inst) & (t.vol > 0) & t["last"].notna()].copy()
    if t.empty:
        return None
    t["k"] = t.hms.astype(str).map(tkey)
    return t.sort_values("k", kind="stable").reset_index(drop=True)


def cost_pts(prof, px):
    if oc is None or prof not in oc.PROFILES:
        return 0.0
    c = oc.PROFILES[prof]["cfg"]
    m = c["multiplier"]
    fee = px * (c.get("fee_open", 0) + c.get("fee_close_today", 0)) + \
        (c.get("fee_per_lot_open", 0) + c.get("fee_per_lot_close_today", 0) + 2 * c.get("broker_fee_per_side", 0)) / m
    return fee + TICK_OVR.get(prof, c["tick"])           # + 入场 1 跳滑点


def mult_of(prof):
    if oc is None or prof not in oc.PROFILES:
        return 1
    return oc.PROFILES[prof]["cfg"]["multiplier"]


def _opp(t, j, side, entry=True):
    """j 这笔 tick 的对手价：买入用卖一、卖出用买一；没有盘口就返回 None"""
    col = ("ask1" if side > 0 else "bid1") if entry else ("bid1" if side > 0 else "ask1")
    if col not in t.columns:
        return None
    v = t[col].iloc[j]
    return float(v) if pd.notna(v) and 0 < v < 1e12 else None


def simulate(t, sig_row, prof, entry_at_market=False, entry_px=None):
    """从信号那一刻起：先到止损 / 先到 T1 / 午休 11:28 / 收盘或夜盘强平。返回 (结果, 每手净盈亏元)
    entry_at_market：下单器因滑点跳过的信号，入场价用当时的对手价（不再另加 1 跳滑点）"""
    h = str(sig_row["hms"])[:8]
    idx = t.index[t.k >= tkey(h)]
    if not len(idx):
        return "无行情", None
    i0, side = idx[0], int(sig_row["side"])
    e, st, t1 = float(sig_row["entry"]), float(sig_row["stop"]), float(sig_row["t1"])
    slip = 1.0
    if entry_at_market:
        m = entry_px if entry_px else _opp(t, i0, side, entry=True)   # 优先用跳过记录里的卖一 / 买一
        if m is not None:
            e, slip = m, 0.0
    night = is_night(h)
    ncut = NIGHT_FLAT.get(prof)
    if (not night and (h[:5] >= "14:55" or "11:28" <= h[:5] < "13:00")) or (night and ncut and nn(h[:5]) >= nn(ncut)):
        return "已过强平时间", None          # 这时本来就不能开仓，不算反事实
    lunch = (not night) and h < "11:30"
    px, hms = t["last"].values, t.hms.astype(str).values
    tick = TICK_OVR.get(prof, oc.PROFILES[prof]["cfg"]["tick"] if oc and prof in oc.PROFILES else 0)
    cost = cost_pts(prof, e) - (1 - slip) * tick
    if (t1 - e) * side <= 0 and i0 + 1 < len(t):
        # T1 在亏损一侧（"T1方向"拦下的信号）：去掉这条规则的话，成交后挂出的 T1 限价单是可立即成交的价格，
        # 会马上按对手价成交（卖单成交在买一，不会成交在更差的 T1）→ 等于开仓后立刻按对手价平掉
        x = _opp(t, i0 + 1, side, entry=False)
        x = x if x is not None else px_at(t, i0 + 1)
        return "T1错侧即成交", round(((x - e) * side - cost) * mult_of(prof), 0)
    res, x = None, None
    j = i0
    for j in range(i0 + 1, len(t)):
        hh = hms[j][:5]
        if night and not is_night(hms[j]):
            res, x = "夜盘强平", px[j - 1]
            break
        if night and ncut and nn(hh) >= nn(ncut):
            res, x = "夜盘强平", px[j]
            break
        if not night and hh >= "14:55":
            res, x = "收盘强平", px[j]
            break
        if lunch and "11:28" <= hh < "13:00":
            res, x = "午休前平", px[j]
            break
        p = px[j]
        if (p - st) * side <= 0:
            res, x = "止损", st
            break
        if (p - t1) * side >= 0:
            res, x = "T1", t1
            break
    if x is None:
        # tick 走完了还没到止损 / T1 / 强平时点：多半是交易日还没结束（夜盘时段跑复盘），结果未知，不计入
        return "未完成", None
    return res, round(((x - e) * side - cost) * mult_of(prof), 0)


def px_at(t, j):
    return float(t["last"].iloc[j])


# 交易员有意打开 L3/S3 回踩实盘的品种（IM 12-03 起，EC 12-04 起）；新开品种时在这里加
PULLBACK_LIVE = {"im", "ec"}


def _match_timeout(tos, h):
    """信号 h 之后 0~20 秒内的开仓超时撤单（挂单超时一般 5 秒，加上本机时钟误差）"""
    try:
        base = datetime.strptime(h, "%H:%M:%S")
    except ValueError:
        return None
    for x in tos:
        try:
            d = (datetime.strptime(x, "%H:%M:%S") - base).total_seconds()
        except ValueError:
            continue
        if -3 <= d <= 20:
            return x
    return None


def _skip_reasons(det):
    """下单器 skip 记录 → 可读原因。原因列表是 Python 列表的 repr（"{信号} ['原因1', '原因2']"），
    解析后用"；"连接；解析不了（如"L2 卖一 … 放弃"这种纯文本）原样返回"""
    m = re.search(r"(\[.*\])\s*$", det)
    if m:
        try:
            v = ast.literal_eval(m.group(1))
            if isinstance(v, (list, tuple)):
                return "；".join(str(x).strip() for x in v if str(x).strip())
        except (ValueError, SyntaxError):
            return m.group(1)[1:-1].strip("'\" ")
    return det.strip("'\" ")


def _skip_why(m, h):
    """信号时间 h 前后 3 秒内的下单器跳过记录（本机时钟和交易所时间差几秒，两个方向都有）"""
    try:
        base = datetime.strptime(h, "%H:%M:%S")
    except ValueError:
        return m.get(h, "")
    for d in (0, 1, -1, 2, -2, 3, -3):
        k = (base + timedelta(seconds=d)).strftime("%H:%M:%S")
        if k in m:
            return m[k]
    return ""


# ---------------------------------------------------------------- 主流程
def _read_csv_safe(path):
    """0 字节或只有半行的文件（程序刚启动还没写入）当作空表"""
    try:
        return pd.read_csv(path)
    except (pd.errors.EmptyDataError, FileNotFoundError):
        return pd.DataFrame()


def review_inst(inst, files):
    prof = prof_of(inst)
    trades, ops = parse_orders(files.get("orders"))
    state = {}
    if files.get("exec_state"):
        try:
            state = json.load(open(files["exec_state"], encoding="utf-8"))
        except Exception:
            pass
    ticks = load_ticks(files.get("ticks"), inst)
    blocked, executed_sig = [], 0
    if files.get("features"):
        fe = _read_csv_safe(files["features"])
        tos = list(ops["entry_timeouts"])
        for _, r in fe.iterrows():
            if int(r.get("executed", 0) or 0):
                to = _match_timeout(tos, str(r["hms"])[:8])
                if to is None:
                    executed_sig += 1
                    continue
                tos.remove(to)                     # 放行了但开仓单超时撤单、没有成交：按对手价入场算反事实
                res, pnl = simulate(ticks, r, prof, entry_at_market=True) if ticks is not None else ("无tick", None)
                blocked.append(dict(hms=str(r["hms"])[:8], sig=r["sig"], side=int(r["side"]), z=r.get("z"),
                                    cats=["开仓超时未成交"], reasons=f"开仓超时未成交（{to} 撤单）", result=res, pnl=pnl))
                ops["skips"]["开仓超时未成交"] += 1
                continue
            reasons = str(r.get("blocked", "") if pd.notna(r.get("blocked")) else "")
            why = "" if reasons else _skip_why(ops["skip_by_hms"], str(r["hms"])[:8])
            cats = categorize(reasons) if reasons else ([c for c in categorize(why) if c != "其他"] or ["下单器跳过"])
            mkt = (not reasons) and ("高于信号价" in why or "低于信号价" in why or "滑点" in why)
            mp = re.search(r"[买卖]一 ([\d.]+)", why) if mkt else None
            res, pnl = simulate(ticks, r, prof, entry_at_market=mkt, entry_px=float(mp.group(1)) if mp else None) \
                if ticks is not None else ("无tick", None)
            blocked.append(dict(hms=str(r["hms"])[:8], sig=r["sig"], side=int(r["side"]), z=r.get("z"),
                                cats=cats, reasons=reasons or ("下单器跳过：" + why if why else "下单器未执行（原因未记录）"),
                                result=res, pnl=pnl))
    # EC 自己的下单器 closed 行不带 sig=：按顺序对上 features 里已执行的信号
    if files.get("features") and any(not t.get("sig") for t in trades):
        fe2 = _read_csv_safe(files["features"])
        ex = [str(x) for x in fe2.query("executed == 1")["sig"]] if "executed" in fe2.columns else []
        for t, sg in zip(trades, ex):
            t["sig"] = t.get("sig") or sg
    day_info = {"no_tick": True} if files.get("ticks") else {}
    if ticks is not None:
        has_night = bool(ticks.hms.astype(str).map(is_night).any())
        day_info = dict(open=float(ticks["last"].iloc[0]), high=float(ticks["last"].max()),
                        low=float(ticks["last"].min()), close=float(ticks["last"].iloc[-1]),
                        has_night=has_night, need_night=prof in NIGHT_FLAT)
    pos = own_position(ops, inst)
    return dict(inst=inst, prof=prof, realized=round(float(state.get("realized", sum(x["pnl"] for x in trades))), 1),
                halt=state.get("halt_reason", ""), trades=trades, blocked=blocked, ops=ops, day=day_info,
                last_pos=pos, files={k: os.path.basename(v) for k, v in files.items()})


def ops_flags(r):
    o, fl = r["ops"], []
    if sum(o["disc"].values()) >= 3:
        fl.append(f"断线 {sum(o['disc'].values())} 次（" + "、".join(f"{k}×{v}" for k, v in o["disc"].items()) + "）")
    if o["login_fail"]:
        fl.append("登录/认证失败：" + "；".join(f"{k}×{v}" for k, v in o["login_fail"].items()))
    if o["lag_max"] >= 30:
        fl.append(f"行情延迟最大 {o['lag_max']:.0f} 秒（≥30 秒 {o['lag_n30']} 次）")
    if o["halts"]:
        fl.append("停机：" + o["halts"][-1])
    if r["halt"]:
        fl.append("exec_state 停机原因：" + r["halt"])
    if o["cxl_unack"]:
        fl.append(f"撤单未确认 {o['cxl_unack']} 次")
    if o["rejects"]:
        fl.append("拒单：" + "；".join(f"{k}×{v}" for k, v in o["rejects"].items()))
    if o["adopt"]:
        fl.append("处理非本程序持仓：" + o["adopt"][-1])
    if o["carry"]:
        fl.append("收盘后仍有持仓：" + o["carry"][-1])
    sh = [t for t in r["trades"] if t.get("sig") in ("L3", "S3")]
    if sh:
        fl.insert(0, f"回踩 L3/S3 实盘成交 {len(sh)} 笔，合计 {sum(t['pnl'] for t in sh):+,.0f}"
                     "（IM / EC 为有意打开，见 PULLBACK_LIVE；其他品种出现即异常）")
    if r["prof"] not in PULLBACK_LIVE:          # 有意打开回踩实盘的品种之外，L3/S3 必须带"影子信号"
        nm = [b for b in r["blocked"] if b["sig"] in ("L3", "S3") and "影子信号" not in b["reasons"]]
        if nm:
            fl.insert(0, f"!!! {len(nm)} 个 L3/S3 没有影子信号标记（{', '.join(b['hms'] for b in nm[:3])}）："
                         "该品种运行时 pullback_live=true，盈亏比等其他条件一旦满足就会实盘下单，核对配置")
    miss = [k for k in ("orders", "signals", "features", "ticks") if not r["files"].get(k)]
    if "orders" in miss:
        fl.append("缺 orders 文件：成交笔数未知，盈亏取自 exec_state")
    if [k for k in miss if k != "orders"]:
        fl.append("缺文件：" + "、".join(k for k in miss if k != "orders"))
    if r["files"].get("ticks") and r["day"].get("no_tick"):
        fl.append("全天无有效 tick（行情没收到或合约不对）")
    if r["last_pos"] and r["last_pos"][1]:
        fl.append(f"最后一次持仓查询（{r['last_pos'][0]}）本合约净持仓 {r['last_pos'][1]:+d} 手")
    if r["day"].get("need_night") and not r["day"].get("has_night"):
        fl.append("夜盘没有行情数据（夜盘程序没跑或没收到行情）")
    if o["errors"]:
        fl.append("其他错误：" + "；".join(f"{k}×{v}" for k, v in list(o["errors"].items())[:3]))
    return fl


def trend_flag(root, day):
    fs = sorted(glob.glob(os.path.join(root, "**", "trend.json"), recursive=True), key=os.path.getmtime)
    if not fs:
        return "未找到 trend.json（大势过滤不生效）"
    try:
        d = json.load(open(fs[-1], encoding="utf-8"))
        dd = d.get("data_date", "")
        if dd and (pd.Timestamp(day) - pd.Timestamp(dd)).days > TREND_MAX_AGE_DAYS:
            return (f"trend.json 数据日 {dd}，已过期（>{TREND_MAX_AGE_DAYS} 天，大势过滤自动停用）"
                    "—— 请跑 trend_daily.py")
    except Exception as e:
        return f"trend.json 读取失败：{e}"
    return ""


def cat_summary(results):
    agg = defaultdict(lambda: dict(n=0, pnl=0.0, win=0, sole_n=0, sole_pnl=0.0))
    for r in results:
        for b in r["blocked"]:
            if b["pnl"] is None:
                continue
            for c in b["cats"]:
                a = agg[c]
                a["n"] += 1
                a["pnl"] += float(b["pnl"])
                a["win"] += int(b["pnl"] > 0)
                if len(b["cats"]) == 1:
                    a["sole_n"] += 1
                    a["sole_pnl"] += float(b["pnl"])
    return agg


def write_history(path, day, results, agg_by_inst):
    cols = ["date", "inst", "prof", "pnl", "trades", "wins", "blocked_n", "blocked_cf"] + [f"cf_{c}" for c, _ in CATS] + [f"n_{c}" for c, _ in CATS]
    rows = []
    if os.path.exists(path):
        old = pd.read_csv(path, dtype={"date": str})
        rows = old[old.date != day].to_dict("records")
    for r in results:
        a = agg_by_inst[r["inst"]]
        row = dict(date=day, inst=r["inst"], prof=r["prof"], pnl=r["realized"], trades=len(r["trades"]),
                   wins=sum(t["pnl"] > 0 for t in r["trades"]),
                   blocked_n=len(r["blocked"]), blocked_cf=round(sum(b["pnl"] or 0 for b in r["blocked"]), 0))
        for c, _ in CATS:
            row[f"cf_{c}"] = round(a[c]["pnl"], 0) if c in a else 0
            row[f"n_{c}"] = a[c]["n"] if c in a else 0
        rows.append(row)
    pd.DataFrame(rows, columns=cols).sort_values(["date", "inst"]).to_csv(path, index=False)
    return pd.read_csv(path, dtype={"date": str})


def fmt(v):
    return "—" if v is None else f"{v:+,.0f}"


def build_md(day, results, agg, flags_global, hist):
    L = [f"# 订单流日报 {day}", ""]
    tot = sum(r["realized"] for r in results)
    L += [f"**合计净盈亏 {tot:+,.0f} 元**　品种 {len(results)}　成交 {sum(len(r['trades']) for r in results)} 笔", ""]
    if flags_global:
        L += ["> ⚠ " + f for f in flags_global] + [""]
    L += ["## 各品种", "", "| 品种 | 当日行情 | 成交 | 净盈亏 | 被拦信号 | 被拦信号如果做了 |", "|---|---|---|---|---|---|"]
    for r in sorted(results, key=lambda x: -abs(x["realized"])):
        d = r["day"]
        mk = f"{d['open']:g}→{d['close']:g}（{(d['close'] / d['open'] - 1) * 100:+.1f}%，高 {d['high']:g} 低 {d['low']:g}）" if d.get("open") else "无 tick"
        cf = sum(b["pnl"] or 0 for b in r["blocked"])
        L.append(f"| {r['inst']} | {mk} | {len(r['trades'])} | {r['realized']:+,.0f} | {len(r['blocked'])} | {cf:+,.0f} |")
    L += ["", "## 成交明细", "", "| 品种 | 信号 | 方向 | 入场 | 出场 | 大势 | 净盈亏 |", "|---|---|---|---|---|---|---|"]
    for r in results:
        for t in r["trades"]:
            L.append(f"| {r['inst']} | {t.get('sig') or '—'} | {'多' if t.get('side', 0) > 0 else '空'} | "
                     f"{t.get('entry_t', '')} {t.get('entry', '')} | {t.get('exit_t', '')} {t.get('exit', '')} {t.get('exit_kind', '')} | "
                     f"{t.get('trend') or '—'} | {t['pnl']:+,.0f} |")
    L += ["", "## 过滤规则效果（被拦信号用 tick 推算：>0 = 拦错了，<0 = 拦对了）", "",
          "| 规则 | 拦下 | 如果做了 | 其中赚钱 | 仅因这一条被拦 | 仅这一条的盈亏 |", "|---|---|---|---|---|---|"]
    for c, a in sorted(agg.items(), key=lambda x: x[1]["pnl"]):
        L.append(f"| {c} | {a['n']} | {a['pnl']:+,.0f} | {a['win']} | {a['sole_n']} | {a['sole_pnl']:+,.0f} |")
    L += ["", "## 被拦信号明细", "", "| 品种 | 时间 | 信号 | 偏离σ | 推算结果 | 每手 | 拦截原因 |", "|---|---|---|---|---|---|---|"]
    for r in results:
        for b in r["blocked"]:
            z = "" if b["z"] is None or pd.isna(b["z"]) else f"{float(b['z']):+.1f}"
            L.append(f"| {r['inst']} | {b['hms']} | {b['sig']} | {z} | {b['result']} | {fmt(b['pnl'])} | "
                     f"{b['reasons'][:60]} |")
    L += ["", "## 运行异常", ""]
    anyflag = False
    for r in results:
        fl = ops_flags(r)
        if fl:
            anyflag = True
            L.append(f"- **{r['inst']}**：" + "；".join(fl))
    if not anyflag:
        L.append("- 无")
    if hist is not None and len(hist):
        days = sorted(hist.date.unique())[-20:]
        h = hist[hist.date.isin(days)]
        L += ["", f"## 近 {len(days)} 个交易日累计（{days[0]} ~ {days[-1]}）", "",
              "| 品种 | 天数 | 成交 | 胜 | 净盈亏 | 被拦信号如果做了 |", "|---|---|---|---|---|---|"]
        g = h.groupby("inst").agg(d=("date", "nunique"), n=("trades", "sum"), w=("wins", "sum"),
                                  pnl=("pnl", "sum"), cf=("blocked_cf", "sum")).sort_values("pnl", ascending=False)
        for inst, x in g.iterrows():
            L.append(f"| {inst} | {int(x.d)} | {int(x.n)} | {int(x.w)} | {x.pnl:+,.0f} | {x.cf:+,.0f} |")
        cfc = [c for c in h.columns if c.startswith("cf_")]
        s = h[cfc].sum()
        s = s[s != 0].sort_values()
        if len(s):
            L += ["", "| 规则（累计） | 被拦信号如果做了 |", "|---|---|"]
            L += [f"| {k[3:]} | {v:+,.0f} |" for k, v in s.items()]
    L += ["", f"<sub>生成于 {datetime.now():%Y-%m-%d %H:%M:%S}；推算口径：先到止损/T1/午休 11:28/收盘或夜盘强平，"
              f"成本含手续费 + 入场 1 跳滑点；同一信号被多条规则拦时，每条规则都计入。</sub>"]
    return "\n".join(L)


def md_to_html(md, title):
    out, in_tab = [], False
    for line in md.split("\n"):
        if line.startswith("|"):
            cells = [c.strip() for c in line.strip("|").split("|")]
            if all(set(c) <= set("-:") for c in cells):
                continue
            if not in_tab:
                out.append("<table>")
                in_tab = True
                out.append("<tr>" + "".join(f"<th>{html.escape(c)}</th>" for c in cells) + "</tr>")
                continue
            out.append("<tr>" + "".join(f"<td>{html.escape(c)}</td>" for c in cells) + "</tr>")
            continue
        if in_tab:
            out.append("</table>")
            in_tab = False
        esc = html.escape(line).replace("**", "")
        if line.startswith("# "):
            out.append(f"<h1>{esc[2:]}</h1>")
        elif line.startswith("## "):
            out.append(f"<h2>{esc[3:]}</h2>")
        elif line.startswith("&gt; ") or line.startswith("> "):
            out.append(f"<p class=warn>{esc.replace('&gt; ', '')}</p>")
        elif line.startswith("- "):
            out.append(f"<p>• {esc[2:]}</p>")
        elif line:
            out.append(f"<p>{esc}</p>")
    if in_tab:
        out.append("</table>")
    css = ("body{font:14px -apple-system,'PingFang SC',sans-serif;margin:24px;color:#222;background:#fff}"
           "table{border-collapse:collapse;margin:8px 0}td,th{border:1px solid #ddd;padding:4px 8px;text-align:right}"
           "th{background:#f5f5f5}td:first-child,th:first-child{text-align:left}.warn{color:#b45309}"
           "@media(prefers-color-scheme:dark){body{background:#111;color:#ddd}th{background:#222}td,th{border-color:#444}}")
    return f"<!doctype html><meta charset=utf-8><title>{html.escape(title)}</title><style>{css}</style>" + "\n".join(out)


def notify(conf_path, title, lines):
    if oc is None:
        print("[推送] 没有 orderflow_core，跳过")
        return
    conf = json.load(open(conf_path, encoding="utf-8"))
    n = oc.make_notifier(conf)
    if not n:
        print("[推送] 配置里没有 notify_webhook / notify 段，跳过")
        return
    n.send(title, lines, "info")
    import time
    time.sleep(3)                        # 后台推送线程发完再退出


def main():
    ap = argparse.ArgumentParser(description="订单流框架每日复盘")
    ap.add_argument("--root", default=".", help="递归查找各品种文件的目录")
    ap.add_argument("--date", help="交易日 YYYYMMDD，默认取最新一天")
    ap.add_argument("--out", default=None, help="报告目录，默认 <root>/reports")
    ap.add_argument("--notify-config", help="用这个配置文件里的企业微信设置推送摘要")
    a = ap.parse_args()
    found = discover(a.root)
    if not found:
        sys.exit("没有找到 orders/signals/features/ticks 文件")
    day = a.date or max(found)
    if day not in found:
        sys.exit(f"{day} 没有文件；有的日期：{', '.join(sorted(found)[-10:])}")
    out = a.out or os.path.join(a.root, "reports")
    os.makedirs(out, exist_ok=True)
    results, failed = [], []
    for inst, files in sorted(found[day].items()):
        if prof_of(inst) is None:
            continue
        try:
            results.append(review_inst(inst, files))
        except Exception as e:
            print(f"[{inst}] 复盘失败：{e}")
            failed.append(f"{inst}（{type(e).__name__}: {str(e)[:80]}）")
    agg = cat_summary(results)
    agg_by_inst = {r["inst"]: cat_summary([r]) for r in results}
    flags = [f for f in [trend_flag(a.root, day)] if f]
    partial = datetime.now() < datetime.strptime(day, "%Y%m%d") + timedelta(hours=15, minutes=5)
    if partial:
        flags.append(f"交易日 {day} 还没收盘：本报告只含夜盘部分，没走到离场时点的反事实记为\"未完成\"、不计入；"
                     "收盘后重跑会覆盖 history 里当天的数据")
    if failed:                                   # 复盘出错的品种：报告和推送里都要看得到，不能只在控制台打印
        flags.append("复盘失败、未计入今日统计和 history 的品种：" + "；".join(failed))
    hp = os.path.join(out, "review_history.csv")
    if os.path.exists(hp):                       # 前 5 个交易日跑过、今天一个文件都没有的品种
        h = pd.read_csv(hp, dtype={"date": str})
        recent = sorted(d for d in h.date.unique() if d < day)[-5:]
        # "今天没有文件"按 discover 找到的文件判断（复盘失败的品种另有告警，不重复算成没有文件）；
        # 交易日还没收盘（夜盘时段跑）时，没有夜盘的品种（ec、lh、im…）本来就还没有文件，不算
        have = {prof_of(i) for i in found[day]}
        gone = set(h[h.date.isin(recent)].prof) - have
        if partial:
            gone = {g for g in gone if g in NIGHT_FLAT}
        ar = os.path.join(a.root, "autorun.json")
        if os.path.exists(ar):                   # autorun.json 里停用的品种是有意停的，不报
            try:
                prods = json.load(open(ar, encoding="utf-8")).get("products", {})
                gone = {g for g in gone if prods.get(g, {}).get("enabled", True)}
            except Exception:
                pass
        gone = sorted(gone)
        if gone:
            flags.append("近 5 日有记录、今天没有任何文件的品种：" + "、".join(gone) + "（程序没启动？）")
    hist = write_history(os.path.join(out, "review_history.csv"), day, results, agg_by_inst)
    md = build_md(day, results, agg, flags, hist)
    base = os.path.join(out, f"review_{day}")
    open(base + ".md", "w", encoding="utf-8").write(md)
    open(base + ".html", "w", encoding="utf-8").write(md_to_html(md, f"订单流日报 {day}"))
    js = dict(date=day, total=sum(r["realized"] for r in results), flags=flags,
              rules={k: dict(v) for k, v in agg.items()},
              insts=[{**{k: v for k, v in r.items() if k != "ops"},
                      "ops_flags": ops_flags(r),
                      "ops_counts": dict(disconnects=dict(r["ops"]["disc"]), lag_n=r["ops"]["lag_n"],
                                         lag_max=r["ops"]["lag_max"], rejects=sum(r["ops"]["rejects"].values()),
                                         cancel_unack=r["ops"]["cxl_unack"], skips=dict(r["ops"]["skips"]))}
                     for r in results])
    json.dump(js, open(base + ".json", "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=str)
    print(md)
    print(f"\n报告：{base}.md / .html / .json；累计：{os.path.join(out, 'review_history.csv')}")
    if a.notify_config:
        top = sorted(results, key=lambda r: -abs(r["realized"]))[:4]
        lines = [f"合计 {js['total']:+,.0f} 元：" + "，".join(f"{r['inst']} {r['realized']:+,.0f}" for r in top)]
        rule = sorted(agg.items(), key=lambda x: x[1]["pnl"])
        if rule:
            lines.append("被拦信号：" + "，".join(f"{c} {v['n']} 个 {v['pnl']:+,.0f}" for c, v in rule[:3]))
        bad = [f"{r['inst']}：{ops_flags(r)[0]}" for r in results if ops_flags(r)]
        lines += (flags + bad)[:4]
        notify(a.notify_config, f"订单流日报 {day}", lines)


if __name__ == "__main__":
    main()