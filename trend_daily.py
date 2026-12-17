#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
大势标签（每天开盘前跑一次）：按日线给每个品种、每个板块打 上涨/下跌/中性 标签，写入 trend.json。
订单流程序启动时读取，给每个信号标注"顺势/逆势/中性"（只记录，不拦截，攒数据后再决定规则）。

规则（主力连续日线收盘价）：
  上涨：收盘 > 20 日均线，且 20 日均线比 5 个交易日前高
  下跌：收盘 < 20 日均线，且 20 日均线比 5 个交易日前低
  其余：中性
板块：成员标签取平均（上涨 +1 / 中性 0 / 下跌 −1），≥ +0.5 为上涨，≤ −0.5 为下跌，其余中性。

用法：
  python trend_daily.py                     # Tushare（环境变量 TUSHARE_TOKEN），写 ./trend.json
  python trend_daily.py --out D:/of/trend.json
  python trend_daily.py --csv-dir ./daily   # 离线：每个品种一个 <品种>.csv（列 trade_date, close），不连 Tushare
建议：每天 20:30 跑一次（Tushare 日线一般 17:00 后更新），夜盘和次日日盘的程序都读同一份。
"""
import argparse
import json
import os
import sys
import time
from datetime import datetime, timedelta

# 品种 -> Tushare 交易所后缀
EXCH = {
    "EC": "INE", "SC": "INE",
    "LH": "DCE", "P": "DCE", "PG": "DCE", "PP": "DCE", "EG": "DCE", "V": "DCE", "L": "DCE", "EB": "DCE",
    "Y": "DCE", "M": "DCE", "I": "DCE", "J": "DCE",
    "MA": "ZCE", "TA": "ZCE", "SA": "ZCE", "FG": "ZCE", "OI": "ZCE", "UR": "ZCE",
    "CU": "SHF", "AL": "SHF", "ZN": "SHF", "NI": "SHF", "SN": "SHF", "SS": "SHF", "RB": "SHF", "AU": "SHF",
    "AG": "SHF",
    "LC": "GFE", "PS": "GFE", "SI": "GFE",
    "IM": "CFX", "IF": "CFX", "IC": "CFX", "IH": "CFX",
}
# 板块 -> 成员（第一个起是订单流在做的品种，其余用来判断板块方向）
SECTORS = {
    "chem": ("化工", ["MA", "PG", "PP", "TA", "EG", "V", "L", "EB"]),
    "metal": ("有色金属", ["NI", "CU", "AL", "ZN", "SN", "SS"]),
    "newenergy": ("新能源材料", ["LC", "PS", "SI"]),
    "oils": ("油脂", ["P", "Y", "OI"]),
    "hog": ("生猪", ["LH"]),
    "shipping": ("集运", ["EC"]),
    "index": ("股指", ["IM", "IF", "IC", "IH"]),
}
MA_N, SLOPE_N = 20, 5


def label_of(closes):
    """closes: 按日期升序的收盘价列表"""
    if len(closes) < MA_N + SLOPE_N:
        return None
    ma = sum(closes[-MA_N:]) / MA_N
    ma_prev = sum(closes[-MA_N - SLOPE_N:-SLOPE_N]) / MA_N
    c = closes[-1]
    lab = "up" if c > ma and ma > ma_prev else ("down" if c < ma and ma < ma_prev else "neutral")
    return dict(label=lab, close=round(c, 4), ma20=round(ma, 4),
                ma20_slope5_pct=round((ma / ma_prev - 1) * 100, 2),
                ret20_pct=round((c / closes[-MA_N - 1] - 1) * 100, 2) if len(closes) > MA_N else None)


# ---------------- 数据源 ----------------
def tushare_token():
    """token 来源依次：环境变量 TUSHARE_TOKEN → 同目录 tushare_token.txt → ~/.tushare_token → ts.set_token 存的 ~/tk.csv
    （守护进程 / 定时任务拿不到 shell 里 export 的环境变量，所以要有文件兜底）"""
    tok = os.environ.get("TUSHARE_TOKEN", "").strip()
    if tok:
        return tok
    for p in (os.path.join(os.path.dirname(os.path.abspath(__file__)), "tushare_token.txt"),
              os.path.expanduser("~/.tushare_token")):
        if os.path.exists(p):
            tok = open(p, encoding="utf-8").read().strip()
            if tok:
                return tok
    try:
        import tushare as ts
        return (ts.get_token() or "").strip() or None
    except Exception:
        return None


def load_tushare(syms, days=120):
    import tushare as ts
    tok = tushare_token()
    if not tok:
        raise SystemExit("找不到 Tushare token：设环境变量 TUSHARE_TOKEN，或写入同目录 tushare_token.txt / ~/.tushare_token，"
                         "或运行一次 python -c \"import tushare as ts; ts.set_token('你的token')\"（或用 --csv-dir 离线数据）")
    pro = ts.pro_api(tok)
    end = datetime.now().strftime("%Y%m%d")
    start = (datetime.now() - timedelta(days=days)).strftime("%Y%m%d")
    out = {}
    for sym in syms:
        code = f"{sym}.{EXCH[sym]}"
        df = None
        for i in range(3):
            try:
                df = pro.fut_daily(ts_code=code, start_date=start, end_date=end, fields="trade_date,close")
                break
            except Exception as e:                       # 频率限制：等一下重试
                print(f"  {code} 第 {i + 1} 次失败：{e}", flush=True)
                time.sleep(3 * (i + 1))
        if df is None or df.empty:
            # 有的账号连续合约代码取不到日线：用主力映射逐段拼接
            df = _stitch_main(pro, code, start, end)
        if df is None or df.empty:
            print(f"  {code}: 无数据，跳过", flush=True)
            continue
        df = df.dropna().sort_values("trade_date")
        out[sym] = (df["trade_date"].tolist(), df["close"].astype(float).tolist())
        time.sleep(0.35)
    return out


def _stitch_main(pro, code, start, end):
    try:
        mp = pro.fut_mapping(ts_code=code, start_date=start, end_date=end)
    except Exception as e:
        print(f"  {code} 主力映射失败：{e}", flush=True)
        return None
    if mp is None or mp.empty:
        return None
    import pandas as pd
    rows = []
    for real, g in mp.groupby("mapping_ts_code"):
        d = pro.fut_daily(ts_code=real, start_date=g["trade_date"].min(), end_date=g["trade_date"].max(),
                          fields="trade_date,close")
        rows.append(d[d["trade_date"].isin(set(g["trade_date"]))])
        time.sleep(0.35)
    return pd.concat(rows) if rows else None


def load_csv_dir(path, syms):
    import csv
    out = {}
    for sym in syms:
        f = os.path.join(path, f"{sym}.csv")
        if not os.path.exists(f):
            continue
        with open(f, encoding="utf-8") as fh:
            rows = sorted((r["trade_date"], float(r["close"])) for r in csv.DictReader(fh) if r.get("close"))
        out[sym] = ([d for d, _ in rows], [c for _, c in rows])
    return out


def build(data):
    prods, data_date = {}, ""
    for sym, (dates, closes) in data.items():
        lab = label_of(closes)
        if lab:
            lab["date"] = dates[-1]
            prods[sym.lower()] = lab
            data_date = max(data_date, dates[-1])
    secs = {}
    score_of = dict(up=1, neutral=0, down=-1)
    for key, (name, members) in SECTORS.items():
        got = {m.lower(): prods[m.lower()]["label"] for m in members if m.lower() in prods}
        if not got:
            continue
        sc = sum(score_of[v] for v in got.values()) / len(got)
        secs[key] = dict(name=name, label="up" if sc >= 0.5 else ("down" if sc <= -0.5 else "neutral"),
                         score=round(sc, 2), members=got)
    return dict(generated=datetime.now().strftime("%Y-%m-%d %H:%M:%S"), data_date=data_date,
                rule=f"收盘 vs {MA_N} 日均线 + 均线 {SLOPE_N} 日斜率", products=prods, sectors=secs)


def main():
    ap = argparse.ArgumentParser(description="生成大势标签 trend.json")
    ap.add_argument("--out", default="trend.json")
    ap.add_argument("--csv-dir", help="离线日线目录（<品种>.csv，列 trade_date, close）")
    a = ap.parse_args()
    syms = sorted({m for _, ms in SECTORS.values() for m in ms})
    data = load_csv_dir(a.csv_dir, syms) if a.csv_dir else load_tushare(syms)
    if not data:
        sys.exit("没有取到任何日线")
    res = build(data)
    tmp = a.out + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(res, f, ensure_ascii=False, indent=1)
    os.replace(tmp, a.out)
    zh = dict(up="上涨", down="下跌", neutral="中性")
    print(f"大势标签（数据日 {res['data_date']}）→ {a.out}")
    for k, s in res["sectors"].items():
        mem = "  ".join(f"{m.upper()}:{zh[v]}" for m, v in s["members"].items())
        print(f"  {s['name']:<6} {zh[s['label']]:<3}（{s['score']:+.2f}）  {mem}")


if __name__ == "__main__":
    main()
