#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
订单流策略 —— 程序化下单模块（欧线 EC / 生猪 LH 共用；先 SimNow，后实盘）

由 ec_trader.py 泛化而来，信号引擎/合规/配置在 orderflow_core.py。品种入口：
  ec_trader.py（INE 欧线）、lh_trader.py（DCE 生猪）

三种运行方式（以生猪为例，欧线把 lh_trader 换成 ec_trader）：
  1) 离线回放撮合：python lh_trader.py backtest --csv lh_logs/ticks_lh2701_20261028.csv --config lh_simnow.json
  2) SimNow 仿真： python lh_trader.py trade --config lh_simnow.json --env simnow
  3) 实盘（配置 trading.allow_live=true 且 --live-confirm <资金账号>）
  任意环境都可加 --dry-run：信号、风控照常运行，订单只写日志不发送。

下单规则：
  - 只执行通过全部过滤（扣费盈亏比、现货锚、合规、时间、量能）的信号；同一合约同时只持有一笔
  - 开仓：限价单 = 对手价，且不劣于信号价 max_slip_ticks 跳；entry_timeout 秒未成交撤单
  - 止盈：成交后立即挂限价平仓单（1 手在 T1 全平；≥2 手 T1 平一半、T2 平剩余）
  - 止损：本地监控（交易所不支持止损单）。先撤止盈挂单，再发 FAK 平仓单，未成交加滑点重试
  - 平仓标志：INE/SHFE 用"平今"(3)，DCE/CZCE/CFFEX 用"平仓"(1)（交易所先开先平）
  - flatten_time 后强制平仓（默认 14:55:00，不留隔夜）；夜盘品种另有 night_flatten_time（棕榈油 22:55）；
    KILL 文件 = 撤单+平仓+停止开仓
风控：持仓/日内开仓/报单/撤单预算、报单间隔、合规监控、自成交防护、日亏损与连续止损上限、价格合理性。
启动时已有该合约持仓（非本程序管理）：
  unmanaged_policy="block"    只告警、不开新仓（EC 默认）
  unmanaged_policy="same_dir" 只禁止与已有持仓同方向的信号（LH 默认）。DCE 先开先平，
                              同方向开平会先平掉旧仓（如基差策略的空单），所以同方向一律不做
  flatten_unmanaged=True      收盘前强平时连同这部分持仓一起平掉（只用于该合约没有其他策略持仓的品种，如镍）
夜盘品种：夜盘收盘 2 分钟后、无持仓无挂单时程序自动退出（exit_after_night），日盘 08:50 重新启动。
Ctrl+C 退出时若在交易时段且有持仓，先平仓再退出（最多等 15 秒）。直接关窗口不会平仓。
"""
import argparse
import faulthandler
import json
import csv
import os
import signal
import sys
import threading
import time
from datetime import datetime

import orderflow_core as eo

PROFILE = "im"   # 由 main(profile) 设置
D = 1            # 价格小数位（由品种参数设置）
CLOSE_FLAG = "3"  # 平仓标志（INE/SHFE 平今=3，其他交易所平仓=1）

# ---------------- 常量（CTP 字段取值） ----------------
BUY, SELL = "0", "1"
OPEN, CLOSE, CLOSE_TODAY, CLOSE_YDAY = "0", "1", "3", "4"
GFD, IOC = "3", "1"
ST_ALL, ST_PART_Q, ST_PART_NQ, ST_NONE_Q, ST_NONE_NQ, ST_CANCELED, ST_UNKNOWN = "0", "1", "2", "3", "4", "5", "a"
FINAL = (ST_ALL, ST_PART_NQ, ST_NONE_NQ, ST_CANCELED)

# SimNow 常用参数（2024 年起公开资料；前置地址以 SimNow 官网“常用资料”页为准，使用前请核对）
SIMNOW_PROFILE = dict(
    broker_id="9999",
    app_id="simnow_client_test",
    auth_code="0000000000000000",
    # 第一套（与实盘时间一致）：交易 30001/30002/30003，行情 30011/30012/30013
    td_front="tcp://182.254.243.31:30001",
    front="tcp://182.254.243.31:30011",
    # 7x24（非交易时间测试用，行情为回放）：交易 40001，行情 40011
    # td_front="tcp://182.254.243.31:40001", front="tcp://182.254.243.31:40011",
)

TRADING_DEFAULT = dict(
    allow_live=False,         # 实盘总开关
    lots=1,                   # 每个信号开仓手数
    max_position=2,           # 该合约最大持仓手数
    max_daily_open=10,        # 本程序日内开仓手数上限（另受合规 daily_open_limit 约束）
    max_daily_orders=60,      # 本程序日内报单笔数预算
    max_daily_cancels=40,     # 本程序日内撤单笔数预算（交易所红线 500）
    min_order_interval=0.5,   # 两笔请求（报单/撤单）最小间隔秒（1 秒内最多 2 笔，远低于 10 笔）
    max_slip_ticks=10,        # 开仓价最多比信号价差 10 跳（1.0 点）
    slip_risk_frac=0.1,       # 或止损距离的 10%，取两者较大（IM 止损 25 点时容许 2.5 点；11-27 IM 13:00 L2 因只容许 1 点放弃，之后 3 分钟到 T1）
    entry_timeout=5.0,        # 开仓限价单多少秒未成交撤单
    exit_slip_ticks=20,       # 止损/强平 FAK 相对对手价让价跳数
    exit_retries=3,           # 止损 FAK 未成交重试次数（每次再加 exit_slip_ticks）
    cancel_timeout=3.0,       # 撤单确认等待秒数
    max_price_dev_ticks=200,  # 报单价距最新价最大跳数（防错价）
    max_daily_loss=3000.0,    # 日内净亏损上限（元，含估算手续费）
    max_total_loss=0.0,       # 累计净亏损上限（元；0 = 不启用）：历史各日 exec_state 的 realized 加今日，达到即不再开仓（实盘用）
    total_loss_since="",      # 累计起算交易日 YYYYMMDD（空 = 输出目录里全部历史）
    max_consecutive_stops=2,  # 连续止损次数上限
    flatten_time="14:55:00",  # 强平时间
    break_flatten="11:28:00",  # 午休前平仓：11:28-11:30 有持仓就平（空 = 关闭）。11-27 LC 带仓过午休，13:30 跳空 +1.8%，越过止损多亏约 3,600 元
    night_flatten_time="",    # 夜盘强平时间（空 = 该品种不做夜盘，夜盘不开仓）
    max_md_lag=3.0,           # 行情处理延迟超过此秒数不开仓（已扣除本地时钟偏差）
    exchange="INE",
    unmanaged_policy="block",  # 启动时已有非本程序持仓：block=不开仓；same_dir=只禁同方向
    flatten_unmanaged=False,   # True：收盘前强平时连同"非本程序持仓"一起平（该合约没有其他策略持仓时才可打开）
    exit_after_night=True,     # 夜盘品种：夜盘收盘 2 分钟后无持仓即退出，避免整夜挂着（SimNow 夜间反复断线）
    adopt_at_open=False,       # True（需 flatten_unmanaged）：开盘/启动时发现非本程序持仓（如上一时段没平掉的仓）立即平，不等到收盘前
)

# 品种差异（覆盖 TRADING_DEFAULT，配置文件 trading 段再覆盖）
TRADING_PROFILE = {
    # 中金所 IM：1 点 200 元，止损一笔约 3000~5000 元，日亏上限相应放大。
    # 账户里已有 IM 持仓（如对锁仓）时一律不开仓（block）：中金所平仓不分今昨，订单流的平仓单可能动到对锁仓
    "im": dict(exchange="CFFEX", lots=1, max_position=1, max_daily_open=10, max_slip_ticks=5,
               exit_slip_ticks=10, max_price_dev_ticks=250, max_daily_loss=15000.0,
               max_consecutive_stops=3, unmanaged_policy="block"),
}

TICK = 0.1


def now_hms():
    return datetime.now().strftime("%H:%M:%S")


# ======================================================================
#  网关：统一接口。CTP 网关与回放撮合网关实现相同方法和回调
# ======================================================================
class Gateway:
    """回调：on_order(dict) / on_trade(dict) / on_position(list) / on_ready() / on_error(str)"""

    def insert(self, ref, inst, direction, offset, price, volume, tif):
        raise NotImplementedError

    def cancel(self, ref, inst):
        raise NotImplementedError


class CtpGateway(Gateway):
    def __init__(self, conf, cb, log):
        from openctp_ctp import tdapi
        self.T, self.cb, self.log = tdapi, cb, log
        ctp = conf["ctp"]
        self.ctp = ctp
        self.exch = conf["trading"]["exchange"]
        self.inst = conf["instrument"]
        self.front_id = self.session_id = None
        # 报单身份按"报单时的会话"记住：断线重连后 FrontID/SessionID 会变，
        # 旧单的回报和撤单都要用报单当时的会话；交易所编号 OrderSysID 到了以后优先用它撤单（与会话无关）
        self.ref_session = {}       # ref -> (front_id, session_id)
        self.ref_sysid = {}         # ref -> OrderSysID
        self.ready = False
        self.req_id = 10
        T = tdapi

        gw = self

        class Spi(T.CThostFtdcTraderSpi):
            def __init__(self):
                super().__init__()
                flow = os.path.join(ctp["flow_dir"], "trade", "")
                os.makedirs(flow, exist_ok=True)
                self.api = T.CThostFtdcTraderApi.CreateFtdcTraderApi(flow)
                self.api.RegisterSpi(self)
                self.api.RegisterFront(ctp["td_front"])
                self.api.SubscribePrivateTopic(T.THOST_TERT_RESTART)
                self.api.SubscribePublicTopic(T.THOST_TERT_QUICK)
                self.api.Init()

            def OnFrontConnected(self):
                gw.log("交易前置已连接，穿透式认证…")
                r = T.CThostFtdcReqAuthenticateField()
                r.BrokerID, r.UserID, r.AppID, r.AuthCode = ctp["broker_id"], ctp["user_id"], ctp["app_id"], ctp["auth_code"]
                if ctp["user_product_info"]:
                    r.UserProductInfo = ctp["user_product_info"]
                self.api.ReqAuthenticate(r, gw.nid())

            def OnFrontDisconnected(self, reason):
                gw.ready = False
                gw.cb.on_error(f"交易前置断开 reason={reason}（自动重连；断线期间不开新仓）")

            def OnRspAuthenticate(self, rsp, info, rid, last):
                if info and info.ErrorID:
                    return gw.cb.on_error(f"认证失败 {info.ErrorID}: {info.ErrorMsg}")
                r = T.CThostFtdcReqUserLoginField()
                r.BrokerID, r.UserID, r.Password = ctp["broker_id"], ctp["user_id"], ctp["password"]
                if ctp["user_product_info"]:
                    r.UserProductInfo = ctp["user_product_info"]
                eo.req_login(self.api, r, gw.nid())   # 自动适配 6.7.11(Win/Linux) 与 6.7.7(macOS)

            def OnRspUserLogin(self, rsp, info, rid, last):
                if info and info.ErrorID:
                    return gw.cb.on_error(f"登录失败 {info.ErrorID}: {info.ErrorMsg}")
                gw.front_id, gw.session_id = rsp.FrontID, rsp.SessionID
                gw.cb.set_ref_base(int(rsp.MaxOrderRef or 0))
                gw.log(f"登录成功 交易日 {rsp.TradingDay} FrontID {rsp.FrontID} SessionID {rsp.SessionID}")
                if rsp.TradingDay and rsp.TradingDay != eo.tday_str():
                    gw.log(f"!!! 柜台交易日 {rsp.TradingDay} 与本地推算 {eo.tday_str()} 不一致（节假日前后？），"
                           f"输出文件仍按本地推算命名")
                r = T.CThostFtdcSettlementInfoConfirmField()
                r.BrokerID, r.InvestorID = ctp["broker_id"], ctp["user_id"]
                self.api.ReqSettlementInfoConfirm(r, gw.nid())

            def OnRspSettlementInfoConfirm(self, rsp, info, rid, last):
                if info and info.ErrorID:
                    return gw.cb.on_error(f"结算单确认失败 {info.ErrorID}: {info.ErrorMsg}")
                gw.log("结算单已确认，核对合约参数…")
                time.sleep(1.1)  # CTP 查询流控 1 次/秒
                q = T.CThostFtdcQryInstrumentField()
                q.InstrumentID = gw.inst
                self.api.ReqQryInstrument(q, gw.nid())

            def OnRspQryInstrument(self, ins, info, rid, last):
                if ins is not None and ins.InstrumentID == gw.inst:
                    gw.found_inst = True
                    gw.cb.on_instrument(dict(tick=float(ins.PriceTick), mult=int(ins.VolumeMultiple),
                                             exch=ins.ExchangeID))
                if not last:
                    return
                if not getattr(gw, "found_inst", False):
                    gw.cb.on_error(f"柜台查不到合约 {gw.inst}（合约代码写错，或该环境不支持此交易所，如部分 SimNow 环境无广期所）")
                gw.log("查询持仓…")
                time.sleep(1.1)
                q = T.CThostFtdcQryInvestorPositionField()
                q.BrokerID, q.InvestorID = ctp["broker_id"], ctp["user_id"]
                gw._pos = []
                self.api.ReqQryInvestorPosition(q, gw.nid())

            def OnRspQryInvestorPosition(self, p, info, rid, last):
                if p is not None and p.InstrumentID:
                    gw._pos.append(dict(inst=p.InstrumentID, dir=p.PosiDirection, pos=int(p.Position),
                                        today=int(p.TodayPosition), yd=int(p.YdPosition), date=p.PositionDate))
                if last:
                    gw.cb.on_position(gw._pos)
                    gw.ready = True
                    gw.cb.on_ready()

            def OnRspOrderInsert(self, o, info, rid, last):
                if info and info.ErrorID:
                    gw.cb.on_reject(o.OrderRef.strip() if o else "", f"{info.ErrorID}: {info.ErrorMsg}",
                                    o.InstrumentID if o else None)

            def OnErrRtnOrderInsert(self, o, info):
                # 私有流按账户推送：同一账户里其他程序（其他品种、手工下单）的拒单也会推到这里，
                # OrderRef 各会话独立编号可能撞号，所以必须带上合约一起判断是不是自己的
                if info and info.ErrorID:
                    gw.cb.on_reject(o.OrderRef.strip() if o else "", f"{info.ErrorID}: {info.ErrorMsg}",
                                    o.InstrumentID if o else None)

            def OnRspOrderAction(self, a, info, rid, last):
                if info and info.ErrorID:
                    ref = a.OrderRef.strip() if a else ""
                    gw.cb.on_cancel_reject(ref, f"{info.ErrorID}: {info.ErrorMsg}", gw.own_key(ref))

            def OnErrRtnOrderAction(self, a, info):
                # 私有流广播：同账户其他终端/进程的撤单失败也会推到这里，按 FrontID/SessionID 过滤
                if info and info.ErrorID and a:
                    ref = a.OrderRef.strip()
                    gw.cb.on_cancel_reject(ref, f"{info.ErrorID}: {info.ErrorMsg}",
                                           f"{a.FrontID}:{a.SessionID}:{ref}")

            def OnRspError(self, info, rid, last):
                if info and info.ErrorID:
                    gw.cb.on_error(f"请求错误 {info.ErrorID}: {info.ErrorMsg}")

            def OnRtnOrder(self, o):
                try:
                    r0 = o.OrderRef.strip()
                    if gw.ref_session.get(r0) == (o.FrontID, o.SessionID) and o.OrderSysID.strip():
                        gw.ref_sysid[r0] = o.OrderSysID      # 原样保存（含前导空格），撤单时原样回填
                    gw.cb.on_order(dict(
                        inst=o.InstrumentID, ref=o.OrderRef.strip(), front=o.FrontID, session=o.SessionID,
                        key=f"{o.FrontID}:{o.SessionID}:{o.OrderRef.strip()}", sysid=o.OrderSysID.strip(), sysid_raw=o.OrderSysID,
                        status=o.OrderStatus, traded=int(o.VolumeTraded), vol_left=int(o.VolumeTotal),
                        direction=o.Direction, offset=(o.CombOffsetFlag or " ")[0], price=float(o.LimitPrice),
                        insert_time=o.InsertTime, cancel_time=o.CancelTime, hedge=(o.CombHedgeFlag or " ")[0],
                        msg=o.StatusMsg))
                except Exception as e:
                    gw.cb.on_error(f"报单回报处理异常 {e}")

            def OnRtnTrade(self, t):
                try:
                    gw.cb.on_trade(dict(
                        inst=t.InstrumentID, ref=t.OrderRef.strip(), exch=t.ExchangeID, trade_id=t.TradeID.strip(),
                        direction=t.Direction, offset=t.OffsetFlag, volume=int(t.Volume), price=float(t.Price),
                        time=t.TradeTime, hedge=t.HedgeFlag))
                except Exception as e:
                    gw.cb.on_error(f"成交回报处理异常 {e}")

        self.spi = Spi()

    def nid(self):
        self.req_id += 1
        return self.req_id

    def own_key(self, ref):
        fs = self.ref_session.get(ref)
        return f"{fs[0]}:{fs[1]}:{ref}" if fs else f"{self.front_id}:{self.session_id}:{ref}"

    def insert(self, ref, inst, direction, offset, price, volume, tif):
        T, ctp = self.T, self.ctp
        self.ref_session[ref] = (self.front_id, self.session_id)
        r = T.CThostFtdcInputOrderField()
        r.BrokerID, r.InvestorID, r.UserID = ctp["broker_id"], ctp["user_id"], ctp["user_id"]
        r.InstrumentID, r.ExchangeID, r.OrderRef = inst, self.exch, ref
        r.OrderPriceType = "2"            # 限价
        r.Direction, r.CombOffsetFlag, r.CombHedgeFlag = direction, offset, "1"   # 投机
        r.LimitPrice, r.VolumeTotalOriginal = float(price), int(volume)
        r.TimeCondition = tif             # GFD=3 / IOC=1（FAK）
        r.VolumeCondition, r.MinVolume = "1", 1
        r.ContingentCondition, r.ForceCloseReason = "1", "0"
        r.IsAutoSuspend, r.UserForceClose = 0, 0
        return self.spi.api.ReqOrderInsert(r, self.nid())

    def cancel(self, ref, inst):
        T, ctp = self.T, self.ctp
        a = T.CThostFtdcInputOrderActionField()
        a.BrokerID, a.InvestorID, a.UserID = ctp["broker_id"], ctp["user_id"], ctp["user_id"]
        a.InstrumentID, a.ExchangeID, a.ActionFlag = inst, self.exch, "0"
        sysid = self.ref_sysid.get(ref)
        if sysid:                       # 交易所报单编号：跨会话有效（断线重连后也能撤）
            a.OrderSysID = sysid
        else:
            a.OrderRef = ref
            a.FrontID, a.SessionID = self.ref_session.get(ref, (self.front_id, self.session_id))
        return self.spi.api.ReqOrderAction(a, self.nid())

    def cancel_foreign(self, f, inst):
        """撤同账户其他会话（含本程序重启前）的挂单：有交易所编号按编号撤，否则按 FrontID/SessionID/OrderRef"""
        T, ctp = self.T, self.ctp
        a = T.CThostFtdcInputOrderActionField()
        a.BrokerID, a.InvestorID, a.UserID = ctp["broker_id"], ctp["user_id"], ctp["user_id"]
        a.InstrumentID, a.ExchangeID, a.ActionFlag = inst, self.exch, "0"
        if f.get("sysid_raw", "").strip():
            a.OrderSysID = f["sysid_raw"]
        else:
            a.FrontID, a.SessionID, a.OrderRef = int(f["front"]), int(f["session"]), f["ref"]
        return self.spi.api.ReqOrderAction(a, self.nid())


class SimGateway(Gateway):
    """回放撮合：限价买单在 卖一≤限价 时按 min(限价, 卖一) 成交（卖单对称）；IOC 未成交部分即撤。
    不模拟排队与部分成交——结果偏乐观，只用于验证下单逻辑，不作收益评估。"""

    def __init__(self, cb, log, exch="INE"):
        self.cb, self.log, self.exch = cb, log, exch
        self.front_id, self.session_id = 1, 1
        self.orders = {}
        self.snap = None
        self.tid = 0
        self.ready = True

    def own_key(self, ref):
        return f"1:1:{ref}"

    def _rtn(self, o):
        self.cb.on_order(dict(inst=o["inst"], ref=o["ref"], front=1, session=1, key=self.own_key(o["ref"]),
                              sysid=f"S{o['ref']}", status=o["status"], traded=o["traded"],
                              vol_left=o["vol"] - o["traded"], direction=o["dir"], offset=o["off"],
                              price=o["price"], insert_time=o["t"], cancel_time=o.get("ct", ""), hedge="1", msg=""))

    def insert(self, ref, inst, direction, offset, price, volume, tif):
        hms = self.snap.hms[:8] if self.snap else now_hms()
        o = dict(ref=ref, inst=inst, dir=direction, off=offset, price=price, vol=volume, traded=0,
                 tif=tif, status=ST_NONE_Q, t=hms)
        self.orders[ref] = o
        self._rtn(o)
        self._match(o, aggressive=True)
        if o["status"] not in FINAL and tif == IOC:      # FAK 未成交部分由交易所撤销
            o["status"], o["ct"] = ST_CANCELED, hms
            self._rtn(o)
        return 0

    def cancel(self, ref, inst):
        o = self.orders.get(ref)
        if o and o["status"] not in FINAL:
            o["status"], o["ct"] = ST_CANCELED, (self.snap.hms[:8] if self.snap else now_hms())
            self._rtn(o)
        return 0

    def cancel_foreign(self, f, inst):
        return 0

    def _match(self, o, aggressive=False):
        """新报单按对手价成交；已挂单在价格穿过时按挂单价成交"""
        s = self.snap
        if not s or o["status"] in FINAL:
            return
        if o["dir"] == BUY and eo.ok(s.ask) and s.ask <= o["price"] + 1e-9:
            px = min(o["price"], s.ask) if aggressive else o["price"]
        elif o["dir"] == SELL and eo.ok(s.bid) and s.bid >= o["price"] - 1e-9:
            px = max(o["price"], s.bid) if aggressive else o["price"]
        else:
            return
        q = o["vol"] - o["traded"]
        o["traded"] += q
        o["status"] = ST_ALL
        self.tid += 1
        self._rtn(o)
        self.cb.on_trade(dict(inst=o["inst"], ref=o["ref"], exch=self.exch, trade_id=f"T{self.tid}",
                              direction=o["dir"], offset=o["off"], volume=q, price=px, time=s.hms[:8], hedge="1"))

    def on_snap(self, s):
        self.snap = s
        for o in list(self.orders.values()):
            if o["tif"] == GFD:
                self._match(o)


# ======================================================================
#  执行器：信号 → 订单状态机 + 风控
# ======================================================================
class Executor:
    def __init__(self, conf, inst, cfg, mon, log, out_dir, dry_run=False):
        self.conf, self.inst, self.cfg, self.mon, self.log = conf, inst, cfg, mon, log
        self.tc = conf["trading"]
        self.dry = dry_run
        self.notifier = None        # 企业微信推送器（orderflow_core.make_notifier）
        self.gw = None
        self.ref_base = int(time.time()) % 100000 * 1000
        self.ref_seq = 0
        self.orders = {}            # ref -> 本程序订单
        self.foreign_live = {}      # key -> {dir, price, sysid_raw, front, session, ref} 其他终端/会话在该合约的挂单
        self.carry_flatten = False  # 收盘时没平掉的持仓：下个时段开盘立即平
        self.state = "FLAT"         # FLAT / ENTERING / OPEN / EXIT_CANCELING / EXITING / HALT
        self.pos = 0                # 本程序管理的净持仓（多为正）
        self.avg = 0.0
        self.plan = None            # 当前信号计划
        self.unmanaged = 0          # 非本程序持仓
        self.opened_today = 0
        self.n_orders = self.n_cancels = 0
        self.last_req = 0.0
        self.realized = 0.0
        self.prior_realized = 0.0   # 之前各交易日累计净盈亏（max_total_loss 用）
        self.consec_stops = 0
        self.halt_reason = ""
        self.exit_reason = ""
        self.exit_tries = 0
        self.ready = False
        self.snap = None
        self.limits = (None, None)  # 跌停, 涨停
        self.lag_hist = []          # [(本地时刻, 行情延迟)]：10 分钟内最小值当作本地时钟偏差基线
        self.md_lag = 0.0           # 扣掉基线后的行情处理延迟（秒）
        self.lag_warn_t = 0.0
        day = eo.tday_str()
        self.f = open(os.path.join(out_dir, f"orders_{inst}_{day}.csv"), "a", newline="", encoding="utf-8")
        self.w = csv.writer(self.f)
        if self.f.tell() == 0:
            self.w.writerow(["local_time", "event", "ref", "detail"])

    # ---------- 记录 ----------
    def rec(self, ev, ref="", detail=""):
        self.w.writerow([datetime.now().strftime("%H:%M:%S.%f")[:-3], ev, ref, detail])
        self.f.flush()

    def say(self, m):
        hms = self.snap.hms if self.snap else now_hms()
        self.log(f"[{hms}] [交易] {m}")

    # ---------- 网关回调 ----------
    def set_ref_base(self, max_ref):
        self.ref_base = max(self.ref_base, max_ref + 1)

    def on_instrument(self, d):
        """登录后向柜台核对乘数/最小变动价位/交易所，不一致以柜台为准（信号引擎与下单共用同一个 cfg）"""
        global TICK, CLOSE_FLAG
        msgs = []
        if d["tick"] > 0 and abs(d["tick"] - TICK) > 1e-9:
            msgs.append(f"最小变动价位 配置 {TICK} → 柜台 {d['tick']}")
            TICK = d["tick"]
            self.cfg["tick"] = d["tick"]
        if d["mult"] > 0 and d["mult"] != self.cfg["multiplier"]:
            msgs.append(f"合约乘数 配置 {self.cfg['multiplier']} → 柜台 {d['mult']}")
            self.cfg["multiplier"] = d["mult"]
        if d["exch"] and d["exch"] != self.tc["exchange"]:
            msgs.append(f"交易所 配置 {self.tc['exchange']} → 柜台 {d['exch']}")
            self.tc["exchange"] = d["exch"]
            if self.gw is not None:
                self.gw.exch = d["exch"]
            CLOSE_FLAG = CLOSE_TODAY if d["exch"] in ("INE", "SHFE") else CLOSE
        self.say("合约参数核对：" + ("；".join(msgs) + "（已按柜台修正）" if msgs else
                 f"一致（跳 {TICK}，乘数 {self.cfg['multiplier']}，{self.tc['exchange']}）"))

    def _online(self):
        """交易通道可用：登录就绪且当前没有断线（断线时网关 ready=False，重连登录后恢复）"""
        return self.ready and getattr(self.gw, "ready", True)

    def on_ready(self):
        self.ready = True
        self.say("交易通道就绪" + ("（DRY-RUN：订单不发送）" if self.dry else ""))

    def ntf(self, title, lines, level="info"):
        if self.notifier:
            try:
                self.notifier.send(f"{self.inst.upper()} {title}" + ("（DRY）" if self.dry else ""), lines, level)
            except Exception as e:
                self.say(f"推送异常: {e}")

    def on_error(self, m):
        self.say(f"错误：{m}")
        self.rec("error", "", m)
        self.ntf("交易通道错误", [m], "alert")

    def on_position(self, plist):
        mine = [p for p in plist if p["inst"] == self.inst and p["pos"] > 0]
        # 账户持仓减去本程序自己的持仓（断线重连后重新查持仓时，本程序的仓位也在里面）
        own = abs(self.pos)
        own_dir = (1 if self.pos > 0 else -1) if self.pos else 0
        detail = []
        for p in mine:
            sign, q, td, yd = (1 if p["dir"] == "2" else -1), p["pos"], p.get("today", 0) or 0, p.get("yd", 0) or 0
            if own and sign == own_dir:
                take = min(own, q)
                q, own = q - take, own - take
                td = max(td - take, 0)          # 本程序的仓都是今仓
                yd = min(yd, q)
            if q > 0:
                detail.append((sign, q, td, yd))
        self.unmanaged_detail = detail
        self.unmanaged = sum(x[1] for x in detail)
        self.unmanaged_dirs = {x[0] for x in detail}   # PosiDirection 2=多 3=空
        if detail:
            if self.tc["unmanaged_policy"] == "same_dir":
                names = "/".join("多" if d > 0 else "空" for d in sorted(self.unmanaged_dirs))
                self.say(f"启动时已有 {self.inst} {names}单 {self.unmanaged} 手（非本程序管理）：同方向信号不开仓，"
                         f"反方向照常（先开先平，同方向开平会动到旧仓）"
                         + ("；收盘前强平时一并平掉" if self.tc["flatten_unmanaged"] else ""))
            else:
                self.say(f"启动时已有 {self.inst} 持仓 {mine}：非本程序管理，不开新仓，请手动处理后重启")
        self.rec("positions", "", str(plist))

    def on_reject(self, ref, msg, inst=None):
        o = self.orders.get(ref)
        if (inst and inst != self.inst) or o is None:
            # 不是本程序的单（同账户其他程序 / 手工单）：只记录，不报警、不动本程序的订单
            self.say(f"[同账户其他程序] {inst or '?'} 报单被拒 ref={ref}: {msg}（与本程序无关）")
            self.rec("foreign_reject", ref, f"{inst or '?'} {msg}")
            return
        if o.get("dead"):
            # 同一笔拒单 CTP 会推两次（OnRspOrderInsert + OnErrRtnOrderInsert）：第二次忽略，
            # 否则平仓重试次数被重复累加（11-24 NI 两张单就数到"平仓 6 次"停机）
            return
        self.say(f"报单被拒 ref={ref}: {msg}")
        self.rec("reject", ref, msg)
        self.ntf("报单被拒", [f"{o['role']} ref={ref}: {msg}"], "alert")
        if o:
            o["status"] = ST_CANCELED
            o["dead"] = True
            if o["role"] in ("T1", "T2") and self.pos != 0:
                self.say(f"!!! {o['role']} 止盈单被拒，当前 {self.pos} 手只剩本地止损/收盘强平保护")
                self.ntf(f"{o['role']} 止盈单被拒", [msg, f"持仓 {self.pos} 手，只剩本地止损/强平"], "alert")
            self._after_order_final(o)

    def on_cancel_reject(self, ref, msg, key=None):
        if ref not in self.orders or (key and self.gw and key != self.gw.own_key(ref)):
            return                  # 不是本进程的单（同账户其他品种程序的撤单失败）
        self.say(f"撤单被拒 ref={ref}: {msg}")
        self.rec("cancel_reject", ref, msg)

    def on_order(self, d):
        if self.mon:
            self.mon.on_order(d)
        if d["inst"] != self.inst:
            return
        o = self.orders.get(d["ref"]) if self.gw and d["key"] == self.gw.own_key(d["ref"]) else None
        if o is not None and not o.get("acked"):
            o["acked"] = True
            lag = time.time() - o["t0"] if not isinstance(self.gw, SimGateway) else 0
            if lag > 3:
                self.rec("lag", d["ref"], f"报单回报延迟 {lag:.1f} 秒")
        if o is None:           # 其他终端/会话的单：只跟踪挂单方向用于自成交防护
            if d["status"] in FINAL:
                self.foreign_live.pop(d["key"], None)
            else:
                f = self.foreign_live.get(d["key"]) or {}
                f.update(dir=d["direction"], price=d["price"], offset=d["offset"], sysid_raw=d.get("sysid_raw", d["sysid"]),
                         front=d["front"], session=d["session"], ref=d["ref"])
                self.foreign_live[d["key"]] = f
            return
        prev = o["status"]
        o["status"], o["left"] = d["status"], d["vol_left"]
        o["traded_rtn"] = max(o.get("traded_rtn", 0), d["traded"])
        if prev != d["status"]:
            self.rec("order", d["ref"], f"status={d['status']} traded={d['traded']} left={d['vol_left']} {d['msg']}")
        if d["status"] in FINAL and not o.get("dead"):
            o["dead"] = True
            if o["filled"] < o["traded_rtn"]:     # 报单回报先于成交回报到达：等成交回报齐了再处理
                o["pending_final"] = True
            else:
                self._after_order_final(o)

    def on_trade(self, t):
        if self.mon:
            self.mon.on_trade(t)
        if t["inst"] != self.inst:
            return
        o = self.orders.get(t["ref"])
        if o is None or t["trade_id"] in o["tids"]:
            return
        o["tids"].add(t["trade_id"])
        q, px = t["volume"], t["price"]
        o["filled"] += q
        sgn = 1 if t["direction"] == BUY else -1
        fee = px * self.cfg["multiplier"] * q * (self.cfg["fee_open"] if t["offset"] == OPEN else self.cfg["fee_close_today"])
        fee += (self.cfg["broker_fee_per_side"]
                + self.cfg.get("fee_per_lot_open" if t["offset"] == OPEN else "fee_per_lot_close_today", 0.0)) * q
        self.realized -= fee
        if t["offset"] == OPEN:
            self.avg = (self.avg * abs(self.pos) + px * q) / (abs(self.pos) + q)
            self.pos += sgn * q
            self.opened_today += q
        else:
            pnl = (px - self.avg) * (-sgn) * q * self.cfg["multiplier"]
            self.realized += pnl
            self.pos += sgn * q
        self.rec("trade", t["ref"], f"{o['role']} {'买' if sgn > 0 else '卖'} {q}@{px} pos={self.pos} 实现净盈亏={self.realized:.0f}")
        self.say(f"成交 {o['role']} {'买' if sgn > 0 else '卖'}{'开' if t['offset'] == OPEN else '平'} {q} 手 @ {px:.{D}f}，"
                 f"持仓 {self.pos}，今日净盈亏 {self.realized:+.0f} 元")
        if o["role"] != "TEST":
            kind = "开仓" if t["offset"] == OPEN else "平仓"
            line = [f"{'买' if sgn > 0 else '卖'}{'开' if t['offset'] == OPEN else '平'} {q} 手 @ {px:.{D}f}（{o['role']}）",
                    f"持仓 {self.pos}，今日净盈亏 {self.realized:+.0f} 元"]
            if t["offset"] == OPEN and self.plan:
                p = self.plan
                line.insert(1, f"信号 {p.get('sig', '')}  止损 {p['stop']:.{D}f}  T1 {p['t1']:.{D}f}  T2 {p['t2']:.{D}f}")
            self.ntf(f"{kind}成交", line, "alert" if t["offset"] == OPEN else "info")
        if o["role"] == "T1" and self.plan and abs(self.pos) > 0:
            be = self.avg + (1 if self.pos > 0 else -1) * self.plan["cost"]
            self.plan["stop"] = be
            self.say(f"T1 成交，剩余 {abs(self.pos)} 手止损移到含费保本价 {be:.{D}f}")
        if o.get("pending_final") and o["filled"] >= o["traded_rtn"]:
            o["pending_final"] = False
            self._after_order_final(o)
        if self.pos == 0 and self.state in ("OPEN", "EXITING", "EXIT_CANCELING"):
            self._closed()

    # ---------- 行情驱动 ----------
    def on_snap(self, s, upper=None, lower=None):
        self.snap = s
        if not isinstance(self.gw, SimGateway):
            self._track_lag(s)
        if upper and lower and eo.ok(upper) and eo.ok(lower):
            self.limits = (lower, upper)
        self.tick()

    def tick(self):
        s = self.snap
        if not s:
            return
        hms = s.hms[:8]
        real = not isinstance(self.gw, SimGateway)
        night_end = self.cfg.get("night_end", "23:00:00" if self.tc["night_flatten_time"] else "")
        dsess = self.cfg.get("day_sessions")
        lhms = datetime.now().strftime("%H:%M:%S") if real else hms
        open_now = eo.in_session(lhms, night_end, dsess)      # 按本机时钟：交易所此刻是否在交易
        day_open = self.cfg.get("day_open", "09:00:00")
        # 强平时间按"快照时间"或"本机时钟"任一到点即算：行情断了/卡住时快照时间停住，不能因此错过强平（11-24 NI）
        cut = eo.past_cutoff(hms, self.tc["flatten_time"], self.tc["night_flatten_time"], day_open) or (
            open_now and eo.past_cutoff(lhms, self.tc["flatten_time"], self.tc["night_flatten_time"], day_open))
        kill = os.path.exists("KILL")
        if kill and self.state != "HALT":
            self._halt("检测到 KILL 文件")
        # 超时处理
        nowt = time.time() if not isinstance(self.gw, SimGateway) else s.ts
        for o in self.orders.values():
            if o.get("dead"):
                continue
            if o["role"] == "ENTRY" and nowt - o["t0"] > self.tc["entry_timeout"] and not o.get("cxl_sent"):
                self._cancel(o, "开仓超时")
            if not o.get("acked") and nowt - o["t0"] > 3 and not o.get("ack_warned"):
                o["ack_warned"] = True      # 3 秒没收到任何报单回报：交易通道卡住，持仓状态暂时未知
                self.say(f"!!! 报单 {o['ref']}（{o['role']}）3 秒无回报，交易回报通道可能卡住")
                self.rec("lag", o["ref"], f"{o['role']} 3 秒无回报")
                self.ntf("交易回报延迟", [f"{o['role']} 报单 3 秒无回报，持仓状态暂时未知",
                                     "请检查网络/柜台；回报到达后程序会自动接管"], "alert")
            if o.get("cxl_sent") and nowt - o["cxl_t"] > self.tc["cancel_timeout"] and not o.get("cxl_warned"):
                o["cxl_warned"] = True
                self.say(f"撤单 {o['ref']} 超过 {self.tc['cancel_timeout']} 秒未确认")
                self.rec("lag", o["ref"], f"撤单 {self.tc['cancel_timeout']} 秒未确认")
            if o.get("cxl_sent") and self.ready and open_now and nowt - o["cxl_t"] > 3 * self.tc["cancel_timeout"]:
                # 收盘后交易所不受理撤单：不计重试，下个时段开盘再撤
                # 撤单一直没确认（如断线重连前后撤单被拒"找不到相应报单"）：重撤，最多 3 次，仍不行就停机报警
                n = o.get("cxl_n", 1)
                if n < 4:
                    o["cxl_sent"], o["cxl_warned"], o["cxl_n"] = False, False, n + 1
                    self._cancel(o, f"撤单重试 {n}")
                elif not o.get("cxl_gaveup"):
                    o["cxl_gaveup"] = True
                    self._halt(f"{o['role']} 单 {o['ref']} 撤单 {n} 次未成功，持仓 {self.pos} 手，请立即人工撤单平仓")
        # 非本程序持仓：收盘前强平时一起平（flatten_unmanaged）
        if (self.tc["flatten_unmanaged"] and self.unmanaged and self.pos == 0 and self.state in ("FLAT", "HALT")
                and not self._live_orders() and self._online() and open_now
                and eo.in_session(hms, night_end, dsess) and (cut or self.tc["adopt_at_open"])):
            self._adopt_unmanaged()
        # 收盘后（交易所已不受理）仍有持仓：不发单，记下来，下个时段一开盘就平
        if self.pos != 0 and not open_now and real:
            if cut and not self.carry_flatten:
                self.carry_flatten = True
                msg = f"已收盘仍有持仓 {self.pos} 手（本该在强平时间平掉，程序/行情在强平前卡住），下个时段开盘立即平仓"
                self.say("!!! " + msg)
                self.rec("carry", "", msg)
                self.ntf("收盘后仍有持仓", [msg, "如需更早处理，请在开盘时用其他终端手动平仓"], "alert")
            return
        if self.carry_flatten and self.pos != 0 and self.state in ("OPEN", "HALT"):
            self.carry_flatten = False
            self.state = "OPEN"
            self._start_exit("上一时段未平的持仓，开盘平仓")
        # 止损 / 强平
        if self.pos != 0 and self.state == "OPEN":
            p = s.last
            stop = self.plan["stop"] if self.plan else None
            if stop is not None and ((self.pos > 0 and p <= stop) or (self.pos < 0 and p >= stop)):
                self._start_exit(f"止损 {stop:.{D}f}", stop_hit=True)
            elif cut:
                self._start_exit("收盘前强平")
            elif self._before_break(hms, lhms):
                self._start_exit("午休前平仓")
            elif kill:
                self._start_exit("KILL")
        if self.pos != 0 and self.state == "HALT" and not self._live_orders():
            self.state = "OPEN"
            self._start_exit("停机平仓:" + self.halt_reason)
        if self.state == "EXIT_CANCELING" and not self._live_orders(roles=("T1", "T2")):
            self._send_exit()
        if getattr(self, "exit_deferred", False) and self._online() and self.pos != 0 \
                and not self._live_orders(roles=("EXIT",)):
            self.say("交易通道已恢复，发出挂起的平仓单")
            self._send_exit()

    def _adopt_unmanaged(self):
        """把非本程序持仓接过来按强平流程平掉。上期所/能源中心昨仓要用"平昨"(4)，今仓用"平今"(3)"""
        sign, q, today, yd = self.unmanaged_detail[0]
        exch = self.tc["exchange"]
        if exch in ("SHFE", "INE") and yd > 0:
            q, off = yd, CLOSE_YDAY
        elif exch in ("SHFE", "INE"):
            q, off = today or q, CLOSE_TODAY
        else:
            off = CLOSE_FLAG
        d0 = self.unmanaged_detail[0]
        rest = d0[1] - q
        self.unmanaged_detail[0] = (sign, rest, today if off == CLOSE_YDAY else 0, 0 if off == CLOSE_YDAY else yd)
        if rest <= 0:
            self.unmanaged_detail.pop(0)
        self.unmanaged = sum(x[1] for x in self.unmanaged_detail)
        self.unmanaged_dirs = {x[0] for x in self.unmanaged_detail}
        self.pos, self.avg = sign * q, self.snap.last
        self.exit_offset = off
        self.plan = {"adopted": True}
        self.state = "OPEN"
        when = "开盘即平" if self.tc["adopt_at_open"] else "收盘前强平"
        self.say(f"{when}非本程序持仓：{'多' if sign > 0 else '空'} {q} 手（{'平昨' if off == CLOSE_YDAY else '平今' if off == CLOSE_TODAY else '平仓'}）")
        self.rec("adopt", "", f"非本程序持仓 {sign * q} 手，{when}")
        self.ntf("强平非本程序持仓", [f"{self.inst} {'多' if sign > 0 else '空'} {q} 手，{when}（不留过时段）"], "alert")
        self._start_exit(f"{when}（非本程序持仓）")

    def _track_lag(self, s):
        """行情延迟 = 本地接收时刻 − 交易所时间，减去 10 分钟内的最小值（≈ 本地时钟偏差）。
        程序被卡住（如 Windows 控制台被点选）时，积压的旧快照会在恢复后一次性涌入，延迟随之飙升"""
        night_end = self.cfg.get("night_end", "23:00:00" if self.cfg.get("night_no_new_after") else "")
        ds = self.cfg.get("day_sessions")
        if not eo.in_session(s.hms, night_end, ds) or not eo.in_session(
                datetime.fromtimestamp(s.ts).strftime("%H:%M:%S"), night_end, ds):
            return      # 收盘/休市那一刻的快照、开盘前和收盘后推送的快照、断线重连后重推的旧快照，交易所时间本来就是旧的，不算延迟
        raw = eo.md_lag(s)
        h = self.lag_hist
        h.append((s.ts, raw))
        while h and s.ts - h[0][0] > 600:
            h.pop(0)
        self.md_lag = raw - min(x for _, x in h)
        if self.md_lag > 5 and s.ts - self.lag_warn_t > 60:
            self.lag_warn_t = s.ts
            self.say(f"!!! 行情处理延迟 {self.md_lag:.0f} 秒（交易所时间 {s.hms[:8]}）")
            self.rec("lag", "", f"行情延迟 {self.md_lag:.0f} 秒 @ {s.hms[:8]}")
            self.ntf("行情处理延迟", [f"延迟 {self.md_lag:.0f} 秒（交易所时间 {s.hms[:8]}）",
                                  "期间信号一律不开仓；检查控制台窗口是否被点选暂停、CPU/网络"], "alert")

    # ---------- 信号入口 ----------
    def on_signal(self, sg):
        reasons = self._entry_checks(sg)
        if reasons:
            self.say(f"信号 {sg['sig']} 不执行：" + "；".join(reasons))
            self.rec("skip", "", f"{sg} {reasons}")
            return False
        s = self.snap
        side = sg["side"]
        lots = self.tc["lots"]
        slip = max(self.tc["max_slip_ticks"] * TICK, self.tc.get("slip_risk_frac", 0) * abs(sg["entry"] - sg["stop"]))
        slip = round(slip / TICK) * TICK
        if side > 0:
            px = s.ask if eo.ok(s.ask) else s.last
            if px > sg["entry"] + slip:
                self.say(f"信号 {sg['sig']} 放弃：卖一 {px:.{D}f} 高于信号价 {sg['entry']:.{D}f}+{slip:.{D}f}")
                self.rec("skip", "", f"{sg['sig']} 卖一 {px:.{D}f} 高于信号价+{slip:.{D}f}，放弃")
                return False
        else:
            px = s.bid if eo.ok(s.bid) else s.last
            if px < sg["entry"] - slip:
                self.say(f"信号 {sg['sig']} 放弃：买一 {px:.{D}f} 低于信号价 {sg['entry']:.{D}f}-{slip:.{D}f}")
                self.rec("skip", "", f"{sg['sig']} 买一 {px:.{D}f} 低于信号价-{slip:.{D}f}，放弃")
                return False
        plan = dict(sg)
        lo, hi = self.limits
        lim = hi if side > 0 else lo
        if lim and (plan["t1"] - lim) * side > 0:
            # 止盈价超出涨跌停：按涨跌停价重算止盈，扣费后盈亏比不够就不做（11-23 LH 涨停附近两次开仓都挂不出 T1）
            t1c = lim
            risk = (px - plan["stop"]) * side
            net_rr = ((t1c - px) * side - plan["cost"]) / (risk + plan["cost"]) if risk > 0 else -1
            need = self.cfg.get("min_net_rr", 1.0)
            if net_rr < need:
                why = (f"T1 {plan['t1']:.{D}f} 超出{'涨' if side > 0 else '跌'}停 {lim:.{D}f}，"
                       f"按停板价算扣费盈亏比 {net_rr:.2f} < {need}")
                self.say(f"信号 {sg['sig']} 放弃：{why}")
                self.rec("skip", "", f"{sg['sig']} {why}")
                return False
            self.say(f"T1 {plan['t1']:.{D}f} 超出停板，改挂 {t1c:.{D}f}（扣费盈亏比 {net_rr:.2f}）")
            plan["t1"] = t1c
            plan["t2"] = t1c if (plan["t2"] - lim) * side > 0 else plan["t2"]
        self.plan = plan
        self.state = "ENTERING"
        return self._send("ENTRY", BUY if side > 0 else SELL, OPEN, px, lots, GFD) is not None

    # ---------- 风控 ----------
    def _entry_checks(self, sg):
        tc, r = self.tc, []
        s = self.snap
        if not self._online():
            r.append("交易通道未就绪或断线中")
        if self.md_lag > self.tc["max_md_lag"]:
            r.append(f"行情延迟 {self.md_lag:.0f} 秒，信号已过期")
        if self.state != "FLAT":
            r.append(f"当前状态 {self.state}，同时只做一笔")
        if self.unmanaged:
            if self.tc["unmanaged_policy"] != "same_dir":
                r.append(f"存在非本程序持仓 {self.unmanaged} 手")
            elif sg["side"] in getattr(self, "unmanaged_dirs", set()):
                r.append(f"已有同方向非本程序持仓 {self.unmanaged} 手（先开先平会平掉旧仓）")
        if self.halt_reason:
            r.append(f"已停机：{self.halt_reason}")
        if s and eo.past_cutoff(s.hms, tc["flatten_time"], tc["night_flatten_time"], self.cfg.get("day_open", "09:00:00")):
            r.append("已过强平时间")
        if abs(self.pos) + tc["lots"] > tc["max_position"]:
            r.append(f"持仓将超 {tc['max_position']} 手")
        if self.opened_today + tc["lots"] > tc["max_daily_open"]:
            r.append(f"本程序日内开仓将超 {tc['max_daily_open']} 手")
        lim = self.conf["compliance"]["daily_open_limit"]
        if lim and self.mon and self.mon.values(self.inst)["opened"] + tc["lots"] > lim * self.conf["compliance"]["stop_ratio"]:
            r.append(f"接近交易所日内开仓限额 {lim}")
        if self.n_orders + 3 > tc["max_daily_orders"]:        # 一笔交易至少要 开+止盈+可能的止损
            r.append("日内报单预算不足")
        if self.n_cancels + 3 > tc["max_daily_cancels"]:
            r.append("日内撤单预算不足")
        if self.realized <= -tc["max_daily_loss"]:
            r.append(f"日内亏损达上限 {tc['max_daily_loss']:.0f} 元")
        if self.consec_stops >= tc["max_consecutive_stops"]:
            r.append(f"连续止损 {self.consec_stops} 次")
        if tc.get("max_total_loss") and self.prior_realized + self.realized <= -tc["max_total_loss"]:
            r.append(f"累计亏损达上限 {tc['max_total_loss']:.0f} 元（累计 {self.prior_realized + self.realized:+.0f}）")
        if self.mon:
            r.extend(self.mon.block_reasons(self.inst))
        want = BUY if sg["side"] > 0 else SELL
        for f in self.foreign_live.values():
            if f["dir"] != want:
                r.append(f"其他终端有反方向挂单 @ {f['price']:.{D}f}（自成交防护）")
                break
        if os.path.exists("KILL"):
            r.append("KILL")
        return r

    def _price_ok(self, px, check_dev=True):
        s = self.snap
        lo, hi = self.limits
        if lo and hi and not (lo - 1e-9 <= px <= hi + 1e-9):
            return f"价格 {px:.{D}f} 超出涨跌停 [{lo:.{D}f}, {hi:.{D}f}]"
        if check_dev and s and abs(px - s.last) > self.tc["max_price_dev_ticks"] * TICK + 1e-9:
            return f"价格 {px:.{D}f} 偏离最新价 {s.last:.{D}f} 过大"
        return ""

    def _throttle(self):
        nowt = time.time() if not isinstance(self.gw, SimGateway) else (self.snap.ts if self.snap else time.time())
        wait = self.tc["min_order_interval"] - (nowt - self.last_req)
        if wait > 0 and not isinstance(self.gw, SimGateway):
            time.sleep(wait)
            nowt = time.time()
        self.last_req = nowt
        return nowt

    # ---------- 发单 / 撤单 ----------
    def _send(self, role, direction, offset, px, vol, tif):
        px = round(round(px / TICK) * TICK, 6)
        bad = self._price_ok(px, check_dev=role in ("ENTRY", "EXIT"))   # 止盈挂单只查涨跌停
        if bad:
            self.say(f"{role} 报单拦截：{bad}")
            self.rec("block", "", f"{role} {bad}")
            if role == "ENTRY":
                self.state, self.plan = "FLAT", None
            return None
        if self.n_orders >= self.tc["max_daily_orders"] and role in ("ENTRY", "T1", "T2"):
            self.say("报单预算用尽，不再新报（止损/强平单不受此限）")
            return None
        nowt = self._throttle()
        self.ref_seq += 1
        ref = str(self.ref_base + self.ref_seq)
        o = dict(ref=ref, role=role, dir=direction, off=offset, price=px, vol=vol, tif=tif, status=ST_UNKNOWN,
                 left=vol, filled=0, tids=set(), t0=nowt)
        self.orders[ref] = o
        self.n_orders += 1
        desc = f"{role} {'买' if direction == BUY else '卖'}{'开' if offset == OPEN else ('平今' if offset == CLOSE_TODAY else '平昨' if offset == CLOSE_YDAY else '平')} {vol}@{px:.{D}f} {'FAK' if tif == IOC else 'GFD'}"
        self.rec("insert", ref, desc + (" [DRY]" if self.dry else ""))
        self.say(("[DRY-RUN] " if self.dry else "") + "报单 " + desc)
        if self.dry:
            o["dead"] = True
            o["status"] = ST_CANCELED
            if role == "ENTRY":
                self.state, self.plan = "FLAT", None
            return ref
        ret = self.gw.insert(ref, self.inst, direction, offset, px, vol, tif)
        if ret not in (0, None):
            self.say(f"报单请求返回 {ret}（-2/-3 为流控），按被拒处理")
            self.on_reject(ref, f"请求返回 {ret}")
        return ref

    def _cancel(self, o, why):
        if o.get("cxl_sent") or o.get("dead"):
            return
        if self.n_cancels >= self.tc["max_daily_cancels"] and o["role"] == "ENTRY":
            self.say("撤单预算用尽：开仓单保留到收盘前强平流程处理")
            return
        nowt = self._throttle()
        o["cxl_sent"], o["cxl_t"] = True, nowt
        self.n_cancels += 1
        self.rec("cancel", o["ref"], why)
        self.say(f"撤单 {o['role']} ref={o['ref']}（{why}）")
        self.gw.cancel(o["ref"], self.inst)

    def _before_break(self, hms, lhms):
        """11:28-11:30（快照时间或本机时钟任一落在区间内）：午休止损失效，开盘跳空可越过止损"""
        bf = self.tc.get("break_flatten")
        if not bf:
            return False
        return any(bf <= h[:8] < "11:30:00" for h in (hms, lhms))

    def _clear_foreign(self):
        """flatten_unmanaged 的品种（该合约只有本程序在做）：平仓前先撤掉同账户其他会话的挂单——
        典型是程序重启前挂的 T1（GFD 夜盘单在日盘仍有效），它冻结了持仓，平仓会报"平今仓位不足"（11-24 NI）。
        返回 True = 已发撤单、还在等回报（最多等 15 秒，之后照常平）"""
        if not (self.tc["flatten_unmanaged"] and self.foreign_live):
            return False
        nowt = time.time()
        for k, f in self.foreign_live.items():
            if not f.get("cxl_t"):
                f["cxl_t"] = nowt
                self.n_cancels += 1
                self.rec("cancel", k, f"撤其他会话挂单 {'买' if f['dir'] == BUY else '卖'} @ {f['price']}（冻结持仓，先撤再平）")
                self.say(f"撤其他会话挂单 {k} @ {f['price']}（冻结持仓，先撤再平）")
                self.gw.cancel_foreign(f, self.inst)
        return any(nowt - f["cxl_t"] < 15 for f in self.foreign_live.values())

    def _live_orders(self, roles=None):
        return [o for o in self.orders.values() if not o.get("dead") and (roles is None or o["role"] in roles)]

    # ---------- 状态迁移 ----------
    def _after_order_final(self, o):
        if o["role"] == "ENTRY":
            if self.pos == 0:
                self.say("开仓单结束且未成交，回到空仓")
                self.state, self.plan = "FLAT", None
            else:
                self._opened()
        elif o["role"] == "EXIT" and self.pos == 0 and self.state in ("EXITING", "EXIT_CANCELING"):
            self._closed()
        elif o["role"] == "EXIT" and self.pos != 0 and self.state == "EXITING":
            self.exit_tries += 1
            if self.exit_tries > self.tc["exit_retries"]:
                self._halt(f"平仓 {self.exit_tries} 次仍未平完，剩余 {self.pos} 手，请立即人工处理")
                return
            self._send_exit()

    def _opened(self):
        self.state = "OPEN"
        if self.halt_reason:                       # 停机期间开仓单有成交：不挂止盈，直接平
            self._start_exit("停机平仓:" + self.halt_reason)
            return
        q = abs(self.pos)
        p = self.plan
        shift = self.avg - p["entry"]
        self.say(f"开仓完成 {q} 手 均价 {self.avg:.{D}f}（较信号价 {shift:+.{D}f}），止损 {p['stop']:.{D}f} T1 {p['t1']:.{D}f} T2 {p['t2']:.{D}f}")
        cdir = SELL if self.pos > 0 else BUY
        if q < 2:
            self._send("T1", cdir, CLOSE_FLAG, p["t1"], q, GFD)
        else:
            h = q // 2
            self._send("T1", cdir, CLOSE_FLAG, p["t1"], h, GFD)
            self._send("T2", cdir, CLOSE_FLAG, p["t2"], q - h, GFD)
        self.tick()

    def _start_exit(self, why, stop_hit=False):
        self.exit_reason, self.exit_tries = why, 0
        self.plan = self.plan or {}
        self.plan["stop_hit"] = stop_hit
        self.say(f"触发平仓：{why}，持仓 {self.pos}")
        self.state = "EXIT_CANCELING"
        for o in self._live_orders(roles=("T1", "T2", "ENTRY")):
            self._cancel(o, why)
        if not self._live_orders(roles=("T1", "T2")):
            self._send_exit()

    def _send_exit(self):
        if self.pos == 0:
            return self._closed()
        if self._live_orders(roles=("EXIT",)):
            return
        self.state = "EXITING"
        if not self._online():
            # 断线中报单必失败，白白消耗重试次数后停机；先挂起，重连后立即发出
            if not getattr(self, "exit_deferred", False):
                self.exit_deferred = True
                self.say(f"!!! 交易通道断线，平仓（{self.exit_reason}）待重连后立即发出，持仓 {self.pos} 手")
                self.rec("defer", "", f"平仓待重连：{self.exit_reason} 持仓 {self.pos}")
                self.ntf("断线中需平仓", [f"{self.exit_reason}，持仓 {self.pos} 手，重连后自动发出平仓单",
                                       "如长时间不能重连，请用其他终端手动平仓"], "alert")
            return
        self.exit_deferred = False
        if self._clear_foreign():
            self.state = "EXIT_CANCELING"
            return
        s = self.snap
        slip = self.tc["exit_slip_ticks"] * TICK * (1 + self.exit_tries)
        off = getattr(self, "exit_offset", None) or CLOSE_FLAG
        if self.pos > 0:
            px = (s.bid if eo.ok(s.bid) else s.last) - slip
            lo = self.limits[0]
            px = max(px, lo) if lo else px
            self._send("EXIT", SELL, off, px, self.pos, IOC)
        else:
            px = (s.ask if eo.ok(s.ask) else s.last) + slip
            hi = self.limits[1]
            px = min(px, hi) if hi else px
            self._send("EXIT", BUY, off, px, -self.pos, IOC)

    def _closed(self):
        if self.plan is None and self.state in ("FLAT", "HALT"):
            return
        stop_hit = bool(self.plan and self.plan.get("stop_hit"))
        if stop_hit:
            self.consec_stops += 1
        elif self.plan:
            self.consec_stops = 0
        for o in self._live_orders(roles=("T1", "T2")):
            self._cancel(o, "持仓已平")
        self.say(f"本笔结束（{self.exit_reason or '止盈'}），今日净盈亏 {self.realized:+.0f} 元，连续止损 {self.consec_stops}")
        pl = self.plan or {}
        self.rec("closed", "", f"realized={self.realized:.0f} consec_stops={self.consec_stops}"
                 + (f" sig={pl['sig']}" if pl.get("sig") else "")
                 + (f" 大势={pl.get('trend') or '—'}/{pl.get('trend_sec') or '—'}" if "trend" in pl else ""))
        self.ntf(f"本笔结束：{self.exit_reason or '止盈'}",
                 [f"今日净盈亏 {self.realized:+.0f} 元，连续止损 {self.consec_stops}"], "warn" if stop_hit else "info")
        self.state = "HALT" if self.halt_reason else "FLAT"
        self.plan, self.exit_reason, self.exit_offset = None, "", None

    def _halt(self, why):
        self.halt_reason = why
        self.say(f"停机：{why}")
        self.rec("halt", "", why)
        self.ntf("停机", [why, f"当前持仓 {self.pos} 手"], "alert")
        sys.stdout.write("\a")
        for o in self._live_orders(roles=("ENTRY", "T1", "T2")):
            self._cancel(o, "停机")
        if self.pos == 0:
            self.state = "HALT"
        elif self.state == "OPEN":
            self.state = "HALT"

    def status(self):
        return (f"交易: 状态 {self.state}  持仓 {self.pos}" + (f" 均价 {self.avg:.{D}f}" if self.pos else "")
                + f"  今日开仓 {self.opened_today}/{self.tc['max_daily_open']}  报单 {self.n_orders}/{self.tc['max_daily_orders']}"
                + f"  撤单 {self.n_cancels}/{self.tc['max_daily_cancels']}  净盈亏 {self.realized:+.0f} 元"
                + (f"  [停机:{self.halt_reason}]" if self.halt_reason else "") + ("  [DRY]" if self.dry else ""))


# ======================================================================
#  配置
# ======================================================================
def build_conf(args):
    conf = eo.load_conf(args, PROFILE)
    import json
    user = {}
    if args.config:
        with open(args.config, encoding="utf-8") as f:
            user = json.load(f)
    unknown = set(user.get("trading", {})) - set(TRADING_DEFAULT)
    if unknown:
        raise SystemExit(f"trading 中有未知参数: {sorted(unknown)}，可用: {sorted(TRADING_DEFAULT)}")
    conf["trading"] = {**TRADING_DEFAULT, **TRADING_PROFILE[PROFILE], **user.get("trading", {})}
    mn = eo.PROFILES[PROFILE].get("min_open_lots", 1)
    if conf["trading"]["lots"] < mn:
        raise SystemExit(f"{eo.PROFILES[PROFILE]['name']} 每次最小开仓 {mn} 手，trading.lots={conf['trading']['lots']} 会被交易所拒单")
    if conf["trading"]["max_position"] < conf["trading"]["lots"]:
        raise SystemExit("trading.max_position 小于 trading.lots，开不了仓")
    env = getattr(args, "env", "simnow")
    if env == "simnow":
        for k, v in SIMNOW_PROFILE.items():     # SimNow：未填写的项用 SimNow 默认值
            if not conf["ctp"].get(k):
                conf["ctp"][k] = v
        if conf["ctp"]["broker_id"] != "9999":
            raise SystemExit("--env simnow 但 broker_id 不是 9999，疑似填了实盘配置，拒绝启动")
    elif env == "live":
        if not conf["trading"]["allow_live"]:
            raise SystemExit("实盘需要配置 trading.allow_live=true")
        if args.live_confirm != conf["ctp"]["user_id"]:
            raise SystemExit("实盘需要 --live-confirm <资金账号>，且与配置中的 user_id 一致")
        if conf["ctp"]["broker_id"] == "9999":
            raise SystemExit("--env live 但 broker_id 是 SimNow 的 9999")
    return conf


def show_trading(conf, env, dry):
    tc = conf["trading"]
    print(f"环境: {env.upper()}  {'DRY-RUN（不发单）' if dry else '发单'}  交易前置 {conf['ctp']['td_front']}")
    print(f"每笔 {tc['lots']} 手  最大持仓 {tc['max_position']}  日内开仓 {tc['max_daily_open']}  "
          f"报单预算 {tc['max_daily_orders']}  撤单预算 {tc['max_daily_cancels']}  日亏上限 {tc['max_daily_loss']:.0f} 元  "
          f"强平 {tc['flatten_time']}" + (f" / 夜盘 {tc['night_flatten_time']}" if tc["night_flatten_time"] else "")
          + (f"  累计亏损上限 {tc['max_total_loss']:.0f} 元" if tc.get("max_total_loss") else ""))


def prior_realized(out_dir, day, since=""):
    """输出目录里 exec_state_<合约>_<交易日>.json 中、交易日早于 day（且不早于 since）的 realized 之和"""
    import glob
    tot, days = 0.0, set()
    for fn in glob.glob(os.path.join(out_dir, "exec_state_*_*.json")):
        d = os.path.basename(fn)[:-5].rsplit("_", 1)[-1]
        if not (d.isdigit() and len(d) == 8) or d >= day or (since and d < since):
            continue
        try:
            with open(fn, encoding="utf-8") as f:
                tot += float(json.load(f).get("realized", 0.0))
            days.add(d)
        except Exception:
            pass
    return tot, len(days)


# ======================================================================
#  运行
# ======================================================================
def _setup(cfg, conf):
    global TICK, D, CLOSE_FLAG
    TICK, D = cfg["tick"], int(cfg["px_dec"])
    CLOSE_FLAG = CLOSE_TODAY if conf["trading"]["exchange"] in ("INE", "SHFE") else CLOSE


def run_trade(args):
    conf = build_conf(args)
    cfg = eo.show_conf(conf)
    _setup(cfg, conf)
    show_trading(conf, args.env, args.dry_run)
    ctp = conf["ctp"]
    miss = [k for k in ("front", "td_front", "broker_id", "user_id", "password", "app_id", "auth_code") if not ctp[k]]
    if miss:
        raise SystemExit(f"缺少: {miss}")
    from openctp_ctp import mdapi

    inst, leg = conf["instrument"], conf["spread_leg"]
    out = conf["output_dir"]
    os.makedirs(out, exist_ok=True)
    lock = threading.RLock()
    log = lambda m: print(m, flush=True)
    mon = eo.ComplianceMonitor(conf["compliance"], log=log)   # 交易模式下合规计数始终开启
    eng = eo.Engine(inst, cfg=cfg, log_dir=out, profile=PROFILE)
    eng.trend = eo.load_trend(PROFILE, conf.get("trend_file") or "trend.json", log=log)
    ex = Executor(conf, inst, cfg, mon, log, out, dry_run=args.dry_run)
    # 让交易回调在锁内执行（须在创建网关之前包装，网关一创建就会开始回调）
    for name in ("on_order", "on_trade", "on_position", "on_ready", "on_error", "on_reject",
                 "on_cancel_reject", "set_ref_base", "on_instrument"):
        fn = getattr(ex, name)
        setattr(ex, name, (lambda f: (lambda *a: _locked(lock, f, *a)))(fn))
    eng.ext_block = mon.block_reasons
    eng.ext_status = lambda i: mon.status(i) + "\n   " + ex.status()
    eng.on_exec = ex.on_signal
    eng.notify = ex.notifier = eo.make_notifier(conf, log=log)
    if ex.notifier:
        log("企业微信通知：已启用（可执行信号、开平仓成交、每笔结果、止盈单被拒、停机、通道错误会推送）")
    else:
        log("企业微信通知：未配置（配置文件加 \"notify_webhook\": \"<机器人 Webhook>\" 即可开启）")
    day = eo.tday_str()               # 交易日（20:00 以后启动 → 下一个工作日）
    dlock = eo.DayLock(out, inst)     # 同一合约只允许一个下单进程
    state_path = os.path.join(out, f"exec_state_{inst}_{day}.json")
    _load_day_state(state_path, ex, eng, log)
    if conf["trading"].get("max_total_loss"):
        ex.prior_realized, nd = prior_realized(out, day, conf["trading"].get("total_loss_since", ""))
        cum = ex.prior_realized + ex.realized
        log(f"累计净盈亏（之前 {nd} 个交易日 {ex.prior_realized:+.0f} + 今日 {ex.realized:+.0f}）= {cum:+.0f} 元，"
            f"上限 -{conf['trading']['max_total_loss']:.0f}" + ("  → 已达上限，本次不开仓" if cum <= -conf["trading"]["max_total_loss"] else ""))
    with lock:
        gw = CtpGateway(conf, ex, log)
        ex.gw = gw

    eng.seed_sigma(os.path.join(out, f"ticks_{inst}_{day}.csv"))     # 盘中重启：恢复 σ
    rec_f = eo.open_append(os.path.join(out, f"ticks_{inst}_{day}.csv"))
    rec = csv.writer(rec_f)
    if rec_f.tell() == 0:
        rec.writerow(eo.TICK_HEADER)
    sw = eo.SpreadWatch(inst, leg, D) if leg else None
    insts = [inst] + ([leg] if leg else [])

    class Md(mdapi.CThostFtdcMdSpi):
        def __init__(self):
            super().__init__()
            flow = os.path.join(ctp["flow_dir"], "md", "")
            os.makedirs(flow, exist_ok=True)
            self.api = mdapi.CThostFtdcMdApi.CreateFtdcMdApi(flow)
            self.api.RegisterSpi(self)
            self.api.RegisterFront(ctp["front"])
            self.api.Init()

        def OnFrontConnected(self):
            r = mdapi.CThostFtdcReqUserLoginField()
            r.BrokerID, r.UserID, r.Password = ctp["broker_id"], ctp["user_id"], ctp["password"]
            eo.req_login(self.api, r, 0)

        def OnRspUserLogin(self, rsp, info, rid, last):
            if info and info.ErrorID:
                return log(f"行情登录失败 {info.ErrorID}: {info.ErrorMsg}")
            log(f"行情登录成功，订阅 {insts}")
            self.api.SubscribeMarketData([i.encode() for i in insts], len(insts))

        def OnFrontDisconnected(self, reason):
            log(f"行情断开 reason={reason}")

        def OnRtnDepthMarketData(self, d):
            try:
                s = eo._depth_to_snap(d)   # 含交易所当日最高/最低，盘中启动时用
                with lock:
                    rec.writerow([d.InstrumentID, d.UpdateTime, d.UpdateMillisec, d.LastPrice, d.Volume,
                                  d.OpenInterest, d.Turnover, d.BidPrice1, d.AskPrice1, d.BidVolume1, d.AskVolume1,
                                  d.HighestPrice, d.LowestPrice, d.PreOpenInterest])
                    if sw:
                        sw.update(d.InstrumentID, d.LastPrice if eo.ok(d.LastPrice) else None)
                    if d.InstrumentID == inst:
                        ex.on_snap(s, d.UpperLimitPrice, d.LowerLimitPrice)
                        before = eng.last_print
                        eng.on_snap(s)
                        if sw and eng.last_print != before:
                            log(sw.text())
            except Exception as e:
                log(f"行情处理异常: {e}")

    md = Md()  # noqa: F841
    night_done_at = None   # 夜盘收盘 2 分钟后（跨午夜排序）：到点且无持仓就退出
    if ex.tc["exit_after_night"] and ex.tc["night_flatten_time"]:
        ne = ex.cfg.get("night_end", "23:00:00")
        night_done_at = eo.night_norm(f"{ne[:3]}{int(ne[3:5]) + 2:02d}:00")
    log("运行中。Ctrl+C 退出（交易时段有持仓会先平仓；直接关窗口不会平仓）；建 KILL 文件 = 撤单+平仓+停止开仓；建 PAUSE 文件 = 暂停信号。")
    # 卡死诊断：主循环每秒重置一个 30 秒定时器；主循环 30 秒没转（锁 / GIL / CTP 调用卡住），
    # faulthandler 的 C 线程（不需要 GIL）把所有线程的 Python 堆栈追加写到 hang_<合约>_<日>.log。
    # 另外 kill -USR1 <pid> 可随时手动导出堆栈（不影响运行）
    hang_f = open(os.path.join(out, f"hang_{inst}_{day}.log"), "a", encoding="utf-8")
    try:
        faulthandler.register(signal.SIGUSR1, file=hang_f, all_threads=True)
    except (AttributeError, ValueError):
        pass                                        # Windows 没有 SIGUSR1
    try:
        n = 0
        while True:
            faulthandler.dump_traceback_later(30, repeat=True, file=hang_f)
            time.sleep(1)
            n += 1
            with lock:
                ex.tick()
                rec_f.flush()
                _save_day_state(state_path, ex, eng)
                flat = ex.pos == 0 and not ex._live_orders()
            if n % 5 == 0:
                dlock.beat()
            if eo.tday_str() != day and flat:
                log(f"交易日切换 {day} → {eo.tday_str()}，无持仓无挂单，程序退出（请按新交易日重新启动）")
                break
            if night_done_at and flat and eo.is_night(datetime.now().strftime("%H:%M:%S")) \
                    and eo.night_norm(datetime.now().strftime("%H:%M:%S")) >= night_done_at:
                log("夜盘已收盘，无持仓无挂单，程序退出（日盘请 08:50 重新启动）")
                break
    except KeyboardInterrupt:
        faulthandler.cancel_dump_traceback_later()     # 退出平仓最多等 15 秒，不算卡死
        with lock:
            live = ex.pos != 0 and ex.snap is not None and eo.in_session(
                datetime.now().strftime("%H:%M:%S"), ex.cfg.get("night_end", "23:00:00" if ex.tc["night_flatten_time"] else ""),
                ex.cfg.get("day_sessions"))
            if live and ex.state in ("OPEN", "HALT"):
                log(f"Ctrl+C：持仓 {ex.pos} 手，先平仓再退出（最多等 15 秒）")
                ex.state = "OPEN"
                ex._start_exit("程序退出前平仓")
        for _ in range(30 if live else 0):
            time.sleep(0.5)
            with lock:
                ex.tick()
                if ex.pos == 0:
                    break
    finally:
        faulthandler.cancel_dump_traceback_later()
        log(f"退出。{ex.status()}")
        if ex.pos:
            log(f"注意：仍有持仓 {ex.pos} 手，请人工处理")
        rec_f.close()
        dlock.release()


# ---------- 当日计数持久化：程序中途重启后，日内亏损/连续止损/报撤单预算/静音不清零 ----------
_STATE_KEYS = ("realized", "opened_today", "n_orders", "n_cancels", "consec_stops", "halt_reason")
_last_saved = None


def _save_day_state(path, ex, eng):
    global _last_saved
    st = {k: getattr(ex, k) for k in _STATE_KEYS}
    st.update(eng_n_exec=eng.n_exec, eng_stops=eng.stops, eng_opened=eng.opened_lots, eng_pnl=eng.paper_pnl)
    if st != _last_saved:
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(st, f, ensure_ascii=False)
        os.replace(tmp, path)
        _last_saved = st


def _load_day_state(path, ex, eng, log):
    if not os.path.exists(path):
        return
    try:
        with open(path, encoding="utf-8") as f:
            st = json.load(f)
    except Exception as e:
        log(f"读取当日状态失败（按新的一天开始）: {e}")
        return
    for k in _STATE_KEYS:
        if k in st:
            setattr(ex, k, st[k])
    eng.n_exec, eng.stops = st.get("eng_n_exec", 0), st.get("eng_stops", 0)
    eng.opened_lots, eng.paper_pnl = st.get("eng_opened", 0), st.get("eng_pnl", 0.0)
    eng.muted = eng.stops >= eng.c["max_stops"]
    log(f"已恢复今日状态（程序曾重启）：净盈亏 {ex.realized:+.0f} 元  开仓 {ex.opened_today} 手  报单 {ex.n_orders}  "
        f"撤单 {ex.n_cancels}  连续止损 {ex.consec_stops}" + (f"  停机:{ex.halt_reason}" if ex.halt_reason else "")
        + ("  [信号静音]" if eng.muted else ""))


def _locked(lock, f, *a):
    with lock:
        return f(*a)


def run_backtest(args):
    conf = build_conf(args)
    cfg = eo.show_conf(conf)
    _setup(cfg, conf)
    show_trading(conf, "backtest", False)
    inst = conf["instrument"]
    out = os.path.dirname(os.path.abspath(args.csv))
    log = lambda m: print(m, flush=True)
    mon = eo.ComplianceMonitor(conf["compliance"], log=log)
    eng = eo.Engine(inst, cfg=cfg, log_dir=out, profile=PROFILE)
    if getattr(args, "trend", None):     # 回测默认不标大势（当前的 trend.json 不对应历史日期），需要时显式指定
        eng.trend = eo.load_trend(PROFILE, args.trend, max_age_days=10000, log=log)
    ex = Executor(conf, inst, cfg, mon, log, out)
    gw = SimGateway(ex, log, conf["trading"]["exchange"])
    ex.gw = gw
    ex.on_ready()
    eng.ext_block = mon.block_reasons
    eng.ext_status = lambda i: mon.status(i) + "\n   " + ex.status()
    eng.on_exec = ex.on_signal
    base = datetime.now().date()
    with open(args.csv, encoding="utf-8") as f:
        for r in csv.DictReader(f):
            if r["inst"] != inst:
                continue
            ts = eo.csv_ts(base, r["hms"], r["ms"])
            fl = lambda k: float(r[k]) if r[k] not in ("", None) else None
            hl = (fl("hi"), fl("lo")) if r.get("hi") not in (None, "") else (None, None)
            hl = hl + ((fl("preoi") if r.get("preoi") not in (None, "") else None),)
            s = eo.Snap(ts, fl("last"), fl("vol"), fl("oi"), fl("turnover"), fl("bid1"), fl("ask1"),
                        fl("bidv1"), fl("askv1"), f"{r['hms']}.{int(r['ms']):03d}", *hl)
            gw.on_snap(s)
            ex.on_snap(s)
            eng.on_snap(s)
    print("\n回放结束：", ex.status())
    print("   " + mon.status(inst))


def main(profile="im"):
    global PROFILE
    PROFILE = profile
    ap = argparse.ArgumentParser(description=f"{eo.PROFILES[profile]['name']} 订单流策略 程序化下单")
    sub = ap.add_subparsers(dest="mode", required=True)
    for name in ("trade", "backtest"):
        p = sub.add_parser(name)
        p.add_argument("--config")
        p.add_argument("--front")
        p.add_argument("--td-front", dest="td_front")
        p.add_argument("--broker-id", dest="broker_id")
        p.add_argument("--user-id", dest="user_id")
        p.add_argument("--password")
        p.add_argument("--app-id", dest="app_id")
        p.add_argument("--auth-code", dest="auth_code")
        p.add_argument("--user-product-info", dest="user_product_info")
        p.add_argument("--flow-dir", dest="flow_dir")
        p.add_argument("--inst")
        p.add_argument("--spread-leg", dest="spread_leg")
        p.add_argument("--env", choices=("simnow", "live"), default="simnow")
        if name == "trade":
            p.add_argument("--dry-run", action="store_true", help="不发单，只记录")
            p.add_argument("--live-confirm", default="")
        else:
            p.add_argument("--csv", required=True)
            p.add_argument("--trend", help="可选：给回测信号标注大势用的 trend.json（按该文件的数据日）")
    a = ap.parse_args()
    if a.mode == "trade":
        eo.disable_quickedit()
        run_trade(a)
    else:
        a.live_confirm = ""
        run_backtest(a)


if __name__ == "__main__":
    main("im")