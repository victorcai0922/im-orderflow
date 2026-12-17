#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
交易程序自动启停（守护进程）：按交易日历在日盘 / 夜盘时段启动各品种，到点 Ctrl+C 关闭。

  日盘：交易日 day_start 启动，day_stop 关闭
  夜盘：有夜盘的交易日晚上 night_start 启动，各品种 night_stop 关闭（23:00 / 01:00 / 02:30）
        节假日前一晚没有夜盘（下一交易日超过 3 个自然日 → 不开夜盘；周五夜盘照常）

安全规则
  - 关闭 = 发 Ctrl+C（SIGINT）。交易程序收到后：有持仓先平仓（最多 15 秒）再退出；60 秒没退出才强制结束并告警
  - 程序自己异常退出（退出码非 0）：同一时段内最多自动重启 max_restarts 次，超过就停下告警，等人处理
  - 程序正常退出（退出码 0，如夜盘收盘自动退出）：本时段不再拉起
  - 时段内及时段间隔（日盘收盘到夜盘开始）让 Mac 保持唤醒（caffeinate -i -s：接电源合盖也不睡；电池合盖仍会睡）
    夜盘结束后允许睡眠；早上靠 pmset 定时唤醒：sudo pmset repeat wakeorpoweron MTWRF 08:45:00
  - 只启停 autorun.json 里 enabled=true 的品种；改配置不用重启守护进程，下一轮自动读
  - 盘前任务（autorun.json 的 tasks，如 trend_daily.py）：在 windows 时段内，结果文件的数据日落后于应有交易日就跑，
    失败或没更新每 retry_min 分钟重试；时段结束仍未更新推送告警。应有交易日 = 最近一个 ready 时刻已过的交易日

用法
  python autorun.py                 # 前台运行（建议放在一个单独的终端窗口里一直开着）
  python autorun.py status          # 看今天的计划、各品种是否在跑
  python autorun.py plan 20261231   # 看某天的计划（检查节假日前夜盘是否正确取消）
  python autorun.py stop ag         # 立即 Ctrl+C 关闭某品种（本时段不再自动拉起）
"""
import json
import os
import shutil
import signal
import subprocess
import sys
import time
from datetime import date, datetime, timedelta

HERE = os.path.dirname(os.path.abspath(__file__))
CONF = os.path.join(HERE, "autorun.json")
RUN = os.path.join(HERE, "run")          # pid 文件、日历缓存、手动停止标记
LOGDIR = os.path.join(HERE, "logs", "autorun")

DEFAULT = {
    "python": sys.executable,
    "day_start": "08:55",          # 9:00 开盘前 5 分钟：登录、结算确认、查持仓要几秒，避免错过开盘
    "day_stop": "15:00",
    "night_start": "20:20",
    "max_restarts": 3,
    "notify_config": "",           # 填一个带 notify_webhook 的配置文件（如 im_simnow.json），启停异常推企业微信
    "holidays": [],                # 日历取不到时的手工节假日 ["2027-01-01", ...]
    "tasks": {},                   # 盘前任务，见 autorun.json
    "products": {
        "im": {"enabled": True, "cmd": "im_trader.py trade --config im_simnow.json --env simnow"},
    },
}


def say(m):
    print(f"[{datetime.now():%m-%d %H:%M:%S}] {m}", flush=True)


def load_conf():
    if not os.path.exists(CONF):
        json.dump(DEFAULT, open(CONF, "w", encoding="utf-8"), ensure_ascii=False, indent=2)
        say(f"已生成 {CONF}，按需修改命令 / 启用品种后重新运行")
        sys.exit(0)
    c = dict(DEFAULT)
    c.update(json.load(open(CONF, encoding="utf-8")))
    return c


# ---------------------------------------------------------------- 交易日历
_CAL_FAIL = [0.0]

def trading_days(conf):
    """交易日集合：优先用 akshare 的 A 股交易日历（与期货节假日一致，每周刷新一次缓存），取不到退回 工作日 − holidays"""
    os.makedirs(RUN, exist_ok=True)
    cache = os.path.join(RUN, "calendar.json")
    days = None
    if os.path.exists(cache) and time.time() - os.path.getmtime(cache) < 7 * 86400:
        days = set(json.load(open(cache)))
    if days is None and time.time() - _CAL_FAIL[0] > 6 * 3600:       # 失败后 6 小时内不再重试
        try:
            import akshare as ak
            fn = getattr(ak, "calendar_trade_date_hist_sina", None) or getattr(ak, "tool_trade_date_hist_sina")
            df = fn()
            col = "trade_date" if "trade_date" in df.columns else df.columns[0]
            days = {str(d)[:10] for d in df[col]}
            json.dump(sorted(days), open(cache, "w"))
            say(f"[日历] 已更新交易日历，最后一天 {max(days)}")
        except Exception as e:
            _CAL_FAIL[0] = time.time()
            say(f"[日历] 取不到交易日历（{str(e)[:80]}），{'用旧缓存' if os.path.exists(cache) else '按工作日 − holidays 计算'}")
    if days is None and os.path.exists(cache):
        days = set(json.load(open(cache)))
    hol = set(conf.get("holidays") or [])
    lastknown = max(days) if days else ""

    def is_td(d):
        k = d.isoformat()
        if k in hol or d.weekday() >= 5:
            return False
        return (k in days) if days and k <= lastknown else True
    return is_td


def next_td(d, is_td):
    x = d + timedelta(days=1)
    for _ in range(20):
        if is_td(x):
            return x
        x += timedelta(days=1)
    return x


def has_night(d, is_td):
    """d 晚上有没有夜盘：d 是交易日，且下一交易日在 3 个自然日以内（周五→周一 = 3 照常；节假日前一晚取消）"""
    return is_td(d) and (next_td(d, is_td) - d).days <= 3


def windows(conf, d, is_td):
    """d 这一天（自然日）内开始的各品种运行窗口：[(品种, 时段, 开始, 结束)]"""
    out = []
    at = lambda hm, base=d: datetime.combine(base, datetime.strptime(hm, "%H:%M").time())
    for k, p in conf["products"].items():
        if not p.get("enabled"):
            continue
        if is_td(d):
            out.append((k, "日盘", at(conf["day_start"]), at(conf["day_stop"])))
        ns = p.get("night_stop")
        if ns and has_night(d, is_td):
            end = at(ns)
            if end <= at(conf["night_start"]):           # 01:00 / 02:30 → 次日凌晨
                end += timedelta(days=1)
            out.append((k, "夜盘", at(conf["night_start"]), end))
    return out


def active(conf, now, is_td):
    """now 时刻应在运行的 {品种: (时段, 开始, 结束)}（凌晨要看前一天晚上开始的夜盘）"""
    act = {}
    for d in (now.date() - timedelta(days=1), now.date()):
        for k, sess, a, b in windows(conf, d, is_td):
            if a <= now < b:
                act[k] = (sess, a, b)
    return act


# ---------------------------------------------------------------- 盘前任务
def _at(d, hm):
    return datetime.combine(d, datetime.strptime(hm, "%H:%M").time())


def task_due(t, now, is_td):
    """结果文件的数据日至少应到哪个交易日（yyyymmdd）：最近一个 ready 时刻（数据源更新时间）已过的交易日"""
    d = now.date()
    for _ in range(20):
        if is_td(d) and now >= _at(d, t.get("ready", "17:30")):
            return d.strftime("%Y%m%d")
        d -= timedelta(days=1)
    return ""


def task_data_date(t):
    try:
        d = json.load(open(os.path.join(HERE, t["file"]), encoding="utf-8"))
        return str(d.get(t.get("date_key", "data_date"), ""))
    except Exception:
        return ""


def task_windows(t, d):
    return [(_at(d, a), _at(d, b)) for a, b in t.get("windows", [])]


# ---------------------------------------------------------------- 进程
def pidfile(k):
    return os.path.join(RUN, f"{k}.pid")


def alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except (OSError, TypeError):
        return False


def read_pid(k):
    try:
        return int(open(pidfile(k)).read().split()[0])
    except Exception:
        return None


class Notifier:
    def __init__(self, conf):
        self.n = None
        path = conf.get("notify_config")
        if path:
            try:
                sys.path.insert(0, HERE)
                import orderflow_core as oc
                self.n = oc.make_notifier(json.load(open(os.path.join(HERE, path), encoding="utf-8")))
            except Exception as e:
                say(f"[通知] 初始化失败：{e}")

    def send(self, title, lines, level="alert"):
        say(f"{title}：{'；'.join(lines)}")
        if self.n:
            try:
                self.n.send(f"自动启停 {title}", lines, level)
            except Exception:
                pass


class Sup:
    def __init__(self):
        os.makedirs(RUN, exist_ok=True)
        os.makedirs(LOGDIR, exist_ok=True)
        self.procs = {}       # k -> Popen（本守护进程启动的）
        self.win = {}         # k -> 该进程属于哪个时段（窗口开始时间）
        self.restarts = {}    # (k, 窗口开始) -> 次数
        self.done = set()     # (k, 窗口开始)：本时段已正常结束 / 手动停止 / 重启超限
        self.caff = None
        self.tasks = {}       # 任务名 -> (Popen, 启动时间, 日志句柄)
        self.task_last = {}   # 任务名 -> 上次启动时间
        self.task_warned = set()   # (任务名, 应有数据日, 时段结束)：已告警

    def run_tasks(self, conf, now, is_td, ntf):
        for name, t in (conf.get("tasks") or {}).items():
            if not t.get("enabled"):
                continue
            cur = self.tasks.get(name)
            if cur:                                          # 在跑：检查是否结束 / 超时
                pr, t0, fh = cur
                if pr.poll() is None:
                    if (now - t0).total_seconds() > t.get("timeout_sec", 300):
                        pr.kill()
                        say(f"[任务] {name} 超时，已结束")
                    continue
                fh.close()
                self.tasks.pop(name)
                dd = task_data_date(t)
                say(f"[任务] {name} 结束（退出码 {pr.returncode}），{t['file']} 数据日 {dd or '无'}")
            due, dd = task_due(t, now, is_td), task_data_date(t)
            stale = bool(due) and dd < due
            for a, b in task_windows(t, now.date()):
                if stale and b <= now < b + timedelta(minutes=5) and (name, due, b) not in self.task_warned:
                    self.task_warned.add((name, due, b))
                    ntf.send(f"{name} 未更新", [f"{t['file']} 数据日 {dd or '无'}，应到 {due}；看 {t.get('log', '')}"])
            if not stale or not any(a <= now < b for a, b in task_windows(t, now.date())):
                continue
            last = self.task_last.get(name)
            if last and (now - last).total_seconds() < t.get("retry_min", 15) * 60:
                continue
            cmd = [conf["python"], "-u"] + t["cmd"].split()
            log = os.path.join(HERE, t.get("log") or os.path.join("logs", f"{name}.log"))
            os.makedirs(os.path.dirname(log), exist_ok=True)
            fh = open(log, "a", encoding="utf-8")
            fh.write(f"\n===== autorun 任务 {now:%Y-%m-%d %H:%M:%S}：数据日 {dd or '无'} → 应到 {due} =====\n")
            fh.flush()
            pr = subprocess.Popen(cmd, cwd=HERE, stdout=fh, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL)
            self.tasks[name] = (pr, now, fh)
            self.task_last[name] = now
            say(f"[任务] 启动 {name}（{t['file']} 数据日 {dd or '无'}，应到 {due}）")

    def running(self, k):
        p = self.procs.get(k)
        if p is not None and p.poll() is None:
            return True
        pid = read_pid(k)          # 守护进程重启前拉起的、还在跑的
        return bool(pid and alive(pid))

    def start(self, k, p, conf, win=None):
        cmd = [conf["python"], "-u"] + p["cmd"].split()
        log = os.path.join(HERE, p.get("log") or os.path.join("logs", f"{k}.log"))
        os.makedirs(os.path.dirname(log), exist_ok=True)
        fh = open(log, "a", encoding="utf-8")
        fh.write(f"\n===== autorun 启动 {datetime.now():%Y-%m-%d %H:%M:%S}：{' '.join(cmd)} =====\n")
        fh.flush()
        pr = subprocess.Popen(cmd, cwd=HERE, stdout=fh, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                              start_new_session=True)
        self.procs[k] = pr
        self.win[k] = win
        open(pidfile(k), "w").write(f"{pr.pid} {datetime.now():%Y-%m-%d %H:%M:%S}\n")
        say(f"启动 {k}（pid {pr.pid}）→ 日志 {os.path.relpath(log, HERE)}")

    def stop(self, k, why, ntf):
        pr = self.procs.pop(k, None)          # 到点关闭的进程不再参与下个时段的"正常退出"判断
        self.win.pop(k, None)
        pid = pr.pid if pr else read_pid(k)
        if not pid or not alive(pid):
            return
        say(f"关闭 {k}（{why}）：发送 Ctrl+C，等待平仓退出")
        try:
            os.kill(pid, signal.SIGINT)
        except OSError:
            return
        for _ in range(60):
            time.sleep(1)
            if (pr and pr.poll() is not None) or (not pr and not alive(pid)):
                say(f"{k} 已退出")
                break
        else:
            os.kill(pid, signal.SIGTERM)
            ntf.send(f"{k} 60 秒未退出", ["已强制结束，请检查是否还有持仓 / 挂单"])
        try:
            os.remove(pidfile(k))
        except OSError:
            pass

    def keep_awake(self, on):
        if not shutil.which("caffeinate"):          # 只有 macOS 有 caffeinate；Linux 服务器不睡眠，跳过
            return
        if on and (self.caff is None or self.caff.poll() is not None):
            self.caff = subprocess.Popen(["caffeinate", "-i", "-s"])
            say("交易时段：保持唤醒（caffeinate）")
        elif not on and self.caff is not None and self.caff.poll() is None:
            self.caff.terminate()
            self.caff = None
            say("今天的时段都结束了：允许睡眠（下个交易日早上靠 pmset 定时唤醒）")

    def loop(self):
        conf = load_conf()
        ntf = Notifier(conf)
        say(f"自动启停已运行。启用：{', '.join(k for k, p in conf['products'].items() if p.get('enabled'))}")
        while True:
            try:
                conf = load_conf()
                is_td = trading_days(conf)
                now = datetime.now()
                act = active(conf, now, is_td)
                for k, p in conf["products"].items():
                    w = act.get(k)
                    stopf = os.path.join(RUN, f"{k}.stop")
                    if os.path.exists(stopf):                       # 手动停止：本时段不再拉起
                        os.remove(stopf)
                        if w:
                            self.done.add((k, w[1]))
                        self.stop(k, "手动停止", ntf)
                        continue
                    if w:
                        key = (k, w[1])
                        if self.running(k) or key in self.done:
                            continue
                        script = os.path.join(HERE, p["cmd"].split()[0])
                        if not os.path.exists(script):
                            ntf.send(f"{k} 无法启动", [f"找不到 {p['cmd'].split()[0]}，检查 autorun.json"])
                            self.done.add(key)
                            continue
                        pr = self.procs.pop(k, None)
                        if pr is not None and self.win.pop(k, None) != w[1]:
                            pr = None                               # 上个时段的进程（如昨夜夜盘），与本时段无关
                        if pr is not None:                          # 本时段跑过、现在退出了
                            rc = pr.returncode
                            if rc == 0:
                                say(f"{k} 正常退出（{w[0]}），本时段不再拉起")
                                self.done.add(key)
                                continue
                            n = self.restarts.get(key, 0) + 1
                            self.restarts[key] = n
                            if n > conf["max_restarts"]:
                                ntf.send(f"{k} 反复异常退出", [f"退出码 {rc}，已重启 {n - 1} 次，本时段不再拉起，请看日志"])
                                self.done.add(key)
                                continue
                            ntf.send(f"{k} 异常退出", [f"退出码 {rc}，第 {n} 次自动重启"], "warn")
                        self.start(k, p, conf, w[1])
                    elif self.running(k):
                        self.stop(k, "时段结束", ntf)
                self.run_tasks(conf, now, is_td, ntf)
                soon = any(now <= a < now + timedelta(hours=6)          # 6 小时内有时段开始（15:00→20:20）也保持唤醒
                           for d in (now.date(), now.date() + timedelta(days=1)) for _, _, a, _ in windows(conf, d, is_td))
                self.keep_awake(bool(act) or soon)
                old = now - timedelta(days=2)                       # 清理旧时段记录
                self.done = {x for x in self.done if x[1] > old}
                self.restarts = {x: v for x, v in self.restarts.items() if x[1] > old}
                self.task_warned = {x for x in self.task_warned if x[2] > old}
            except Exception as e:
                say(f"守护循环异常：{e}")
            time.sleep(15)


def show_plan(conf, d):
    is_td = trading_days(conf)
    print(f"{d}（{'交易日' if is_td(d) else '非交易日'}，当晚{'有' if has_night(d, is_td) else '无'}夜盘）")
    ws = windows(conf, d, is_td)
    if not ws:
        print("  无运行计划")
    for k, sess, a, b in sorted(ws, key=lambda x: (x[2], x[0])):
        print(f"  {k:>3} {sess}  {a:%m-%d %H:%M} → {b:%m-%d %H:%M}")


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "status":
        conf = load_conf()
        show_plan(conf, date.today())
        print("进程：")
        for k, p in conf["products"].items():
            pid = read_pid(k)
            st = f"运行中 pid {pid}" if pid and alive(pid) else "未运行"
            print(f"  {k:>3} {'启用' if p.get('enabled') else '停用'}  {st}")
        is_td, now = trading_days(conf), datetime.now()
        for name, t in (conf.get("tasks") or {}).items():
            due, dd = task_due(t, now, is_td), task_data_date(t)
            print(f"任务 {name}：{'启用' if t.get('enabled') else '停用'}  {t['file']} 数据日 {dd or '无'}，应到 {due}"
                  f"（{'已是最新' if dd >= due else '落后，时段内自动补跑'}）  时段 {t.get('windows')}")
    elif len(sys.argv) > 2 and sys.argv[1] == "plan":
        show_plan(load_conf(), datetime.strptime(sys.argv[2], "%Y%m%d").date())
    elif len(sys.argv) > 2 and sys.argv[1] == "stop":
        os.makedirs(RUN, exist_ok=True)
        open(os.path.join(RUN, f"{sys.argv[2]}.stop"), "w").close()
        print(f"已请求停止 {sys.argv[2]}（守护进程 15 秒内处理）")
    else:
        Sup().loop()


if __name__ == "__main__":
    main()