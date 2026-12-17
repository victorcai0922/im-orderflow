#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
企业微信群机器人通知（无第三方依赖）

配置：企业微信群 → 群设置 → 群机器人 → 添加 → 复制 Webhook 地址
  形如 https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=xxxxxxxx
  建议放环境变量 WECOM_WEBHOOK（不要把 key 提交到代码仓库或发给别人）

测试：python ec_notify.py test            （读 WECOM_WEBHOOK）
      python ec_notify.py test --webhook https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=...

说明
  - 后台线程发送，网络失败只打印、不影响交易程序
  - 企业微信限制每个机器人每分钟 20 条：默认两条消息间隔 ≥3 秒，队列超过 50 条丢弃最旧的
  - level="alert" 且配置了手机号时，额外发一条文本消息 @ 相关人（markdown 消息不支持 @手机号）
"""
import argparse
import json
import os
import queue
import threading
import time
import urllib.request
from datetime import datetime

COLORS = {"info": "info", "warn": "warning", "alert": "warning", "comment": "comment"}


class WeCom:
    def __init__(self, webhook="", mention_mobiles=None, min_interval=3.0, prefix="EC", log=print):
        self.webhook = webhook or os.environ.get("WECOM_WEBHOOK", "")
        self.mobiles = list(mention_mobiles or [])
        self.min_interval = min_interval
        self.prefix = prefix
        self.log = log
        self.q = queue.Queue(maxsize=50)
        self.enabled = self.webhook.startswith("https://qyapi.weixin.qq.com/")
        if self.webhook and not self.enabled:
            log("[通知] webhook 地址不是 https://qyapi.weixin.qq.com/ 开头，企业微信通知未启用")
        if self.enabled:
            threading.Thread(target=self._worker, daemon=True).start()

    # ---- 对外 ----
    def send(self, title, lines, level="info"):
        """title: 标题；lines: 字符串或字符串列表；level: info / warn / alert"""
        if not self.enabled:
            return
        if isinstance(lines, str):
            lines = [lines]
        color = COLORS.get(level, "info")
        md = [f"**<font color=\"{color}\">[{self.prefix}] {title}</font>**"] + [f"> {x}" for x in lines]
        md.append(f"<font color=\"comment\">{datetime.now():%m-%d %H:%M:%S}</font>")
        self._put({"msgtype": "markdown", "markdown": {"content": "\n".join(md)[:4000]}})
        if level == "alert" and self.mobiles:
            self._put({"msgtype": "text", "text": {"content": f"[{self.prefix}] {title}", "mentioned_mobile_list": self.mobiles}})

    def flush(self, timeout=30):
        """等待队列发完（脚本退出前调用）"""
        t0 = time.time()
        while self.q.unfinished_tasks and time.time() - t0 < timeout:   # 含已取出、正在等间隔发送的那条
            time.sleep(0.2)

    # ---- 内部 ----
    def _put(self, payload):
        try:
            self.q.put_nowait(payload)
        except queue.Full:
            try:
                self.q.get_nowait()
            except queue.Empty:
                pass
            self.q.put_nowait(payload)

    def _worker(self):
        last = 0.0
        while True:
            payload = self.q.get()
            wait = self.min_interval - (time.time() - last)
            if wait > 0:
                time.sleep(wait)
            last = time.time()
            self._post(payload)
            self.q.task_done()

    def _post(self, payload):
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(self.webhook, data=data, headers={"Content-Type": "application/json"})
        for attempt in range(2):
            try:
                with urllib.request.urlopen(req, timeout=8) as r:
                    res = json.loads(r.read().decode("utf-8") or "{}")
                if res.get("errcode", 0) == 0:
                    return True
                self.log(f"[通知] 企业微信返回错误 {res}")
                if res.get("errcode") == 45009:      # 频率超限
                    time.sleep(20)
                    continue
                return False
            except Exception as e:
                self.log(f"[通知] 发送失败（第 {attempt + 1} 次）: {e}")
                time.sleep(3)
        return False


def from_conf(conf, log=print):
    """从配置的 notify 段创建；环境变量 WECOM_WEBHOOK 优先"""
    n = (conf or {}).get("notify", {}) or {}
    return WeCom(os.environ.get("WECOM_WEBHOOK", "") or n.get("wecom_webhook", ""),
                 n.get("mention_mobiles", []), n.get("min_interval", 3.0), n.get("prefix", "EC"), log)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["test"])
    ap.add_argument("--webhook", default="")
    ap.add_argument("--mobile", action="append", default=[])
    a = ap.parse_args()
    w = WeCom(a.webhook, a.mobile)
    if not w.enabled:
        raise SystemExit("未配置有效 webhook：设置环境变量 WECOM_WEBHOOK 或用 --webhook")
    w.send("通知测试", ["企业微信通知已接通", "收到这条说明配置正确"], "info")
    if a.mobile:
        w.send("@提醒测试", "这条会 @ 你", "alert")
    w.flush()
    print("已发送，请在企业微信群里查看")
