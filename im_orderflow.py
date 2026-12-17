#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""中证1000股指期货（中金所 IM）订单流信号器 —— 只出信号，不下单。逻辑见 orderflow_core.py（profile="im"）"""
import orderflow_core as oc

if __name__ == "__main__":
    oc.main("im")
