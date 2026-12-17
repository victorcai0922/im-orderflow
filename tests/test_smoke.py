"""冒烟测试：不需要 CTP 账号 / 行情，CI 上跑"""
import json
import os
import sys
import types

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import orderflow_core as eo        # noqa: E402
import orderflow_trader as ot      # noqa: E402


def _args(cfg_path):
    return types.SimpleNamespace(
        config=cfg_path, front=None, td_front=None, broker_id=None, user_id=None, password=None, app_id=None,
        auth_code=None, user_product_info=None, flow_dir=None, inst=None, spread_leg=None, env="simnow",
        csv="x", trend=None, live_confirm="", dry_run=True)


def _conf(tmp_path, **trading):
    c = json.load(open(os.path.join(ROOT, "im_simnow.example.json"), encoding="utf-8"))
    c["trading"].update(trading)
    p = tmp_path / "cfg.json"
    p.write_text(json.dumps(c), encoding="utf-8")
    ot.PROFILE = "im"
    conf = ot.build_conf(_args(str(p)))
    cfg = eo.show_conf(conf)
    ot._setup(cfg, conf)
    return conf, cfg


def test_im_profile():
    c = eo.PROFILES["im"]["cfg"]
    assert c["multiplier"] == 200 and c["tick"] == 0.2


def test_build_conf_simnow(tmp_path):
    conf, _ = _conf(tmp_path)
    assert conf["ctp"]["broker_id"] == "9999"
    assert conf["trading"]["exchange"] == "CFFEX"
    assert conf["trading"]["max_position"] == 1


def test_live_requires_switch(tmp_path):
    a = _args(os.path.join(ROOT, "im_simnow.example.json"))
    a.env = "live"
    ot.PROFILE = "im"
    try:
        ot.build_conf(a)
    except SystemExit as e:
        assert "allow_live" in str(e)
    else:
        raise AssertionError("实盘开关没生效")


def test_total_loss_stop(tmp_path):
    conf, cfg = _conf(tmp_path, max_total_loss=5000)
    out = tmp_path / "out"
    out.mkdir()
    for d, r in (("20261210", -3000), ("20261211", -1500), ("20261216", -900), ("20261217", 99999)):
        (out / f"exec_state_IM2701_{d}.json").write_text(json.dumps({"realized": r}))
    prior, n = ot.prior_realized(str(out), "20261217")
    assert prior == -5400 and n == 3
    ex = ot.Executor(conf, "IM2701", cfg, None, lambda m: None, str(out))
    sig = {"side": 1, "price": 7000.0}
    ex.prior_realized = prior
    assert any("累计亏损达上限" in r for r in ex._entry_checks(sig))
    ex.prior_realized = -4000
    assert not any("累计" in r for r in ex._entry_checks(sig))
