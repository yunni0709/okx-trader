# S3.18 pending入账兜底(16:44巡检:pending多笔est_pnl为空,20轮后仍永不入账):attempts>=20无历史候选时按est_pnl入账,est为空按0入账并标注未对账,清队列防积压。仅模拟。
# S3.17 51169证无仓即确认平仓(16:38用户指出仓位对不上:live3 vs tracked10,7仓fallback_no_position=True仍保留跟踪计估算浮盈,实际已TP/SL平掉):51169+missing>=10确认平仓,删跟踪停估算,入pending队列查历史(limit100)补记已实现,20轮查不到按封顶估算入账并标注未对账。仅模拟。
# S3.16 漏报仓穿止盈兜底+估算封顶(16:24巡检:live3 vs tracked10,7仓漏报估算,公开价6仓已穿TP,估算浮盈越TP计入权益致南192.01/北1489.58虚高,漏报逻辑只兜底硬砍不锁利):估算upl封顶TP价/封底SL价;漏报仓公开价穿TP且tp在盈利侧时reduceOnly兜底平仓锁利并证存续(51169转fallback_no_position停重试)。仅模拟。
# S3.15 快照估算兜底+漏报查历史降频(16:04巡检:SSL抖动时write_snapshot ticker失败静默记0,LINK/NEAR/DOGE估算全丢北权益高估约12.9;单轮周期被4仓positions-history+SSL重试拖到4分31秒):估算成功存last_upl_est,失败沿用上次估算并标estimated;missing>=10查平仓历史改每3轮一次(入账最多延迟2轮),其余轮直接估算兜底。仅模拟。
# S3.12 漏报仓无入场价回填(15:04巡检:LINK 14:34开仓meta无price/entry/sz,S3.11估算与兜底平仓因_en=0静默跳过,missing34轮浮盈约+25未计入北权益且程序无法落袋/硬砍):缺失>=3轮先查fills-history按opened_at回填均价/张数,查不到用tp/sl中点估入场价并由notional推导张数(reduceOnly),快照估算同步放宽。仅模拟。
# S3.11 漏报仓快照估算浮盈(14:54巡检:LINK/OP漏报快照浮盈记0权益少算约45):write_snapshot对live缺失仓用公开价+开仓价估算upl计入权益并标upl_estimated。仅模拟。
# S3.9 对账/漏报兜底补全:缺失>=10轮keep_tracking分支同样公开价估算触硬砍平仓(S3.8只在<10轮,NEAR missing27没触发)。仅模拟。
# S3.8 漏报仓兜底(14:24巡检主动发现NEAR漏报浮亏约-34程序无法硬砍):缺失>=3轮用公开价估算浮盈,触硬砍线直接平仓,不等接口恢复。仅模拟。
# S3.7 根治叠仓(用户批评15分钟冷却太钝):冷却15->2分钟;开仓前单独查该币实际持仓positions?instId,有仓跳过,接口失败宁可不开(fail-closed),不依赖全量持仓列表漏报。平仓后新行情2分钟后可重开。仅模拟。
# S3.6 防叠仓终极闸:同计划同币开仓后15分钟内禁止再开(不依赖持仓接口/跟踪状态),堵NEAR/LINK每90秒重开叠加。强信号也等,宁可慢不可叠。仅模拟。
# S3.5 上限改质量门(用户批评一刀切砍太少丢机会/北空置40分钟浪费):上限南8/北16次每小时只限弱信号,强信号(|score|>=0.02多周期同向)不受上限保留机会;无机会滚动等待不乱开。仅模拟。
# S3.4 北上限放宽10->14次/小时(数据:北空仓约40分钟,上限计数含NEAR叠仓bug的重复开仓,卡住正常开仓;南6次不变)。仅模拟。
# S3.3 多周期K线(用户2026-12-21要求):日K定大方向/1H定趋势/30m定结构/1m定入场时机,加权进score(日*1.5+1H*2+30m*1.5+1m动量*1.0),大周期缓存5分钟防接口过载,mtf_align记录三周期同向数。仅模拟。
# S3.2 紧急修NEAR叠仓复发(12:30-12:53每约90秒重开100保证金):持仓接口漏报3轮即删跟踪且无历史候选也删,导致重开叠加。改:连续10轮缺失才确认;无positions-history候选不删跟踪(上限30轮);缺失确认平仓后该币冷却10分钟防重开。仅模拟。
# S3.1 交易次数上限(手续费复盘:南345开仓名义28.9万=本金1900倍,费用吞噬毛利):滚动1小时开仓上限南6次(20点发力期10次)/北10次,达上限本轮停开只管理持仓。仅模拟。
# S3.0 南失败复盘版(2026-12-21 12:00南139/200未达标):错误=①小基数120%部署50倍单笔大亏吃掉利润 ②胜率约46%均亏>均盈 ③过度交易345开仓/硬砍202次手续费与横跳 ④同向堆仓急跌重创 ⑤喂亏损币ETH/BTC/DOT合计约-56却不集中赢家DOGE/SOL/BCH ⑥落袋太小赢家被截断 ⑦叠仓重复记账bug。
# S3.0修正:南池只留赢家DOGE/SOL/BCH/XRP/LTC/ADA(砍ETH/BTC/DOT),5仓集中,同向封顶75->65%,信号门槛0.0005->0.0012减过度交易,浮盈10%先落1/4,硬砍1.8/6.5%;20:00-22:00发力期(用户提示大幅震荡)风险预算4->5%、门槛放宽0.0008吃波动。北不变。仅模拟。
# S2.9 南延续(用户2026-12-21 12:26拍板今晚22:00前继续冲200,南北同截止22:00);修TP/SL拒单51052/51053:按标记价校验方向并放宽最小距离TP0.6%/SL0.45%,拒单自动重算重试。仅模拟。
# S2.8 紧急修复持仓接口漏报叠仓+重复记账(2026-12-21 10:50北虚增875假达标停开/南BCH叠仓):平仓须连续3轮缺失才确认,已实现按posId去重且uTime>开仓时间,开仓前复查该币实际持仓;一次性校正已实现回10:44可核实口径(南-10.47/北267.52),10:44后至升级前重复记账窗口剔除待对账。仅模拟。
# S2.7 南强仓加仓(用户2026-12-21授权):南盈利>保证金10%且5m强趋势每仓加50%(加完单仓≤60),亏损绝不补;北延长至今晚22:00冲2000不停开,南12:00后只平仓/风控。仅模拟。
# S2.6 南部署修复(S2.5冷却致南只剩2仓):南硬砍同向冷却15->5分钟(旧state记录按last_ts+5分钟自动缩短,信号反转仍可提前),南池冷却币>=3时信号门槛0.0005->0.0002(>=5时->0.0001)放宽补仓;北冷却保持15分钟/震荡提门槛不变。仅模拟。
# S2.5 防反复横跳(北FIL/PEPE/INJ硬砍重开教训):同币硬砍后同方向冷却15分钟,信号反转可提前;连续2次硬砍该币降仓50%;北震荡市(无强信号)门槛0.0003->0.0015。南发力保留,北稳。仅模拟。
# S2.4 南仓发力(用户授权换币/加杠杆):南扩池SOL/DOGE/XRP/ADA/LTC/BCH/BTC/ETH/DOT与北零重叠,杠杆35/50,风险4%,部署120%,6仓,同向75%;北不变。仅模拟。
# OKX 本地交易程序 S1.5 硬砍收紧/零冷却滚动/20秒扫盘 (S1.4冲刺) 冲刺版：2026-12-21 12:00前 北≥1300/南≥200，达标停开只落袋；北部署权益90%/50-75倍/同向≤75%，南全部署/25-35倍
# S1.3 孤儿仓自动接管：不在state的持仓按币种归属南北、peak=当前浮盈，正常落袋硬砍
# S1.2 高点落袋强化：peak持久化/北峰值≥6回落70%平1/3、50%再平1/3/南≥1.5/30秒扫盘/创新高移保本止损
# S1.1（继承 v8/S1 全部迭代） - 南北天门（模拟盘专用）
# S1.1 修南天门只开一仓：张数按档位上限封顶95%、51004缩量重试、开仓失败冷却10分钟不堵轮；加自动更新。
# 密钥只在本机 config.json，勿发聊天。API 只开交易、不开提币，绑 IP 白名单。
# S1：金额重置 南150/失败60/目标200 北1000/失败300/目标1500；杠杆超限自动降档；每轮写 snapshot.json。
# v8 补齐 v7 缺口：选币/方向/杠杆/张数/开仓/预设止盈止损/南北分账避重叠。
# 默认 dry_run=true：只打印拟开仓不下单。确认无误后改 config.json 里 dry_run=false 再启动。
import base64, datetime, hashlib, hmac, json, math, os, re, shutil, sys, time, urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
CFG_PATH = os.path.join(HERE, "config.json")
STATE_PATH = os.path.join(HERE, "state.json")
SNAPSHOT_PATH = os.path.join(HERE, "snapshot.json")
RECENT_ACTIONS = []
LOG_PATH = os.path.join(HERE, "trades.jsonl")
BASE = "https://www.okx.com"
class _SkipHist(Exception): pass  # S3.15 内部跳过标记
VERSION = "S3.18"

DEFAULTS = {
    "simulated": True,
    "dry_run": True,
    "scan_seconds": 8,  # S2.1: 8秒盯浮盈, 急跌硬砍不迟到
    "update_url": "",  # 自动更新版本文件地址（https，JSON: {"version":"S1.2","trader_url":"https://.../trader.py"}），空=关闭
    "update_check_seconds": 60,  # S2.2: 自动更新每1分钟查新版(原10分钟)
    "plans": {
        # budget = 本计划最多投入的保证金合计（USDT）；按当前权益估算，可在 config.json 改
        # S1.4冲刺: deploy_pct=保证金部署占当前权益比例(北90%/南100%); leverage=基础, strong_leverage=强信号(|score|>=strong_score)
        "beitianmen": {"initial": 1000, "fail_line": 300, "target": 2000, "budget": 1260, "deploy_pct": 0.90,
                       "leverage": 35, "strong_leverage": 35, "strong_score": 0.006, "min_score": 0.0003,
                       "same_dir_cap": 0.85, "max_positions": 5,
                       "coins": ["OP", "NEAR", "ENA", "LINK", "ARB", "SUI", "PEPE", "INJ", "FIL", "AVAX"],  # S1.8北小币池
                       "max_margin_per_position": 200, "hard_cut_usdt": 10, "hard_cut_margin_pct": 0.08,
                       "take_profit_min_usdt": 6},
        "nantianmen": {"initial": 150, "fail_line": 60, "target": 200, "budget": 180, "deploy_pct": 1.2,
                       "leverage": 35, "strong_leverage": 50, "strong_score": 0.006, "min_score": 0.0005,
                       "same_dir_cap": 0.75, "max_positions": 6,
                       "coins": ["SOL", "DOGE", "XRP", "ADA", "LTC", "BCH", "BTC", "ETH", "DOT"],  # S2.4南扩池高波动主流+次主流,与北零重叠(LINK/AVAX归北) S1.8南主流池(基数小经不起小币亏损)
                       "max_margin_per_position": 60, "hard_cut_usdt": 1.6, "hard_cut_margin_pct": 0.06,
                       "take_profit_min_usdt": 1.5},
    },
}

def load_cfg():
    cfg = json.loads(json.dumps(DEFAULTS))
    if os.path.exists(CFG_PATH):
        user = json.load(open(CFG_PATH, encoding="utf-8"))
        for k, v in user.items():
            if k == "plans" and isinstance(v, dict):
                for pk, pv in v.items():
                    cfg["plans"].setdefault(pk, {}).update(pv or {})
            else:
                cfg[k] = v
    if cfg.get("simulated") is not True:
        raise SystemExit("拒绝启动：S1 只允许模拟盘，config.json 里 simulated 必须为 true。")
    return cfg

CFG = load_cfg()
CFG["scan_seconds"] = min(int(CFG.get("scan_seconds", 8)), 8)  # S2.1: 旧config写20/60也强制8秒
CFG["update_check_seconds"] = min(int(CFG.get("update_check_seconds", 60)), 60)  # S2.2: 旧config写600也强制1分钟查更新
# S1.6: 北新一轮目标2000(明天12点前), 旧config target=1300自动迁移, 无需手动改
if CFG["plans"]["beitianmen"].get("target", 0) < 2000:
    CFG["plans"]["beitianmen"]["target"] = 2000
CFG["plans"]["beitianmen"]["budget"] = max(CFG["plans"]["beitianmen"].get("budget",0), 1260)
# S1.8币池对调强制生效(旧config coins不覆盖): 南主流25-35倍, 北小币50-75倍, 目标北2000南200不变
CFG["plans"]["nantianmen"]["coins"] = ["DOGE", "SOL", "BCH", "XRP", "LTC", "ADA"]  # S3.0南只留赢家币,砍ETH/BTC/DOT
CFG["plans"]["beitianmen"]["coins"] = ["OP", "NEAR", "ENA", "LINK", "ARB", "SUI", "PEPE", "INJ", "FIL", "AVAX"]
# S1.9北小币风控强制: 单仓保证金封顶200, 杠杆封顶35(防NEAR爆亏), 旧config不覆盖
_b=CFG["plans"]["beitianmen"]; _b["max_margin_per_position"]=min(_b.get("max_margin_per_position",200),200); _b["leverage"]=min(_b.get("leverage",35),35); _b["strong_leverage"]=min(_b.get("strong_leverage",35),35); _b["same_dir_cap"]=0.65; _b["hard_cut_usdt"]=8; _b["hard_cut_margin_pct"]=0.06  # S2.1急跌教训: 北同向封顶85%->65%, 硬砍10/8%->8/6%
_n=CFG["plans"]["nantianmen"]; _n["same_dir_cap"]=0.65; _n["hard_cut_usdt"]=1.8; _n["hard_cut_margin_pct"]=0.065; _n["leverage"]=35; _n["strong_leverage"]=50; _n["deploy_pct"]=1.2; _n["budget"]=max(_n.get("budget",0),180); _n["max_positions"]=5; _n["max_margin_per_position"]=60; _n["strong_score"]=0.006; _n["min_score"]=0.0012  # S2.4南发力强制,北不变  # S2.4南同向75%硬砍1.6/6%
DRY = bool(CFG.get("dry_run", True))
KEYS_OK = all(CFG.get(k) and "填" not in str(CFG.get(k)) for k in ("api_key", "secret_key", "passphrase"))

def log(obj):
    obj = {"ts": datetime.datetime.now().isoformat(timespec="seconds"), **obj}
    RECENT_ACTIONS.append(obj); del RECENT_ACTIONS[:-30]
    print(json.dumps(obj, ensure_ascii=False))
    try:
        with open(LOG_PATH, "a", encoding="utf-8") as f:
            f.write(json.dumps(obj, ensure_ascii=False) + "\n")
    except OSError:
        pass

def http(method, path, body=None, private=False):
    data = json.dumps(body) if body is not None else ""
    headers = {"Content-Type": "application/json", "User-Agent": "Mozilla/5.0 okx-trader-s3.9"}
    if private:
        if not KEYS_OK:
            raise RuntimeError("config.json 三件套未填")
        ts = datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        sign = base64.b64encode(hmac.new(CFG["secret_key"].encode(),
                                (ts + method + path + data).encode(), hashlib.sha256).digest()).decode()
        headers.update({"OK-ACCESS-KEY": CFG["api_key"], "OK-ACCESS-SIGN": sign,
                        "OK-ACCESS-TIMESTAMP": ts, "OK-ACCESS-PASSPHRASE": CFG["passphrase"],
                        "x-simulated-trading": "1"})  # 硬编码模拟盘标识
    req = urllib.request.Request(BASE + path, data=data.encode() if data else None,
                                 headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=8) as resp:
        out = json.load(resp)
    if out.get("code") != "0":
        raise RuntimeError(f"OKX {path} code={out.get('code')} msg={out.get('msg')} data={out.get('data')}")
    return out.get("data") or []

# ---------- 行情与信号（公开接口，无需密钥） ----------
def candles(inst, bar="15m", limit=80):
    rows = http("GET", f"/api/v5/market/candles?instId={inst}&bar={bar}&limit={limit}")
    rows = [r for r in rows if r[8] == "1"] or rows  # 优先已收盘K线
    return list(reversed(rows))  # 旧 -> 新

def ema(vals, n):
    k = 2 / (n + 1); out = vals[0]
    for v in vals[1:]:
        out = v * k + out * (1 - k)
    return out

def signal(inst):
    rows = candles(inst)
    closes = [float(r[4]) for r in rows]
    highs = [float(r[2]) for r in rows]; lows = [float(r[3]) for r in rows]
    price = closes[-1]
    trend = ema(closes, 9) / ema(closes, 21) - 1
    mom_1h = closes[-1] / closes[-5] - 1 if len(closes) >= 5 else 0
    mom_4h = closes[-1] / closes[-17] - 1 if len(closes) >= 17 else 0
    mom_15m = closes[-1] / closes[-2] - 1 if len(closes) >= 2 else 0
    score = trend * 2 + mom_1h + mom_4h * 0.5 + mom_15m * 1.5  # S2.0加15分钟趋势权重
    trs = [max(highs[i] - lows[i], abs(highs[i] - closes[i-1]), abs(lows[i] - closes[i-1]))
           for i in range(1, len(rows))]
    atr_pct = (sum(trs[-14:]) / min(14, len(trs))) / price if trs else 0.005
    # S1.8流动性: 近80根15m(约20h)成交额(volCcyQuote), 北小币过滤用
    try:
        vol_quote = sum(float(r[7] or 0) for r in rows)
    except Exception:
        vol_quote = 0.0
    _ck=_sig_cache.get(inst)
    if _ck and time.time()-_ck[0]<300:
        trend_1h,funding,mtf=_ck[1],_ck[2],_ck[3]
        score=score+mtf["score_add"]
        return {"inst": inst, "price": price, "score": score, "atr_pct": atr_pct,"vol_quote_20h": vol_quote, "trend_1h": trend_1h, "funding": funding,"mtf":mtf,"side": "long" if score >= 0 else "short"}
    # S3.3多周期: 日K/1H/30m EMA9/21趋势 + 1m动量
    def _tf(bar,limit=40):
        try:
            rr=candles(inst,bar=bar,limit=limit); cc=[float(r[4]) for r in rr]
            return ema(cc,9)/ema(cc,21)-1
        except Exception:
            return 0.0
    trend_1d=_tf("1D",40); trend_1h=_tf("1H",40); trend_30m=_tf("30m",40)
    try:
        r1m=candles(inst,bar="1m",limit=10); c1m=[float(r[4]) for r in r1m]
        mom_1m=c1m[-1]/c1m[-6]-1 if len(c1m)>=6 else 0.0
    except Exception:
        mom_1m=0.0
    mtf={"1d":round(trend_1d,5),"1h":round(trend_1h,5),"30m":round(trend_30m,5),"1m_mom":round(mom_1m,5),
         "score_add":trend_1d*1.5+trend_1h*2+trend_30m*1.5+mom_1m*1.0}
    score=score+mtf["score_add"]
    # S2.3资金费率拥挤度(公开接口)
    try:
        fr=http("GET", f"/api/v5/public/funding-rate?instId={inst}")
        funding=float(fr[0].get("fundingRate") or 0) if fr else 0.0
    except Exception:
        funding=0.0
    _sig_cache[inst]=(time.time(),trend_1h,funding,mtf)
    return {"inst": inst, "price": price, "score": score, "atr_pct": atr_pct,
            "vol_quote_20h": vol_quote, "trend_1h": trend_1h, "funding": funding, "mtf": mtf,
            "side": "long" if score >= 0 else "short"}

_sig_cache={}
_instruments = {}
def instrument(inst):
    if inst not in _instruments:
        _instruments[inst] = http("GET", f"/api/v5/public/instruments?instType=SWAP&instId={inst}")[0]
    return _instruments[inst]

def round_step(x, step):
    return math.floor(x / step) * step if step > 0 else x

def fmt(x, step):
    decimals = max(0, -int(math.floor(math.log10(step)))) if 0 < step < 1 else 0
    return f"{x:.{decimals}f}"

_tiers = {}
def max_sz_for(inst, leverage, side="long"):
    """当前杠杆下同方向最大持仓张数（OKX 51004 的上限）。
    1) 公开 position-tiers（instFamily 参数）：档位 maxLever>=leverage 的最大 maxSz；
    2) 有密钥时再查私有 max-size（逐仓双向模式的真实上限，如 ENA 200张），取两者较小。失败返回 None。"""
    if inst not in _tiers:
        family = inst.rsplit("-SWAP", 1)[0]
        try:
            _tiers[inst] = http("GET", f"/api/v5/public/position-tiers?instType=SWAP&instFamily={family}&tdMode=isolated")
        except Exception as e:
            log({"action": "position_tiers_error", "inst": inst, "error": str(e)})
            _tiers[inst] = []
    best = None
    for t in _tiers[inst]:
        try:
            if float(t.get("maxLever") or 0) >= leverage:
                best = max(best or 0, float(t.get("maxSz") or 0))
        except Exception:
            continue
    if KEYS_OK:
        try:
            rows = http("GET", f"/api/v5/account/max-size?instId={inst}&tdMode=isolated&ccy=USDT", private=True)
            if rows:
                avail = float(rows[0].get("maxBuy" if side == "long" else "maxSell") or 0)
                if avail > 0:
                    best = min(best, avail) if best else avail
        except Exception as e:
            log({"action": "max_size_error", "inst": inst, "error": str(e)})
    return best or None

def plan_open(sig, margin, leverage, plan_name=None):
    spec = instrument(sig["inst"])
    try:
        max_lev = int(float(spec.get("lever") or leverage))
        leverage = min(leverage, max_lev) if max_lev > 0 else leverage
    except Exception:
        pass
    ct_val = float(spec["ctVal"]); ct_mult = float(spec.get("ctMult") or 1)
    lot = float(spec["lotSz"]); min_sz = float(spec["minSz"]); tick = float(spec["tickSz"])
    price = sig["price"]
    sz = round_step(margin * leverage / (price * ct_val * ct_mult), lot)
    sz_capped_from = None
    cap_sz = max_sz_for(sig["inst"], leverage, sig["side"])
    if cap_sz:
        capped = round_step(cap_sz * 0.95, lot)
        if sz > capped:
            sz_capped_from, sz = round(sz, 8), capped
    if sz < min_sz:
        return None
    notional = sz * price * ct_val * ct_mult
    # 止损距离：ATR 驱动，并保证在强平距离（约 1/杠杆）之内留余量
    sl_pct = min(max(sig["atr_pct"] * 1.0, 0.0035), 0.7 / leverage)  # S2.3止损距强平留>=30%缓冲
    tp_pct = max(sl_pct * 1.8, 0.0045)
    if plan_name == "beitianmen":
        tp_pct = max(tp_pct, sig["atr_pct"] * 2.2)  # S2.0北
    if plan_name == "nantianmen":
        tp_pct = max(tp_pct, sig["atr_pct"] * 2.0)  # S2.4南止盈ATR*2.0让利润跑 # S2.0北止盈拉长ATR*2.2让利润跑, 南不变
    if sig["side"] == "long":
        tp = round_step(price * (1 + tp_pct), tick); sl = round_step(price * (1 - sl_pct), tick)
    else:
        tp = round_step(price * (1 - tp_pct), tick); sl = round_step(price * (1 + sl_pct), tick)
    return {"inst": sig["inst"], "side": sig["side"], "price": price, "sz": round(sz, 8), "lot": lot,
            "tick": tick, "margin_est": round(notional / leverage, 2), "notional": round(notional, 2),
            "leverage": leverage, "tp": round(tp, 10), "sl": round(sl, 10), "score": round(sig["score"], 5),
            "max_sz": cap_sz, "sz_capped_from": sz_capped_from}

# ---------- 账户（私有接口，模拟盘） ----------
_pos_mode = None
def pos_mode():
    global _pos_mode
    if _pos_mode is None:
        cfg = http("GET", "/api/v5/account/config", private=True)
        _pos_mode = (cfg[0].get("posMode") if cfg else "net_mode")
    return _pos_mode

def positions():
    if DRY and not KEYS_OK:
        return []
    rows = http("GET", "/api/v5/account/positions?instType=SWAP", private=True)
    return [r for r in rows if float(r.get("pos") or 0) != 0]

def set_leverage(inst, leverage, side):
    body = {"instId": inst, "lever": str(leverage), "mgnMode": "isolated"}
    if pos_mode() == "long_short_mode":
        body["posSide"] = side
    return http("POST", "/api/v5/account/set-leverage", body, private=True)

LEVERAGE_LADDER = [75, 65, 50, 35, 25, 20, 15, 10, 5]
def set_leverage_with_fallback(inst, desired, side):
    """set-leverage 报 59102 超过最大杠杆时自动降档重试，返回实际杠杆。"""
    ladder = [desired] + [x for x in LEVERAGE_LADDER if x < desired]
    last = None
    for lev in ladder:
        try:
            set_leverage(inst, lev, side)
            if lev != desired:
                log({"action": "leverage_downgrade", "inst": inst, "desired": desired, "actual": lev})
            return lev
        except Exception as e:
            last = e
            if "59102" in str(e) or "exceeds the maximum" in str(e) or "Leverage" in str(e):
                continue
            raise
    raise last

def validate_tp_sl(plan):
    """S1.6修51050/51053: 下单前取最新价校验TP/SL方向, 价格已穿越则按原距离比例修正"""
    try:
        rows=http("GET", f"/api/v5/market/ticker?instId={plan['inst']}")
        last=float(rows[0].get("markPx") or rows[0]["last"]) if rows else plan["price"]  # S2.9按标记价校验,防51052
    except Exception:
        last=plan["price"]
    tick=plan["tick"]; base=plan["price"] if plan.get("price") else last
    tp_pct=abs(plan["tp"]-base)/base; sl_pct=abs(plan["sl"]-base)/base
    tp_pct=max(tp_pct,0.006); sl_pct=max(sl_pct,0.0045)
    if plan["side"]=="long":
        if True:  # S2.9每次按标记价重建
            old=(plan["tp"],plan["sl"])
            plan["tp"]=round(round_step(last*(1+tp_pct),tick),10)
            plan["sl"]=round(round_step(last*(1-sl_pct),tick),10)
            log({"action":"tp_sl_fixed","inst":plan["inst"],"side":"long","last":last,"old_tp":old[0],"old_sl":old[1],"tp":plan["tp"],"sl":plan["sl"]})
    else:
        if True:  # S2.9每次按标记价重建
            old=(plan["tp"],plan["sl"])
            plan["tp"]=round(round_step(last*(1-tp_pct),tick),10)
            plan["sl"]=round(round_step(last*(1+sl_pct),tick),10)
            log({"action":"tp_sl_fixed","inst":plan["inst"],"side":"short","last":last,"old_tp":old[0],"old_sl":old[1],"tp":plan["tp"],"sl":plan["sl"]})
    plan["price"]=last
    return plan

def place(plan):
    plan=validate_tp_sl(plan)
    body = {"instId": plan["inst"], "tdMode": "isolated",
            "side": "buy" if plan["side"] == "long" else "sell",
            "ordType": "market", "sz": fmt(plan["sz"], plan["lot"]),
            "attachAlgoOrds": [{"attachAlgoClOrdId": "s1" + str(int(time.time() * 1000))[-12:],
                                "tpTriggerPx": fmt(plan["tp"], plan["tick"]), "tpOrdPx": "-1",
                                "slTriggerPx": fmt(plan["sl"], plan["tick"]), "slOrdPx": "-1"}]}
    if pos_mode() == "long_short_mode":
        body["posSide"] = plan["side"]
    return http("POST", "/api/v5/trade/order", body, private=True)

def place_with_retry(plan):
    """下单；报 51004（超同方向最大张数）时解析上限、缩到上限95%重试一次。"""
    try:
        return place(plan)
    except Exception as e:
        msg = str(e)
        if any(c in msg for c in ("51050","51052","51053")):
            log({"action":"tp_sl_retry","inst":plan["inst"],"error":msg[:200]})
            plan["price"]=0  # 强制按最新价重算TP/SL
            # 用当前tp/sl距离比例重建: validate内部base为0时用last
            return place(plan)
        if "51004" not in msg:
            raise
        m = re.search(r"more than ([\d.]+)\s*\(contracts\)", msg) or re.search(r"maximum[^0-9]*([\d.]+)", msg)
        if not m:
            raise
        limit = float(m.group(1))
        spec = instrument(plan["inst"]); lot = float(spec["lotSz"]); min_sz = float(spec["minSz"])
        new_sz = round_step(limit * 0.95, lot)
        if new_sz < min_sz or new_sz >= plan["sz"]:
            raise
        log({"action": "shrink_retry_51004", "inst": plan["inst"], "old_sz": plan["sz"],
             "limit_sz": limit, "new_sz": new_sz})
        ratio = new_sz / plan["sz"]
        plan["sz"] = round(new_sz, 8)
        plan["notional"] = round(plan["notional"] * ratio, 2)
        plan["margin_est"] = round(plan["margin_est"] * ratio, 2)
        return place(plan)

def close(inst, side, sz):
    spec = instrument(inst); lot = float(spec["lotSz"])
    body = {"instId": inst, "tdMode": "isolated",
            "side": "sell" if side == "long" else "buy",
            "ordType": "market", "sz": fmt(sz, lot), "reduceOnly": "true"}
    if pos_mode() == "long_short_mode":
        body["posSide"] = side
    return http("POST", "/api/v5/trade/order", body, private=True)

# ---------- 本地分账状态 ----------
def load_state():
    if os.path.exists(STATE_PATH):
        try:
            st = json.load(open(STATE_PATH, encoding="utf-8"))
            # S1.2: peak_upl/take_stage/breakeven 持久化恢复，换版重启不清零
            st.setdefault("positions", {}); st.setdefault("cooldown_until", {})
            st.setdefault("peak_upl", {}); st.setdefault("take_stage", {}); st.setdefault("breakeven_done", {}); st.setdefault("hard_cut_history", {})  # S2.5硬砍冷却/连砍计数持久化,重启不丢
            st.setdefault("realized", {"beitianmen": 0.0, "nantianmen": 0.0})
            return st
        except Exception:
            pass
    return {"positions": {}, "cooldown_until": {}, "hard_cut_history": {}, "peak_upl": {}, "take_stage": {}, "breakeven_done": {}, "realized": {"beitianmen": 0.0, "nantianmen": 0.0}, "season": "S1"}

def save_state(st):
    with open(STATE_PATH, "w", encoding="utf-8") as f:
        json.dump(st, f, ensure_ascii=False, indent=2)

WEIGHTS = [0.26, 0.22, 0.20, 0.17, 0.15, 0.10]  # S2.4南6仓(前5不变北不受影响)  # 不等分配：信号越强分得越多


def _entry_est(meta):
    """S3.12: 入场价估计。优先真实price/entry;老仓meta缺失时用tp/sl中点近似(空间同口径)。"""
    en = float(meta.get("price") or meta.get("entry") or 0)
    if en:
        return en
    tp, sl = float(meta.get("tp") or 0), float(meta.get("sl") or 0)
    return (tp + sl) / 2 if tp and sl else 0.0

def _backfill_missing_meta(inst, meta):
    """S3.12: 漏报仓meta无price/sz时查成交历史回填;10分钟内不重复查。查不到不写price(快照走_entry_est中点估算),但推导sz供兜底reduceOnly平仓。"""
    if meta.get("price") and meta.get("sz"):
        return
    now = time.time()
    if now - float(meta.get("backfill_tried_at") or 0) < 600:
        return
    meta["backfill_tried_at"] = now
    try:
        opened_ms = int(datetime.datetime.fromisoformat(meta.get("opened_at") or "").timestamp() * 1000)
    except Exception:
        opened_ms = int((now - 3600) * 1000)
    try:
        rows = http("GET", f"/api/v5/trade/fills-history?instType=SWAP&instId={inst}&begin={opened_ms-600000}&end={opened_ms+600000}&limit=100", private=True) or []
        want_side = "sell" if meta.get("side") == "short" else "buy"
        fills = [r for r in rows if r.get("side") == want_side and float(r.get("fillSz") or 0) > 0]
        if fills:
            tot = sum(float(r["fillSz"]) for r in fills)
            avg = sum(float(r["fillPx"]) * float(r["fillSz"]) for r in fills) / tot
            meta["price"] = avg; meta["entry"] = avg; meta["sz"] = tot
            log({"action": "missing_meta_backfilled", "inst": inst, "entry": round(avg, 8), "sz": tot, "fills": len(fills)})
            return
    except Exception as e:
        log({"action": "missing_meta_backfill_error", "inst": inst, "error": str(e)[:150]})
    en = _entry_est(meta); notional = float(meta.get("notional") or 0)
    if en and notional and not meta.get("sz"):
        try:
            spec = instrument(inst)
            ct = float(spec["ctVal"]) * float(spec.get("ctMult") or 1); lot = float(spec["lotSz"])
            sz = int(notional / (en * ct) / lot) * lot  # 向下取整,reduceOnly不超仓
            if sz > 0:
                meta["sz"] = round(sz, 8); meta["sz_estimated"] = True
                log({"action": "missing_meta_sz_estimated", "inst": inst, "entry_est": round(en, 8), "sz": meta["sz"]})
        except Exception as e:
            log({"action": "missing_meta_sz_est_error", "inst": inst, "error": str(e)[:150]})

def _cap_est_upl(meta, upl, en, direction):
    """S3.16: 漏报估算upl封顶TP/封底SL,防穿TP/SL后权益虚高/虚低漂移。tp/sl不在对应侧则不封。"""
    notional = float(meta.get("notional") or 0)
    if not notional or not en:
        return upl
    tp, sl = float(meta.get("tp") or 0), float(meta.get("sl") or 0)
    if tp and (tp - en) * direction > 0:
        upl = min(upl, notional * (tp - en) / en * direction)
    if sl and (sl - en) * direction < 0:
        upl = max(upl, notional * (sl - en) / en * direction)
    return upl

def _tp_crossed(meta, px, en, direction):
    tp = float(meta.get("tp") or 0)
    return bool(tp and en and (tp - en) * direction > 0 and (px - tp) * direction >= 0)


def write_snapshot(st, live):
    live_by = {p["instId"]: p for p in live}
    plans = {}
    for name, pc in CFG["plans"].items():
        poss, upl_sum = [], 0.0
        for inst, meta in st["positions"].items():
            if meta["plan"] != name:
                continue
            p = live_by.get(inst, {})
            upl = float(p.get("upl") or 0); _est = False
            if not p and _entry_est(meta) and meta.get("notional"):
                try:
                    _t = http("GET", f"/api/v5/market/ticker?instId={inst}")
                    _px = float(_t[0]["last"]); _en = _entry_est(meta)
                    _dir = 1 if meta["side"] == "long" else -1
                    upl = float(meta["notional"]) * (_px - _en) / _en * _dir; _est = True
                    upl = _cap_est_upl(meta, upl, _en, _dir)  # S3.16: 估算封顶TP/封底SL
                    meta["last_upl_est"] = round(upl, 4)  # S3.15: 存上次估算供ticker失败兜底
                except Exception:
                    if meta.get("last_upl_est") is not None:  # S3.15: ticker失败沿用上次估算,不再静默记0扭曲权益
                        upl = float(meta["last_upl_est"]); _est = True
            upl_sum += upl
            poss.append({"inst": inst, "side": meta["side"], "leverage": meta.get("leverage"),
                         "margin_est": meta.get("margin_est"), "notional": meta.get("notional"),
                         "avg_px": p.get("avgPx"), "mark_px": p.get("markPx"), "upl": round(upl, 4),
                         "tp": meta.get("tp"), "sl": meta.get("sl"), "opened_at": meta.get("opened_at"), "upl_estimated": _est})
        realized = round(float(st.get("realized", {}).get(name, 0.0)), 4)
        equity = round(pc["initial"] + realized + upl_sum, 4)
        plans[name] = {"initial": pc["initial"], "fail_line": pc["fail_line"], "target": pc["target"],
                       "equity_est": equity, "realized_cum": realized, "upl": round(upl_sum, 4),
                       "positions": poss, "position_count": len(poss)}
    snap = {"season": "S1", "version": VERSION, "updated_at": datetime.datetime.now().isoformat(timespec="seconds"),
            "simulated": True, "dry_run": DRY, "plans": plans,
            "recent_actions": RECENT_ACTIONS[-20:]}
    try:
        with open(SNAPSHOT_PATH, "w", encoding="utf-8") as f:
            json.dump(snap, f, ensure_ascii=False, indent=2)
    except OSError as e:
        print(f"snapshot 写入失败: {e}")
    return snap

def move_sl_to_breakeven(inst, meta, p):
    """创新高且浮盈达门槛：尝试把止损上移到保本+（开仓价外加0.1%缓冲）。
    OKX attachAlgo 修改走 /trade/amend-algos（需 algoId）；查不到/不支持则记录，
    由回落70%/50%硬规则兜底落袋，绝不因移止损失败中断扫盘。"""
    try:
        avg = float(p.get("avgPx") or 0)
        if avg <= 0:
            return False
        spec = instrument(inst); tick = float(spec["tickSz"])
        if meta["side"] == "long":
            new_sl = round_step(avg * 1.001, tick)
        else:
            new_sl = round_step(avg * 0.999, tick)
        algos = http("GET", f"/api/v5/trade/orders-algo-pending?instId={inst}&ordType=conditional", private=True)
        target = None
        for a in algos or []:
            if a.get("slTriggerPx"):
                target = a; break
        if not target:
            log({"action": "breakeven_sl_skip", "inst": inst, "reason": "no_pending_algo_sl", "new_sl": new_sl})
            return False
        body = {"instId": inst, "algoId": target["algoId"], "newSlTriggerPx": fmt(new_sl, tick), "newSlOrdPx": "-1"}
        http("POST", "/api/v5/trade/amend-algos", body, private=True)
        meta["sl"] = new_sl
        log({"action": "breakeven_sl_moved", "inst": inst, "side": meta["side"], "avg_px": avg, "new_sl": new_sl})
        return True
    except Exception as e:
        log({"action": "breakeven_sl_error", "inst": inst, "error": str(e),
             "fallback": "drawdown_70_50_hard_rule"})
        return False


NAN_COINS = {"SOL", "XRP", "DOGE", "ADA", "LTC", "BCH"}  # S2.4南扩池,北池币归北零重叠
def adopt_orphans(st, live):
    """S1.3 接管孤儿仓：全部持仓里不在state的，按新币池归属（主流5币→南，小币→北）
    写入state，peak=当前浮盈，之后正常高点落袋/硬砍/保本止损。每轮扫盘都查，
    重启/换版/state丢失都能自动接回，不再有仓位无人管。"""
    adopted = []
    for p in live:
        inst = p["instId"]
        if inst in st["positions"]:
            continue
        coin = inst.split("-")[0]
        plan = "nantianmen" if coin in NAN_COINS else "beitianmen"
        pos = float(p.get("pos") or 0)
        side = p.get("posSide") if p.get("posSide") in ("long", "short") else ("long" if pos > 0 else "short")
        upl = float(p.get("upl") or 0)
        margin = float(p.get("margin") or 0)
        try:
            lev = int(float(p.get("lever") or CFG["plans"][plan]["leverage"]))
        except Exception:
            lev = CFG["plans"][plan]["leverage"]
        meta = {"plan": plan, "side": side, "margin_est": round(margin, 4),
                "notional": round(abs(float(p.get("notionalUsd") or margin * lev)), 4),
                "leverage": lev, "entry": float(p.get("avgPx") or 0),
                "price": float(p.get("avgPx") or 0), "sz": abs(pos),  # S3.10: 漏报兜底估算/平仓需要
                "tp": None, "sl": None, "adopted": True,
                "opened_at": datetime.datetime.now().isoformat(timespec="seconds")}
        st["positions"][inst] = meta
        st["peak_upl"][inst] = upl
        st.setdefault("take_stage", {})[inst] = 0
        st.setdefault("breakeven_done", {})[inst] = False
        adopted.append(inst)
        log({"action": "adopt_orphan", "plan": plan, "inst": inst, "side": side,
             "leverage": lev, "margin": round(margin, 4), "entry": meta["entry"],
             "upl": round(upl, 4), "peak": round(upl, 4)})
    return adopted


def trend_mode(inst, side):
    # S1.7灵活落袋: 5分钟动量与持仓方向一致程度判趋势强度
    try:
        rows=candles(inst,bar="5m",limit=6)
        closes=[float(r[4]) for r in rows][::-1]
        mom=(closes[-1]/closes[0]-1) if closes[0] else 0
        aligned=mom if side=="long" else -mom
        if aligned>=0.0015: return "strong",round(aligned,5)
        if aligned<=0.0003: return "weak",round(aligned,5)
        return "normal",round(aligned,5)
    except Exception:
        return "normal",0.0


def should_rotate(age_min, upl, margin, stronger):
    # S2.0北弱仓轮动: 持仓>=30分钟, 浮盈<保证金2%, 且有更强信号
    return age_min >= 30 and margin > 0 and upl < margin * 0.02 and stronger

def should_add(upl, margin, tmode, done):
    # S2.0北强仓加仓: 浮盈>保证金10%且趋势强, 每仓一次加50%
    return margin > 0 and upl > margin * 0.10 and tmode == "strong" and not done

def _age_min(meta):
    try:
        t = datetime.datetime.fromisoformat(meta.get("opened_at") or "")
        return (datetime.datetime.now() - t).total_seconds() / 60
    except Exception:
        return 0


# ---------- S2.5 防反复横跳 / S2.6 南冷却缩短 ----------
HARD_CUT_COOLDOWN_SECONDS = 900  # 北:同币硬砍后同方向15分钟不重开(保持不变)
SOUTH_HARD_CUT_COOLDOWN_SECONDS = 300  # S2.6南:5分钟(S2.5的15分钟致南只剩2仓、部署不足)
HARD_CUT_STREAK_WINDOW = 4 * 3600  # 4小时内连砍才算连续,太久远的旧账不连坐
def hard_cut_cooldown_seconds(plan):
    return SOUTH_HARD_CUT_COOLDOWN_SECONDS if plan == "nantianmen" else HARD_CUT_COOLDOWN_SECONDS

def hard_cut_until(rec):
    """冷却截止时刻。S2.6迁移:S2.5旧state里南记录until=last_ts+900,按南5分钟封顶自动缩短,不用等满15分钟。"""
    if not rec:
        return 0.0
    until = float(rec.get("until", 0) or 0)
    last_ts = float(rec.get("last_ts", 0) or 0)
    if rec.get("plan") == "nantianmen" and last_ts:
        until = min(until, last_ts + SOUTH_HARD_CUT_COOLDOWN_SECONDS)
    return until

def register_hard_cut(st, inst, plan, side, reason="hard_cut", now=None):
    """登记硬砍:同方向冷却(南5分钟/北15分钟,信号反转可提前),连砍计数+1。返回记录。"""
    now = time.time() if now is None else now
    hist = st.setdefault("hard_cut_history", {})
    rec = hist.get(inst) or {}
    streak = int(rec.get("streak", 0)) + 1 if now - float(rec.get("last_ts", 0)) <= HARD_CUT_STREAK_WINDOW else 1
    cd = hard_cut_cooldown_seconds(plan)
    rec = {"streak": streak, "last_ts": now, "last_side": side, "plan": plan,
           "blocked_side": side, "until": now + cd, "reason": reason}
    hist[inst] = rec
    log({"action": "hard_cut_cooldown", "plan": plan, "inst": inst, "side": side,
         "streak": streak, "cooldown_seconds": cd, "cooldown_minutes": cd // 60,
         "reopen_rule": f"{cd // 60}分钟后或信号反转", "halve_next": streak >= 2})
    return rec

def hard_cut_blocked(rec, side, now=None):
    """冷却期内同方向禁开;信号反转(方向与被砍方向相反)放行。"""
    if not rec:
        return False
    now = time.time() if now is None else now
    return now < hard_cut_until(rec) and side == rec.get("blocked_side")

def south_cooled_count(st, pc, now=None):
    """南池当前处于硬砍冷却(未到期)的币数,供门槛放宽判断。"""
    now = time.time() if now is None else now
    hist = st.get("hard_cut_history", {}) or {}
    return sum(1 for coin in pc.get("coins", [])
               if hard_cut_until(hist.get(f"{coin}-USDT-SWAP")) > now)

def south_relaxed_min_score(base_min, cooled_count):
    """S2.6南补仓放宽:冷却币>=3门槛降到0.4倍(0.0005->0.0002),>=5降到0.2倍(->0.0001);其余不变。"""
    if cooled_count >= 5:
        return min(base_min, max(0.0001, base_min * 0.2))
    if cooled_count >= 3:
        return min(base_min, max(0.0002, base_min * 0.4))
    return base_min

def repeat_hard_cut_factor(rec, now=None):
    """连续>=2次硬砍的币下次开仓降仓50%,直到一笔盈利平仓清零计数。"""
    if not rec:
        return 1.0
    now = time.time() if now is None else now
    if now - float(rec.get("last_ts", 0)) > HARD_CUT_STREAK_WINDOW:
        return 1.0
    return 0.5 if int(rec.get("streak", 0)) >= 2 else 1.0

def effective_min_score(plan_name, scores, base_min):
    """北震荡市提门槛:全池无强信号(|score|>=0.006)视为震荡,门槛抬到0.0015防弱信号反复横跳;南发力不抬。"""
    if plan_name != "beitianmen" or not scores:
        return base_min, False
    if max(abs(x) for x in scores) >= 0.006:
        return base_min, False
    return max(base_min * 5, 0.0015), True

def queue_pending_realized(st, inst, meta, est_pnl=None):
    # S3.10: 硬砍/轮动平仓删跟踪前先入队,后续轮次查平仓历史补记已实现(此前删跟踪后永不入账,南已实现冻结)
    st.setdefault("pending_realized", []).append(
        {"inst": inst, "plan": meta.get("plan"), "opened_at": meta.get("opened_at"),
         "queued_at": datetime.datetime.now().isoformat(timespec="seconds"), "est_pnl": est_pnl, "attempts": 0})

def process_pending_realized(st):
    pend = st.setdefault("pending_realized", [])
    for item in list(pend):
        try:
            hist = http("GET", f"/api/v5/account/positions-history?instType=SWAP&instId={item['inst']}&limit=100", private=True)
            counted = set(st.setdefault("counted_pos_ids", []))
            try: opened_ms = int(datetime.datetime.fromisoformat(item.get("opened_at") or "").timestamp() * 1000)
            except Exception: opened_ms = 0
            cand = [h for h in (hist or []) if str(h.get("posId") or "") not in counted and int(h.get("uTime") or 0) > opened_ms]
            if cand:
                h0 = max(cand, key=lambda h: int(h.get("uTime") or 0))
                if h0.get("posId"): st["counted_pos_ids"] = (st["counted_pos_ids"] + [str(h0["posId"])])[-500:]
                pnl = float(h0.get("realizedPnl") or 0)
                st["realized"][item["plan"]] = round(st["realized"].get(item["plan"], 0.0) + pnl, 4)
                log({"action": "pending_realized_booked", "plan": item["plan"], "inst": item["inst"], "realized_pnl": pnl})
                pend.remove(item)
            else:
                item["attempts"] = int(item.get("attempts") or 0) + 1
                if item["attempts"] >= 20:
                    pnl = float(item.get("est_pnl") or 0)
                    st["realized"][item["plan"]] = round(st["realized"].get(item["plan"], 0.0) + pnl, 4)
                    log({"action": "pending_realized_booked_estimate_unreconciled", "plan": item["plan"], "inst": item["inst"], "realized_pnl_est": pnl})
                    pend.remove(item)
        except Exception as e:
            log({"action": "pending_realized_error", "inst": item.get("inst"), "error": str(e)[:150]})

def scan_once():
    st = load_state()
    live = positions()
    live_by_inst = {p["instId"]: p for p in live}
    if not DRY:
        adopt_orphans(st, live)  # S1.3: 先接管孤儿仓再管理/开仓
        process_pending_realized(st)  # S3.10: 补记硬砍/轮动平仓的已实现
    # S1.9: 归属按开仓时计划冻结, 换币池不改历史归属
    # 清理已平仓记录 + 冷却，避免刚平就反手乱开
    st.setdefault("realized", {"beitianmen": 0.0, "nantianmen": 0.0})
    if not st.get("s19_attribution_fixed") and not DRY:
        st["realized"]["nantianmen"] = -28.04  # S1.9修正: 南基准121.96=150-28.04, 对调误记归还北
        st["s19_attribution_fixed"] = True
        log({"action": "s19_attribution_correction", "nantianmen_realized_cum": -28.04, "nantianmen_equity_base": 121.96, "beitianmen_unchanged": st["realized"].get("beitianmen")})
    if not st.get("s28_accounting_fixed") and not DRY:
        st["realized"]["nantianmen"] = -10.47; st["realized"]["beitianmen"] = 267.52
        st["s28_accounting_fixed"] = True; st["counted_pos_ids"] = []; st["missing_count"] = {}
        log({"action": "s28_accounting_correction", "nantianmen_realized_cum": -10.47, "beitianmen_realized_cum": 267.52, "note": "reset to 10:44 verified, duplicate-count window excluded"})
    for inst in list(st["positions"]):
        if inst in live_by_inst:
            st.setdefault("missing_count", {}).pop(inst, None); st["positions"][inst].pop("fallback_no_position", None)  # S3.13: 仓恢复可见清51169标记
            _lp = live_by_inst[inst]; _lm = st["positions"][inst]  # S3.10: 老仓回填开仓价/张数
            if not _lm.get("price") and _lp.get("avgPx"): _lm["price"] = float(_lp["avgPx"]); _lm["entry"] = float(_lp["avgPx"])
            if not _lm.get("sz") and _lp.get("pos"): _lm["sz"] = abs(float(_lp["pos"]))
        if inst not in live_by_inst and not DRY:
            # S2.8: 持仓接口间歇漏报,连续3轮缺失才确认平仓,期间保留跟踪防重开叠仓
            mc = st.setdefault("missing_count", {}); mc[inst] = int(mc.get(inst, 0)) + 1
            if mc[inst] < 10:
                log({"action": "position_missing_unconfirmed", "inst": inst, "missing_count": mc[inst]})
                if mc[inst] >= 3:
                    _m = st["positions"][inst]
                    try:
                        _t = http("GET", f"/api/v5/market/ticker?instId={inst}")
                        _backfill_missing_meta(inst, _m)
                        _px = float(_t[0]["last"]); _en = _entry_est(_m); _not = float(_m.get("notional") or 0)
                        if _en and _not:
                            _dir = 1 if _m["side"] == "long" else -1
                            _upl = _not * (_px - _en) / _en * _dir
                            _upl = _cap_est_upl(_m, _upl, _en, _dir)  # S3.16
                            _pc2 = CFG["plans"][_m["plan"]]; _mar2 = float(_m.get("margin_est") or 0)
                            _line2 = min(_pc2["hard_cut_usdt"], _mar2 * _pc2["hard_cut_margin_pct"]) if _mar2 else _pc2["hard_cut_usdt"]
                            log({"action":"missing_position_upl_est","inst":inst,"upl_est":round(_upl,2),"hard_line":round(_line2,2)})
                            if _tp_crossed(_m, _px, _en, _dir) and not _m.get("fallback_no_position"):  # S3.16: 穿TP兜底平仓锁利
                                close(inst, _m["side"], abs(float(_m.get("sz") or 0)))
                                log({"action":"missing_position_tp_close","inst":inst,"upl_est":round(_upl,2),"px":_px,"tp":_m.get("tp")})
                            elif _upl <= -_line2 and not _m.get("fallback_no_position"):  # S3.13: 51169后停重试兜底,转平仓历史确认
                                close(inst, _m["side"], abs(float(_m.get("sz") or 0)))
                                log({"action":"missing_position_fallback_close","inst":inst,"upl_est":round(_upl,2)})
                    except Exception as e:
                        if "51169" in str(e):  # S3.13: 无仓可平(TP/SL已触发或仓已不存在),停兜底重试并立即转平仓历史确认入账
                            _m["fallback_no_position"] = True; mc[inst] = max(int(mc.get(inst,0)), 10)
                            log({"action":"missing_fallback_no_position","inst":inst,"error":str(e)[:150]})
                        else:
                            log({"action":"missing_fallback_error","inst":inst,"error":str(e)[:150]})
                continue
            meta = st["positions"][inst]; cand = []; hist = []
            try:
                if mc[inst] % 3 != 0: raise _SkipHist()  # S3.15: 查平仓历史降频每3轮一次,缩短单轮周期(4仓逐个查拖到4.5分钟)
                hist = http("GET", f"/api/v5/account/positions-history?instType=SWAP&instId={inst}&limit=10", private=True)
                counted = set(st.setdefault("counted_pos_ids", []))
                try: opened_ms = int(datetime.datetime.fromisoformat(meta.get("opened_at") or "").timestamp() * 1000)
                except Exception: opened_ms = 0
                cand = [h for h in (hist or []) if str(h.get("posId") or "") not in counted and int(h.get("uTime") or 0) > opened_ms]
                if cand:
                    h0 = max(cand, key=lambda h: int(h.get("uTime") or 0))
                    if h0.get("posId"): st["counted_pos_ids"] = (st["counted_pos_ids"] + [str(h0["posId"])])[-500:]
                    pnl = float(h0.get("realizedPnl") or 0)
                    st["realized"][meta["plan"]] = round(st["realized"].get(meta["plan"], 0.0) + pnl, 4)
                    log({"action": "position_closed", "plan": meta["plan"], "inst": inst, "realized_pnl": pnl})
                    # S2.5: 盈利平仓清连砍计数;止损式大亏平仓同样进冷却,防立刻同向重开
                    if pnl > 0:
                        st.setdefault("hard_cut_history", {}).pop(inst, None)
                    else:
                        _pc = CFG["plans"][meta["plan"]]; _mar = float(meta.get("margin_est") or 0)
                        _line = min(_pc["hard_cut_usdt"], _mar * _pc["hard_cut_margin_pct"]) if _mar else _pc["hard_cut_usdt"]
                        if pnl <= -_line:
                            register_hard_cut(st, inst, meta["plan"], meta["side"], "stop_loss_close")
            except _SkipHist:
                pass  # S3.15 本轮跳过查历史,直接走估算兜底
            except Exception as e:
                log({"action": "realized_lookup_error", "inst": inst, "error": str(e)})
            if not locals().get("cand"):  # S3.10: 无平仓历史候选永不删跟踪(NEAR满30轮被删且未入账教训),继续估算+兜底
                _hl = max((hist or []), key=lambda h: int(h.get("uTime") or 0), default={})  # S3.14: 诊断无候选原因(历史为空/posId已计/uTime过滤)
                log({"action":"position_missing_keep_tracking","inst":inst,"missing_count":mc.get(inst,0),
                     "hist_len":len(hist or []),"hist_latest_utime":int(_hl.get("uTime") or 0),
                     "hist_latest_counted":str(_hl.get("posId") or "") in set(st.get("counted_pos_ids") or []),
                     "fallback_no_position":bool(meta.get("fallback_no_position"))})
                _m = meta
                try:
                    _t = http("GET", f"/api/v5/market/ticker?instId={inst}")
                    _backfill_missing_meta(inst, _m)
                    _px = float(_t[0]["last"]); _en = _entry_est(_m); _not = float(_m.get("notional") or 0)
                    if _en and _not:
                        _dir = 1 if _m["side"] == "long" else -1
                        _upl = _not * (_px - _en) / _en * _dir
                        _upl = _cap_est_upl(_m, _upl, _en, _dir)  # S3.16
                        _pc2 = CFG["plans"][_m["plan"]]; _mar2 = float(_m.get("margin_est") or 0)
                        _line2 = min(_pc2["hard_cut_usdt"], _mar2 * _pc2["hard_cut_margin_pct"]) if _mar2 else _pc2["hard_cut_usdt"]
                        log({"action":"missing_position_upl_est","inst":inst,"upl_est":round(_upl,2),"hard_line":round(_line2,2),"missing_count":mc.get(inst,0)})
                        if _tp_crossed(_m, _px, _en, _dir) and not _m.get("fallback_no_position"):  # S3.16: 穿TP兜底平仓锁利
                            close(inst, _m["side"], abs(float(_m.get("sz") or 0)))
                            log({"action":"missing_position_tp_close","inst":inst,"upl_est":round(_upl,2),"px":_px,"tp":_m.get("tp")})
                        elif _upl <= -_line2 and not _m.get("fallback_no_position"):  # S3.13: 同上
                            close(inst, _m["side"], abs(float(_m.get("sz") or 0)))
                            log({"action":"missing_position_fallback_close","inst":inst,"upl_est":round(_upl,2)})
                except Exception as e:
                    if "51169" in str(e):  # S3.13: 同上,keep_tracking下也不再每轮重试拒单
                        _m["fallback_no_position"] = True
                        log({"action":"missing_fallback_no_position","inst":inst,"error":str(e)[:150]})
                    else:
                        log({"action":"missing_fallback_error","inst":inst,"error":str(e)[:150]})
                if meta.get("fallback_no_position"):
                    # S3.17: 51169已证无仓,确认平仓删跟踪,估算入pending待历史核对
                    _est = None
                    try:
                        _t = http("GET", f"/api/v5/market/ticker?instId={inst}")
                        _px = float(_t[0]["last"]); _en = _entry_est(meta); _not = float(meta.get("notional") or 0)
                        if _en and _not:
                            _dir = 1 if meta["side"] == "long" else -1
                            _est = round(_cap_est_upl(meta, _not * (_px - _en) / _en * _dir, _en, _dir), 4)
                    except Exception:
                        pass
                    queue_pending_realized(st, inst, meta, est_pnl=_est)
                    log({"action": "missing_confirmed_closed_no_position", "inst": inst, "plan": meta["plan"], "est_pnl": _est, "missing_count": mc.get(inst, 0)})
                    st["cooldown_until"][inst] = time.time() + 600
                    mc.pop(inst, None); del st["positions"][inst]; st["peak_upl"].pop(inst, None); st.get("take_stage",{}).pop(inst,None); st.get("breakeven_done",{}).pop(inst,None); st.get("add_done",{}).pop(inst,None); st.get("pocket_done",{}).pop(inst,None)
                continue
            st["cooldown_until"][inst] = time.time() + 600  # S3.2缺失确认后冷却10分钟防叠仓重开
            mc.pop(inst, None); del st["positions"][inst]; st["peak_upl"].pop(inst, None); st.get("take_stage",{}).pop(inst,None); st.get("breakeven_done",{}).pop(inst,None); st.get("add_done",{}).pop(inst,None); st.get("pocket_done",{}).pop(inst,None)

    # S2.1急跌快速硬砍预检: 先把所有仓硬砍查完再做轮动/趋势等慢调用, 防FIL式单笔-61远超硬砍线
    for inst, meta in list(st["positions"].items()):
        p = live_by_inst.get(inst)
        if not p: continue
        pcfg = CFG["plans"][meta["plan"]]
        upl0 = float(p.get("upl") or 0); mar0 = float(p.get("margin") or meta.get("margin_est") or 0)
        line0 = min(pcfg["hard_cut_usdt"], mar0 * pcfg["hard_cut_margin_pct"]) if mar0 else pcfg["hard_cut_usdt"]
        if upl0 <= -line0:
            log({"action": "hard_cut_fast", "plan": meta["plan"], "inst": inst, "upl": upl0, "hard_line": round(line0,4), "margin": round(mar0,4), "dry_run": DRY})
            if not DRY:
                try: close(inst, meta["side"], abs(float(p["pos"])))
                except Exception as e: log({"action": "hard_cut_error", "inst": inst, "error": str(e)}); continue
                register_hard_cut(st, inst, meta["plan"], meta["side"], "hard_cut_fast")
                queue_pending_realized(st, inst, meta)
                del st["positions"][inst]; st["peak_upl"].pop(inst,None); st.get("take_stage",{}).pop(inst,None); st.get("breakeven_done",{}).pop(inst,None); live_by_inst.pop(inst, None)
    # S2.1同向急跌降敞口: 同计划>=3仓同向且合计浮亏超线(北25/南3), 先砍最亏2仓, 不等逐个硬砍
    for plan_name, crash_line in (("beitianmen", 25), ("nantianmen", 3)):
        rows=[]
        for inst, meta in list(st["positions"].items()):
            if meta["plan"]!=plan_name or inst not in live_by_inst: continue
            rows.append((float(live_by_inst[inst].get("upl") or 0), inst, meta))
        for side_name in ("long","short"):
            same=[r for r in rows if r[2]["side"]==side_name]
            if len(same)>=3 and sum(r[0] for r in same) <= -crash_line:
                for upl0, inst, meta in sorted(same)[:2]:
                    log({"action": "crash_de_risk_close", "plan": plan_name, "inst": inst, "side": side_name, "upl": upl0, "same_dir_upl": round(sum(r[0] for r in same),4), "dry_run": DRY})
                    if not DRY:
                        try: close(inst, meta["side"], abs(float(live_by_inst[inst]["pos"])))
                        except Exception as e: log({"action": "crash_de_risk_error", "inst": inst, "error": str(e)}); continue
                        register_hard_cut(st, inst, plan_name, meta["side"], "crash_de_risk_close")
                        queue_pending_realized(st, inst, meta)
                        del st["positions"][inst]; st["peak_upl"].pop(inst,None); st.get("take_stage",{}).pop(inst,None); st.get("breakeven_done",{}).pop(inst,None); live_by_inst.pop(inst, None)
                break
    # 1) 管理已有仓位：硬砍 / 高点回落30%分批收袋（只管本程序开的仓，分账明确）
    for inst, meta in list(st["positions"].items()):
        p = live_by_inst.get(inst)
        if not p:
            continue
        plan_cfg = CFG["plans"][meta["plan"]]
        upl = float(p.get("upl") or 0); margin = float(p.get("margin") or meta.get("margin_est") or 0)
        # S1.5硬砍最优先: 接管仓/普通仓一律先查, 触发立刻平并释放槽位同轮补仓
        hard_first = min(plan_cfg["hard_cut_usdt"], margin * plan_cfg["hard_cut_margin_pct"]) if margin else plan_cfg["hard_cut_usdt"]
        if upl <= -hard_first:
            log({"action": "hard_cut", "plan": meta["plan"], "inst": inst, "upl": upl,
                 "hard_line": round(hard_first,4), "margin": round(margin,4), "dry_run": DRY})
            if not DRY:
                try:
                    close(inst, meta["side"], abs(float(p["pos"])))
                except Exception as e:
                    log({"action": "hard_cut_error", "inst": inst, "error": str(e)}); continue
                # S2.5释放槽位补别的币;被砍币同方向冷却(南5/北15分钟)不立刻重开
                register_hard_cut(st, inst, meta["plan"], meta["side"], "hard_cut")
                queue_pending_realized(st, inst, meta)
                del st["positions"][inst]; st["peak_upl"].pop(inst,None)
                st.get("take_stage",{}).pop(inst,None); st.get("breakeven_done",{}).pop(inst,None)
                live_by_inst.pop(inst, None)
            continue
        # S2.0北弱仓轮动; S2.7南北强仓加仓(南用户授权,盈利强趋势加50%)
        if not DRY:
            age = _age_min(meta)
            if meta["plan"] == "beitianmen" and age >= 30 and margin and upl < margin * 0.02:
                stronger = None
                for coin in CFG["plans"]["beitianmen"]["coins"]:
                    ci = f"{coin}-USDT-SWAP"
                    if ci in live_by_inst or ci in st["positions"]:
                        continue
                    try:
                        cs = signal(ci)
                    except Exception:
                        continue
                    if abs(cs["score"]) >= 0.006 and (stronger is None or abs(cs["score"]) > abs(stronger["score"])):
                        stronger = cs
                if should_rotate(age, upl, margin, stronger is not None):
                    log({"action": "weak_rotate_close", "plan": "beitianmen", "inst": inst,
                         "age_min": round(age,1), "upl": round(upl,4), "margin": round(margin,4),
                         "stronger_inst": stronger["inst"], "stronger_score": round(stronger["score"],5)})
                    try:
                        close(inst, meta["side"], abs(float(p["pos"])))
                    except Exception as e:
                        log({"action": "weak_rotate_error", "inst": inst, "error": str(e)}); continue
                    queue_pending_realized(st, inst, meta)
                    del st["positions"][inst]; st["peak_upl"].pop(inst,None)
                    st.get("take_stage",{}).pop(inst,None); st.get("breakeven_done",{}).pop(inst,None)
                    live_by_inst.pop(inst, None)
                    continue  # 槽位释放, 同轮开仓环节补强信号
            tmode0, tmom0 = trend_mode(inst, meta["side"])
            add_cap = 200 if meta["plan"]=="beitianmen" else 60
            if should_add(upl, margin, tmode0, st.setdefault("add_done",{}).get(inst)) and margin * 1.5 <= add_cap:  # 加仓后单仓保证金北≤200/南≤60
                try:
                    sig0 = signal(inst); sig0["side"] = meta["side"]
                    add_margin = round(margin * 0.5, 4)
                    aplan = plan_open(sig0, add_margin, meta.get("leverage") or 35, meta["plan"])
                    if aplan:
                        set_leverage_with_fallback(inst, aplan["leverage"], meta["side"])
                        place_with_retry(aplan)
                        meta["margin_est"] = round(meta.get("margin_est", margin) + aplan["margin_est"], 4)
                        meta["notional"] = round(meta.get("notional", 0) + aplan["notional"], 4)
                        st["add_done"][inst] = True
                        st.setdefault("pocket_done",{}).pop(inst, None)
                        log({"action": "strong_add_50pct", "plan": meta["plan"], "inst": inst,
                             "upl": round(upl,4), "margin_before": round(margin,4),
                             "add_margin": aplan["margin_est"], "add_sz": aplan["sz"],
                             "trend_mode": tmode0, "trend_mom_5m": tmom0})
                except Exception as e:
                    log({"action": "strong_add_error", "inst": inst, "error": str(e)})
        prev_peak = float(st["peak_upl"].get(inst, upl))
        peak = st["peak_upl"][inst] = max(prev_peak, upl)
        if upl > prev_peak and upl >= plan_cfg["take_profit_min_usdt"]:
            log({"action": "peak_update", "plan": meta["plan"], "inst": inst,
                 "upl": round(upl,4), "peak": round(peak,4), "prev_peak": round(prev_peak,4)})
            # 创新高：移止损保本+（每仓只成功移一次，失败靠回落硬规则）
            if not DRY and not st.get("breakeven_done", {}).get(inst):
                if move_sl_to_breakeven(inst, meta, p):
                    st.setdefault("breakeven_done", {})[inst] = True
        side = meta["side"]; pos = abs(float(p["pos"]))
        hard = min(plan_cfg["hard_cut_usdt"], margin * plan_cfg["hard_cut_margin_pct"]) if margin else plan_cfg["hard_cut_usdt"]
        stage = int(st.setdefault("take_stage", {}).get(inst, 0))
        # S1.7灵活落袋: 强趋势放宽回落线让利润跑, 弱趋势收紧早落袋
        tmode, tmom = trend_mode(inst, side)
        if tmode=="strong": line1,line2,peak_min=0.6,0.4,max(plan_cfg["take_profit_min_usdt"],10 if meta["plan"]=="beitianmen" else plan_cfg["take_profit_min_usdt"])
        elif tmode=="weak": line1,line2,peak_min=0.8,0.6,plan_cfg["take_profit_min_usdt"]
        else: line1,line2,peak_min=0.7,0.5,plan_cfg["take_profit_min_usdt"]
        trigger = None
        # 浮盈达保证金15%先落1/4揣兜(每仓一次)
        if margin and upl>=margin*(0.10 if meta["plan"]=="nantianmen" else 0.12) and not st.setdefault("pocket_done",{}).get(inst):
            trigger=(0,0.25)
        elif peak >= peak_min and upl > 0:
            if stage == 0 and upl <= peak * line1:
                trigger = (1, line1)
            elif stage == 1 and upl <= peak * line2:
                trigger = (2, line2)
        if upl <= -hard:
            log({"action": "hard_cut", "plan": meta["plan"], "inst": inst, "upl": upl, "peak": peak, "dry_run": DRY})
            if not DRY:
                try:
                    close(inst, side, pos)
                    register_hard_cut(st, inst, meta["plan"], side, "hard_cut")
                    queue_pending_realized(st, inst, meta)
                    del st["positions"][inst]; st["peak_upl"].pop(inst,None)
                    st.get("take_stage",{}).pop(inst,None); st.get("breakeven_done",{}).pop(inst,None)
                    live_by_inst.pop(inst, None)
                except Exception as e:
                    log({"action": "hard_cut_error", "inst": inst, "error": str(e)})
        elif trigger:
            spec = instrument(inst); lot = float(spec["lotSz"]); min_sz = float(spec["minSz"])
            # stage1平当前1/3，stage2再平剩余1/2≈原仓1/3
            part = round_step(pos/4 if trigger[0]==0 else pos/3 if trigger[0]==1 else pos/2, lot)
            if part >= min_sz and pos - part >= min_sz:
                log({"action": "partial_take_profit", "plan": meta["plan"], "inst": inst,
                     "reason": ("pocket_quarter_12pct" if trigger[0]==0 else f"peak_drawdown_to_{int(trigger[1]*100)}pct_stage{trigger[0]}"), "trend_mode": tmode, "trend_mom_5m": tmom,
                     "upl": round(upl,4), "peak": round(peak,4),
                     "drawdown_pct": round(1 - upl/peak, 4) if peak else None,
                     "close_sz": part, "remaining_sz": round(pos-part,8),
                     "realized_pnl_est": round(upl*part/pos,4) if pos else None, "dry_run": DRY})
                if not DRY:
                    close(inst, side, part)
                st["take_stage"][inst] = trigger[0] if trigger[0] else stage
                if trigger[0]==0: st.setdefault("pocket_done",{})[inst]=True
                # 不重置peak：stage2仍以原峰值50%为线，防回落反复触发

    # 2) 开新仓：S1.8南主流/北小币, 两池不重叠
    occupied = set(live_by_inst) | set(st["positions"])
    for plan_name in ("beitianmen", "nantianmen"):
        pc = CFG["plans"][plan_name]
        upl_now = sum(float(live_by_inst[i].get("upl") or 0) for i, m in st["positions"].items()
                      if m["plan"] == plan_name and i in live_by_inst)
        equity_now = pc["initial"] + st["realized"].get(plan_name, 0.0) + upl_now
        if equity_now <= pc["fail_line"]:
            log({"action": "fail_line_hit", "plan": plan_name, "equity_est": round(equity_now, 2)})
            continue
        if equity_now >= pc["target"]:
            # S1.4达标保利润: 停开新仓, 只靠落袋/硬砍/止盈止损管理已有仓
            log({"action": "target_hit_stop_opening", "plan": plan_name, "equity_est": round(equity_now, 2), "target": pc["target"]})
            continue
        _deadline = datetime.datetime(2026, 12, 21, 22, 0)  # S2.9南北同截止今晚22点:北冲2000/南延续冲200
        if datetime.datetime.now() >= _deadline:
            log({"action": "sprint_deadline_passed_stop_opening", "plan": plan_name, "equity_est": round(equity_now, 2)})
            continue
        mine = [i for i, m in st["positions"].items() if m["plan"] == plan_name]
        slots = pc["max_positions"] - len(mine)
        if slots <= 0:
            continue
        used_margin = sum(st["positions"][i].get("margin_est", 0) for i in mine)
        # S1.4: 预算随权益走(北权益90%/南100%), 不再固定800/115; config显式budget仅作下限参考
        budget_total = max(pc["budget"], equity_now * pc.get("deploy_pct", 0.8)) if equity_now > pc["initial"] else equity_now * pc.get("deploy_pct", 0.8)
        budget_left = budget_total - used_margin
        if budget_left <= 0:
            continue
        cands = []
        for coin in pc["coins"]:
            inst = f"{coin}-USDT-SWAP"
            if inst in occupied or time.time() < st["cooldown_until"].get(inst, 0):
                continue
            try:
                cands.append(signal(inst))
            except Exception as e:
                log({"action": "signal_error", "inst": inst, "error": str(e)})
        _base_min = 0.0008 if (plan_name=="nantianmen" and datetime.datetime.now().hour>=20) else pc.get("min_score", 0)  # S3.0 20点发力期放宽门槛
        _eff_min, _choppy = effective_min_score(plan_name, [c["score"] for c in cands], _base_min)
        if plan_name == "nantianmen":
            # S2.6: 南冷却币多时放宽信号门槛补仓,防只剩2仓部署不足;北不放宽
            _cooled = south_cooled_count(st, pc)
            _relaxed = south_relaxed_min_score(_eff_min, _cooled)
            if _relaxed < _eff_min:
                log({"action": "south_cooldown_threshold_relax", "plan": plan_name,
                     "cooled_count": _cooled, "slots": slots, "positions": len(mine),
                     "min_score_before": _eff_min, "min_score_after": _relaxed,
                     "reason": "南冷却币多,放宽门槛补仓保部署"})
                _eff_min = _relaxed
        if _choppy:
            log({"action": "choppy_threshold_raise", "plan": plan_name,
                 "min_score_before": pc.get("min_score", 0), "min_score_after": _eff_min,
                 "max_abs_score": round(max((abs(c["score"]) for c in cands), default=0), 5),
                 "reason": "北全池无强信号=震荡市,弱信号不反复横跳"})
        cands = [c for c in cands if abs(c["score"]) >= _eff_min]
        # S2.5硬砍冷却/S2.6南5分钟北15分钟:同方向禁开,信号反转放行;连砍>=2次降仓50%(size_factor在下方过滤段叠加)
        _kept2 = []
        for c in cands:
            _rec = st.setdefault("hard_cut_history", {}).get(c["inst"])
            if hard_cut_blocked(_rec, c["side"]):
                log({"action": "hard_cut_cooldown_skip", "plan": plan_name, "inst": c["inst"],
                     "side": c["side"], "streak": _rec.get("streak"),
                     "cooldown_left_seconds": round(hard_cut_until(_rec) - time.time())})
                continue
            if _rec and time.time() < hard_cut_until(_rec) and c["side"] != _rec.get("blocked_side"):
                log({"action": "hard_cut_reversal_bypass", "plan": plan_name, "inst": c["inst"],
                     "side": c["side"], "blocked_side": _rec.get("blocked_side"), "streak": _rec.get("streak")})
            c["repeat_factor"] = repeat_hard_cut_factor(_rec)
            if c["repeat_factor"] < 1.0:
                log({"action": "repeat_hard_cut_halve", "plan": plan_name, "inst": c["inst"],
                     "streak": _rec.get("streak"), "size_factor": c["repeat_factor"]})
            _kept2.append(c)
        cands = _kept2
        if plan_name == "beitianmen":
            # S1.8北小币流动性过滤: 20h成交额>=500万USDT且ATR<=2%(避极端波动/薄盘), 不合格跳过不堵槽
            _kept = []
            for c in cands:
                if c.get("vol_quote_20h", 0) >= 5_000_000 and c.get("atr_pct", 0) <= 0.02:
                    _kept.append(c)
                else:
                    log({"action": "liquidity_skip", "plan": plan_name, "inst": c["inst"],
                         "vol_quote_20h": round(c.get("vol_quote_20h",0)), "atr_pct": round(c.get("atr_pct",0),5)})
            cands = _kept
        # S2.3灵活过滤: 死区/逆大周期降仓/资金费拥挤降仓, 不一刀切禁开
        _f=[]
        for c in cands:
            c["size_factor"]=c.get("repeat_factor",1.0)  # S2.5连砍降仓在此叠加逆趋势/资金费降仓
            if (c["side"]=="long") != (c.get("trend_1h",0)>=0) and abs(c.get("trend_1h",0))>0.002:
                c["size_factor"]*=0.5; log({"action":"counter_trend_halve","plan":plan_name,"inst":c["inst"],"trend_1h":round(c["trend_1h"],5)})
            f=c.get("funding",0)
            if (c["side"]=="long" and f>0.001) or (c["side"]=="short" and f<-0.001):
                log({"action":"funding_crowded_skip","plan":plan_name,"inst":c["inst"],"funding":f}); continue
            if (c["side"]=="long" and f>0.0005) or (c["side"]=="short" and f<-0.0005):
                c["size_factor"]*=0.5; log({"action":"funding_crowded_halve","plan":plan_name,"inst":c["inst"],"funding":f})
            _f.append(c)
        cands=_f
        cands.sort(key=lambda s: abs(s["score"]), reverse=True)
        chosen = cands[:slots]
        weights = WEIGHTS[len(mine):len(mine) + len(chosen)]
        # 同方向敞口 ≤75%(S1.4冲刺放宽, 硬砍/落袋不变)：整组先算方向占比，超限时压主导方向、补少数方向，
        # 总预算不变，避免逐笔贪心导致只开两仓、资金闲置。
        dir_w = {"long": 0.0, "short": 0.0}
        for i in mine:
            m = st["positions"][i]
            dir_w[m["side"]] += m.get("margin_est", 0) / budget_left if budget_left else 0
        for sig, w in zip(chosen, weights):
            dir_w[sig["side"]] += w
        total_w = sum(dir_w.values()) or 1
        scale = {"long": 1.0, "short": 1.0}
        for side in ("long", "short"):
            other = "short" if side == "long" else "long"
            if dir_w[side] / total_w > pc.get("same_dir_cap", 0.75) and dir_w[other] > 0:
                scale[side] = pc.get("same_dir_cap",0.75) * total_w / dir_w[side]
                scale[other] = (1-pc.get("same_dir_cap",0.75)) * total_w / dir_w[other]
            elif dir_w[side] / total_w > pc.get("same_dir_cap", 0.75) and dir_w[other] == 0:
                scale[side] = pc.get("same_dir_cap",0.75)  # 全同方向：只部署75%预算，留25%现金
        wsum = sum(w * scale[s["side"]] for s, w in zip(chosen, weights)) or 1
        margins = [budget_left * w * scale[s["side"]] / (wsum if dir_w["long"] and dir_w["short"] else sum(weights)) for s, w in zip(chosen, weights)]
        cap = pc.get("max_margin_per_position")
        if cap:  # 单仓保证金上限，超出部分分给未触顶的仓位
            for _ in range(len(margins)):
                excess = sum(max(0.0, m - cap) for m in margins)
                if excess <= 0:
                    break
                margins = [min(m, cap) for m in margins]
                room = [i for i, m in enumerate(margins) if m < cap]
                if not room:
                    break
                for i in room:
                    margins[i] += excess / len(room)
        # 逐槽开仓：某币失败冷却10分钟并换下一个候选补槽，不堵整轮（S1.1 修南天门只开一仓）
        queue = list(cands)
        slot = 0
        _now_ts = time.time(); _hist = [t for t in st.setdefault("open_history", {}).get(plan_name, []) if _now_ts - t < 3600]
        st["open_history"][plan_name] = _hist
        _cap_n = (12 if datetime.datetime.now().hour >= 20 else 8) if plan_name == "nantianmen" else 16
        if len(_hist) >= _cap_n:
            _strong = [c for c in queue if abs(c.get("score",0)) >= 0.02]
            log({"action": "open_rate_cap", "plan": plan_name, "opens_last_hour": len(_hist), "cap": _cap_n, "strong_bypass": len(_strong)})
            queue = _strong  # S3.5强信号保留机会,弱信号停开
        while slot < len(margins) and queue:
            sig = queue.pop(0); margin = margins[slot] * sig.get("size_factor",1.0)
            # S2.3风险预算: 单笔计划亏损 北<=权益2.5% 南<=3%(模拟冲刺), 保证金=风险/(止损%*杠杆)封顶
            _lev=pc.get("strong_leverage",pc["leverage"]) if abs(sig["score"])>=pc.get("strong_score",9) else pc["leverage"]
            _sl=min(max(sig["atr_pct"]*1.0,0.0035),0.7/_lev)
            _power = plan_name=="nantianmen" and datetime.datetime.now().hour>=20
            _risk=equity_now*(0.025 if plan_name=="beitianmen" else 0.05 if _power else 0.04)  # S2.4南4%北2.5%不变  # 模拟冲刺版; 实盘收紧到1.5%/2%
            _cap=_risk/(_sl*_lev) if _sl and _lev else margin
            if margin>_cap:
                log({"action":"risk_budget_cap","plan":plan_name,"inst":sig["inst"],"margin_before":round(margin,2),"margin_after":round(_cap,2),"risk_budget":round(_risk,2)})
                margin=_cap
            if sig["inst"] in occupied:
                continue
            _last_open = st.setdefault("last_open_ts", {}).get(plan_name + ":" + sig["inst"], 0)
            if time.time() - _last_open < 120:
                log({"action":"open_same_coin_cooldown","plan":plan_name,"inst":sig["inst"],"left_seconds":int(120-(time.time()-_last_open))}); continue
            # S3.7开仓前复查该币实际持仓,防全量接口漏报叠仓;查不到宁可不开
            if not DRY:
                try:
                    _chk = http("GET", f"/api/v5/account/positions?instType=SWAP&instId={sig['inst']}", private=True)
                    if any(float(r.get("pos") or 0) != 0 for r in (_chk or [])):
                        log({"action":"open_skip_actual_position_exists","plan":plan_name,"inst":sig["inst"]}); continue
                except Exception as e:
                    log({"action":"open_skip_position_check_failed","plan":plan_name,"inst":sig["inst"],"error":str(e)[:150]}); continue
            try:
                lev = pc.get("strong_leverage", pc["leverage"]) if abs(sig["score"]) >= pc.get("strong_score", 9) else pc["leverage"]
                plan = plan_open(sig, margin, lev, plan_name)
                if not plan:
                    st["cooldown_until"][sig["inst"]] = time.time() + 60
                    log({"action": "open_skip_too_small", "plan": plan_name, "inst": sig["inst"]})
                    continue
                log({"action": "open_dry_run" if DRY else "open", "plan": plan_name, **plan})
                if not DRY:
                    actual_lev = set_leverage_with_fallback(plan["inst"], plan["leverage"], plan["side"])
                    if actual_lev != plan["leverage"]:
                        plan = plan_open(sig, margin, actual_lev, plan_name) or plan
                        log({"action": "open_recalc", "plan": plan_name, **plan})
                    result = place_with_retry(plan)
                    log({"action": "open_result", "plan": plan_name, "inst": plan["inst"], "result": result})
                    st["positions"][plan["inst"]] = {"plan": plan_name, "side": plan["side"],
                                                      "margin_est": plan["margin_est"], "notional": plan["notional"],
                                                      "leverage": plan["leverage"], "tp": plan["tp"], "sl": plan["sl"],
                                                      "price": plan["price"], "entry": plan["price"], "sz": plan["sz"],
                                                      "opened_at": datetime.datetime.now().isoformat(timespec="seconds")}  # S3.10: 存开仓价/张数,漏报兜底才算得出
                if not DRY: st["open_history"][plan_name].append(time.time()); st.setdefault("last_open_ts",{})[plan_name+":"+plan["inst"]]=time.time()
                occupied.add(plan["inst"]); mine.append(plan["inst"]); slot += 1
            except Exception as e:
                st["cooldown_until"][sig["inst"]] = time.time() + 60
                log({"action": "open_failed_cooldown", "plan": plan_name, "inst": sig["inst"],
                     "cooldown_seconds": 60, "error": str(e)})
                continue
    save_state(st)
    write_snapshot(st, positions() if not DRY else live)
    log({"action": "scan_done", "dry_run": DRY, "live_positions": len(live),
         "tracked": list(st["positions"])})

def check_update():
    """自动更新：config 填 update_url（https 版本文件 JSON）才启用。
    版本文件格式 {"version":"S1.2","trader_url":"https://.../trader.py"}。
    有新版：下载→语法/标识校验→备份旧版→替换→重启；config.json 不动；失败回滚。"""
    url = str(CFG.get("update_url") or "").strip()
    if not url:
        return
    if not url.startswith("https://"):
        log({"action": "update_skip", "reason": "update_url 必须是 https"})
        return
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 okx-trader-s3.9"})
        with urllib.request.urlopen(req, timeout=15) as resp:
            meta = json.load(resp)
        new_ver, trader_url = str(meta.get("version") or ""), str(meta.get("trader_url") or "")
        if not new_ver or new_ver == VERSION or not trader_url.startswith("https://"):
            return
        req = urllib.request.Request(trader_url, headers={"User-Agent": "Mozilla/5.0 okx-trader-s3.9"})
        with urllib.request.urlopen(req, timeout=30) as resp:
            code = resp.read().decode("utf-8")
        if "南北天门" not in code or "x-simulated-trading" not in code:
            raise RuntimeError("新版校验失败：缺少程序标识/模拟盘标识，拒绝替换")
        compile(code, "trader.py", "exec")  # 语法校验
        self_path = os.path.abspath(__file__)
        backup = self_path + ".bak-" + VERSION + "-" + datetime.datetime.now().strftime("%Y%m%d%H%M%S")
        shutil.copy2(self_path, backup)
        try:
            with open(self_path, "w", encoding="utf-8") as f:
                f.write(code)
        except Exception:
            shutil.copy2(backup, self_path)  # 回滚
            raise
        log({"action": "update_applied_restart", "from": VERSION, "to": new_ver, "backup": os.path.basename(backup)})
        os.execv(sys.executable, [sys.executable, self_path] + sys.argv[1:])
    except Exception as e:
        log({"action": "update_error", "error": str(e)})

if __name__ == "__main__":
    print(f"南北天门 {VERSION} 启动 simulated=True dry_run={DRY} keys_filled={KEYS_OK} auto_update={bool(CFG.get('update_url'))}")
    if DRY:
        print("当前是演练模式：只打印拟开仓，不会下单。确认后把 config.json 的 dry_run 改为 false 再启动。")
    once = "--once" in sys.argv
    last_update_check = 0.0
    while True:
        if time.time() - last_update_check >= int(CFG.get("update_check_seconds", 60)):
            last_update_check = time.time()
            check_update()
        try:
            scan_once()
        except Exception as e:
            log({"action": "error", "error": str(e)})
        if once:
            break
        time.sleep(int(CFG.get("scan_seconds", 20)))
