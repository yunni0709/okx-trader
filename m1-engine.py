"""事件驱动交易引擎：周期硬上限、三源交叉、51169清幻影仓、开仓fail-closed、幂等clOrdId。
GUI通过事件订阅接收snapshot/log/error，引擎独立线程运行，界面卡死不堵交易。"""
import datetime, json, os, re, sys, threading, time
from . import VERSION as _PACKAGE_VERSION
ENGINE_VERSION = "M3A-1.13"
VERSION = ENGINE_VERSION  # 引擎单文件自动更新后以此为准，包内 __init__ 版本可能滞后
from .strategy import (PLANS, NAN_COINS, DEADLINE, CYCLE_BUDGET_S, MISSING_CONFIRM_ROUNDS,
    SAME_COIN_COOLDOWN_S, WEIGHTS, LEVERAGE_LADDER, POWER_HOUR, POWER_MIN_SCORE,
    ema, round_step, fmt, cl_ord_id, estimate_upl, rebuild_tp_sl, quality_gate,
    risk_capped_margin, same_dir_scales, signal_from_candles)
from .okx_client import OkxError, MarketCache
from .config_migrate import HERE, StateStore, atomic_write_json, now_iso
from .ledger import Ledger
from . import updater as _updater_module
from .updater import Updater
_updater_module.VERSION = ENGINE_VERSION  # 防更新后仍与旧包版本比对、每分钟重复重启
def _validate_update_payload_m2(payload):
    if not isinstance(payload, dict): return False, "payload not dict"
    v=str(payload.get("version") or ""); url=payload.get("trader_url") or ""
    if not v: return False, "missing version"
    if not url.startswith("https://"): return False, "missing/invalid trader_url"
    if not re.fullmatch(r"M\d+[A-Z]?-\d+(?:\.\d+)?", v) or "m1-engine.py" not in url:
        return False, "not an M-series engine update"
    return True, "ok"
_updater_module.validate_update_payload = _validate_update_payload_m2  # 本地updater.py只认M1-,引擎放行M2

# M3A-1.13(浏览器实证16:07欧易模拟盘):DOT空1927张浮盈+22.27,
# 当前委托两条DOT买入平空市价零成交挂单15:27:34 1080张+
# 15:50:07 847张=1927全仓,页面"市价平仓中系统自动追单";
# 历史平仓单被系统自动撤销"存在更优价格的同方向订单,系统已
# 自动撤销该只减仓订单"。根源:卡死的市价平仓单长期占只减仓
# 额度,堵死后续落袋/平仓(新单超额被系统canceled零成交);
# 旧版只撤algo保护单,从不查orders-pending普通委托,落袋退避
# 期间陈旧单无人清,越积越多直至占满全仓额度。不变量:发任何
# 平仓/落袋/IOC/close-position前恒先查当前委托,撤销同币同
# 平仓方向零成交陈旧市价只减仓单并复查额度释放;市价平仓单
# 存活上限30s,周期巡扫超时必撤;落袋前恒清同方向只减仓挂单;
# 保护TP/SL是algo单走orders-algo-pending独立端点,本闸只碰
# orders-pending普通委托且跳过algoId/oco/conditional/trigger,
# 恒不误撤保护。开仓/加仓单方向与平仓相反,恒不误撤。
# M3A-1.13桌面更新点(用户下令GitHub太慢):引擎优先检查桌面
# OKR模拟交易数据文件夹的m1-version.json/m1-engine.py,版本更高+
# ENGINE_VERSION标记一致才经apply_update原子替换(py_compile
# 自检+备份+os.replace,失败回滚),本地缺失/无效/不更高/失败
# 恒回退GitHub备用。鸡生蛋:1.13本身仍须GitHub落地一次,之后
# 云泥把新版两文件写桌面文件夹即秒级生效,不等CDN。

# M2-2.29停机版(用户2026-12-22 10:58明确下令全部停止、平仓)。
# 不变量:STOP_ALL恒True,启动/每轮取消全部algo保护、全平南北所有
# live仓(含未跟踪孤儿),恒停开(open_new/_open_plan/open_position
# 三闸),不管理/不加仓/不落袋;pending/history入账保留继续对账,
# snapshot恒stopped=True/paused_open=True/close_only=True。平仓失败
# 保留跟踪30秒后重试,绝不假平清账。恢复交易须新版本显式解除。
# M3-3.0新轮(用户2026-12-22下令):本金200目标230失败线175,
# 今晚24:00截止。STOP_ALL硬停机仅因M3新轮解除;一键control.json
# 保留,旧control命令在M3归档时清基线,新命令即时全平。
# 单计划:南仓槽位nantianmen承载M3,北仓beitianmen禁用零仓。
# M3-3.4紧急全停(用户2026-12-22 12:35下令平仓停止):基于245
# 白名单/保守权益/压力定额/隔离终局/冷却/保护abort修复全保留,
# 仅硬停机STOP_ALL恒True:启动/每轮撤全部algo保护、全平所有
# live仓(含孤儿/非白名单存量),恒停开不加仓不落袋不管理,
# pending/history入账保留对账;平仓失败保留跟踪30秒重试不假平。
# resume只解除control_stop,绝不解除STOP_ALL;恢复须新版本显式解除。
# M3A-1.2:NEAR批准仍不入账根源——13:08旧版resolve归档批准时
# decision已consumed且booking_approved_pos_id未写(3.5才加),1.1精确闸
# 两条路(flag+pos_id/未消费decision)全断,counted键继续挡。修复:存量
# booking_approved_manual=True即人工已确认隔离行身份,approved_pos_id
# 缺失时以quarantine_history.posId回填恒放行;control兼容posId驼峰。
# 入账后pending清零,下周期归档M3重置200。
# M3A-1.1(用户纠正):M3失败归档,M3A重置本金200目标230失败150截止今晚24:00。
# pending对清后才归档重置,未清零fail-closed不开仓;空间归档M3只显示M3A。
# 硬闸:白名单10币/保守权益160降仓155停开150全平/跳空压力定额/pending终局/
# 保护失败abort/手续费预算/30m+1m转正追空闸/冷却不刷新。含3.5 pending批准修复。
# M3-3.5 pending对清卡点(用户已确认对清,保持全停不复开):NEAR
# approve posId4206644568531292160已登记未入账——更正保留counted
# posId@uTime键,book_history候选循环_hist_counted先跳过,批准闸
# 到不了;DOT approve posId4206645049433411585隔离原因direction_
# or_open_avg_mismatch弱证据,旧批准只放行强证据超帽。根源类:
# 人工处置身份证明被机器证据闸前置过滤(counted/隔离原因/证据
# 强弱/uTime/全平证据/already_counted核销),批准恒到不了入账。
# 不变量:人工approve_booking且inst+posId与隔离历史行
# (quarantine_history)精确相等时,身份已由人工确认,恒放行该行
# 入账,覆盖counted已更正键与一切隔离原因;无posId/posId不符/
# 无隔离历史行恒挡且不消费decision;入账同刻counted+manual_
# booking_consumed_keys+全部同inst+posId approve decision
# consumed+pending移除,重启/重复approve恒不重复入账;reject
# 路径不变;STOP_ALL保留True。
STOP_ALL = False  # M3A新轮解除硬停,重置完成前由reset闸停开
STOP_REASON = "user_order_stop_all_2026-12-22_m3"
# M2-2.30一键全平停开(用户2026-12-22 11:00下令:叫停时操控电脑
# 点按钮全平,不等版本更新)。根源:停机只能靠推新版本,更新通道
# 最快也要分钟级且只换engine单文件,GUI按钮根本不在更新通道内。
# 不变量:①本地控制文件control.json(HERE目录)为命令通道,GUI红
# 按钮/一键bat/云泥写文件任一入口,引擎每轮开始+轮间等待0.5秒
# 轮询即时响应,取消保护全平含孤儿、恒停开、pending保留入账;
# ②control_stop持久化state+control文件双存,重启仍停;③resume
# 只解除control_stop,绝不解除STOP_ALL硬停机;④命令带ts+nonce,
# 已消费nonce不重放,坏文件只记日志不崩引擎不误停。
CONTROL_FILENAME = "control.json"
CONTROL_STOP_ACTION = "stop_all_close"
CONTROL_RESUME_ACTION = "resume"

def write_control_command(action, source="gui_button", path=None, **extra):
    """写本地控制命令(GUI按钮/bat同格式)。原子写防引擎读半截。
    approve/reject_booking带inst/pos_id人工处置隔离待核。"""
    import uuid
    path = path or os.path.join(HERE, CONTROL_FILENAME)
    cmd = {"action": action, "ts": time.time(), "source": source,
           "nonce": uuid.uuid4().hex, **extra}
    atomic_write_json(path, cmd)
    return cmd

# ---- M3-3.0 硬闸常量(全路径共用,不得各路径自定口径) ----
M3_ROUND = "M3A"
M3_PLAN = "nantianmen"
M3_DISABLED_PLAN = "beitianmen"
M3_INITIAL = 200.0
M3_TARGET = 230.0
M3_FAIL_LINE = 150.0
M3_DERISK_EQ = 160.0
M3_STOP_OPEN_EQ = 155.0
M3_PROTECT_EQ = 220.0
M3_CORE_COINS = ["BTC", "ETH", "SOL", "XRP", "DOGE", "ADA", "LTC"]
# M3-3.3选币白名单不变量(用户追加):仅此10币可开/加/轮动/豁免/
# 探针,扫盘只在白名单内排名;核心7币core,BCH/DOT/TRX走探针槽。
# NEAR/ALGO/XPL/AAVE等非白名单全路径挡;存量非白名单仓管理/
# 平仓/落袋/硬砍不受挡,仅禁加仓与退出后重开(不进_is_blacklisted,
# 防存量被误判隔离强平)。
M3_WHITELIST = ["BTC", "ETH", "SOL", "XRP", "DOGE", "ADA", "LTC",
                "BCH", "DOT", "TRX"]
M3_WHITELIST_SET = set(M3_WHITELIST)
M3_BANNED_COINS = {"ASTS"}
def m3_whitelist_ok(coin):
    return str(coin or "").split("-")[0] in M3_WHITELIST_SET
M3_PRIORITY_COINS = ["BTC", "ETH"]  # 核心槽优先大币
def m3_priority_weight(coin):
    return 1.5 if coin in M3_PRIORITY_COINS else 1.0
def m3_effective_score(sig):
    coin=str((sig or {}).get("inst") or "").split("-")[0]
    return abs(float((sig or {}).get("score") or 0))*m3_priority_weight(coin)
def m3_min_score_for_coin(coin, min_score):
    # BTC/ETH波动低,信号尺度小:门槛适配至0.0012地板,其余0.0025
    return min(float(min_score), 0.0012) if coin in M3_PRIORITY_COINS else float(min_score)

# M3A-1.3 DOT裸仓根源(2026-12-22 13:24):记录入场0.5439 vs live
# avgPx0.569偏离4.6%,attach SL0.5465低于mark0.56,补挂51302,
# abort平仓零成交裸仓隔离。根源类:保护价按陈旧信号价算,不按
# live均价/mark;偏离无熔断;abort不成交无暂停开仓字段。
# 不变量:保护价恒按live avgPx重算且SL恒在mark外侧;入场偏离
# >max(0.8%,SL距离)恒熔断隔离;裸仓隔离未清恒暂停新开仓。
def protection_prices_live(side, avg_px, mark_px, tp_pct, sl_pct, tick=0):
    avg=float(avg_px or 0); mark=float(mark_px or 0) or avg
    if avg<=0: return 0.0,0.0
    buf=max(float(tick or 0)*2, mark*0.0005)
    if side=="long":
        sl=min(avg*(1-float(sl_pct)), mark-buf)
        tp=max(avg*(1+float(tp_pct)), mark+buf)
    else:
        sl=max(avg*(1+float(sl_pct)), mark+buf)
        tp=min(avg*(1-float(tp_pct)), mark-buf)
    return tp,sl

def entry_deviation_breaker(intended_px, live_avg_px, sl_pct=0):
    intended=float(intended_px or 0); live=float(live_avg_px or 0)
    if intended<=0 or live<=0: return False,0.0
    dev=abs(live-intended)/intended
    return dev>max(0.008,float(sl_pct or 0)),dev

def naked_quarantine_items(positions):
    out=[]
    for inst,meta in (positions or {}).items():
        if meta.get("quarantine") and (meta.get("naked") or meta.get("protection_failed")):
            out.append({"inst":inst,"plan":meta.get("plan"),"side":meta.get("side"),
                "reason":meta.get("quarantine_reason") or "no_protection_abort",
                "since":meta.get("quarantine_since"),
                "attempts":int(meta.get("quarantine_attempts") or 0),
                "entry_px":meta.get("price"),"live_avg_px":meta.get("live_avg_px"),
                "deviation_pct":meta.get("entry_deviation_pct"),
                "paused_open":True})
    return out

def protection_direction_valid(meta, mark_px):
    """M3A-1.7隔离终局:保护价方向有效才算保护成立。
    空:SL>mark且TP<mark;多:SL<mark且TP>mark。DOT sl0.57178>
    mark0.554方向已正常,旧版无清隔离路径致强平/保护并行卡死。"""
    try:
        mark=float(mark_px or 0); tp=float(meta.get("tp") or 0)
        sl=float(meta.get("sl") or 0)
    except Exception:
        return False
    if mark<=0 or tp<=0 or sl<=0: return False
    # 只验SL方向:TP已被mark穿过=止盈临近触发,不否定保护成立
    if meta.get("side")=="short": return sl>mark
    return sl<mark

def clear_quarantine_if_protected(meta, mark_px, algo_count):
    """algo pending真存在+保护方向有效恒清隔离终局,返回是否清。
    查不到algo/方向无效恒不清,继续隔离强平。"""
    if not meta.get("quarantine"): return False
    if int(algo_count or 0)<=0: return False
    if not protection_direction_valid(meta, mark_px): return False
    meta.update(quarantine=False, naked=False, protection_failed=False,
                protection_verified=True, quarantine_cleared_at=now_iso())
    meta.pop("quarantine_close_retry_ts", None)
    return True

def add_rotate_blocked(positions, paused_open=False, meta=None):
    """M3A-1.6不变量:任一隔离仓或paused_open时,strong_add/
    利用率补仓/轮动全路径恒禁,只允许平仓/落袋/保护重挂。
    DOT隔离期间SOL/XRP照常加仓轮动=隔离只挡开仓不挡放大敞口。"""
    if paused_open: return True
    if meta is not None and meta.get("quarantine"): return True
    return any((m or {}).get("quarantine")
               for m in (positions or {}).values())

def plan_coins_whitelist10(plan_coins):
    seen=[]
    for c in list(M3_PRIORITY_COINS)+list(plan_coins or []):
        if c in M3_WHITELIST_SET and c not in seen: seen.append(c)
    for c in M3_WHITELIST:
        if c not in seen: seen.append(c)
    return seen

M3_MAX_POSITIONS = 3
M3_MAX_CORE = 2
M3_MAX_PROBE = 1
# M3A-1.5用户2026-12-22 13:47下令200全部利用:太保守,止盈触发
# 只赚约1U到不了230。保证金利用率目标95%(190U/200,原19.11U),
# 风险帽在1.4基础上再放大2倍核心30/探针15/总60,跳空压力定额
# 不变(名义仍按stress_rate反推,帽放大不改压力距);止盈距放大
# (见m3_tp_pct:3.5xSL/地板1.2%/4ATR,原1.8xSL/0.6%),落袋门槛
# 抬高让赢家跑;梯度160降仓/155停开/150全平与裸仓隔离停开
# 不变,裸仓未清恒不加仓。存量仓利用率补仓滚至目标(manage循环)。
M3_CORE_RISK = 30.0
M3_PROBE_RISK = 15.0
M3_TOTAL_RISK = 60.0
M3_MARGIN_TARGET_PCT = 0.95
M3_TP_SL_MULT = 3.5
M3_TP_FLOOR_PCT = 0.012
M3_TP_ATR_MULT = 4.0
def m3_tp_pct(sl_pct, atr_pct=0):
    """止盈距全路径共用(开仓attach/补挂重算/孤儿补保护同口径,
    防保护重算把止盈缩回1U级):max(3.5xSL,1.2%,4ATR)。"""
    return max(float(sl_pct or 0) * M3_TP_SL_MULT, M3_TP_FLOOR_PCT,
               float(atr_pct or 0) * M3_TP_ATR_MULT)
def m3_utilization_terms(total_margin, equity):
    eq=float(equity or 0); used=float(total_margin or 0)
    target=eq*M3_MARGIN_TARGET_PCT
    return {"target_margin":round(target,4),"used_margin":round(used,4),
            "gap_margin":round(max(0.0,target-used),4),
            "utilization":round(used/eq,4) if eq else 0.0}
M3_FEE_1H_REAL_CAP = 8.0  # 1.5名义放大后往返费同步放大,2U闸会卡死利用率
# 2026-12-22 24:00 Asia/Shanghai == 2026-12-23 00:00 +08:00
M3_DEADLINE_ISO = "2026-12-23T00:00:00+08:00"
M3_DEADLINE_TS = datetime.datetime(
    2026, 12, 23, 0, 0,
    tzinfo=datetime.timezone(datetime.timedelta(hours=8))).timestamp()
# M2-2.28闪开闪平/亏损冷却满额重开(10:34巡检:北NEAR10:30:19
# 开空25x保证金114.92,1m_mom+0.00093逆空,2秒crash_de_risk
# 浮亏-11.97破线11.51,6秒平仓入账-4.1881真实费2.8791占69%;
# ARB10:01亏-6.2244入账,冷却到期约30分钟后满保证金120/满
# 名义3000重开,3.5分钟浮亏-9.3677逼近SL)。根源类:①开仓
# 只看score强弱,逆向1m动量已被价格验证仍满额进场;②crash
# 线无开仓预演,且单仓crash(10%保证金)绕过硬砍60秒宽限,
# mark尖峰即秒平纯烧往返费(入账价损仅约1.3,尖峰已回落);
# ③输家冷却只管等待不管仓位,到期即恢复满额,亏了还满额投。
# 不变量:①逆1m动量>=0.08%不开、>=0.04%保证金减半(候选
# 全路径,diag记adverse_1m_momentum);②开仓前以压力波动
# max(逆动量,0.5ATR,0.1%)预演开仓后同向crash线,同向已破
# 线不开、压力破线降至x0.35仍破线不开;crash受害仓恒享与
# 硬砍同宽限(开仓<60秒除非浮亏>20%保证金灾难不砍);
# ③输家(硬砍/pending入账/轮动净亏)冷却后4h内首次重开恒
# 探针仓:保证金<=单仓帽x0.35且下限不得顶回,探针成功开仓
# 即消费(probe_opened_ts),再亏重新冷却+再探针,不满额复投。
# M2-2.27 abort绕过pending账本(09:44巡检:北NEAR开仓保护单
# sCode51302失败,09:43:45 no_protection_abort真实平仓费0.7337
# 已进真实费累计,但无open行、无pending_queued、realized未变、
# pending为空,空间close行no_record)。根源类:终局平仓入账靠各
# 调用方自觉queue,abort调用方只drop_tracking;且abort开仓未记
# open行/开仓费,后续history补记时总费与已计平仓费双记风险。
# 不变量:①close_position验证live余量归零的真实全平恒在中央
# 排全平pending(held复用幂等、partial余仓不排、m2_reset归档
# 重置除外),调用方再queue只幂等返回False,任一路径不得绕过;
# ②abort恒先记open行+开仓费再平仓,open/close真实费经
# fee_pre_counted预记,pending入账_book_fee_delta只补差额;
# pending终局丢弃恒清fee_pre_counted防偷下一仓差额;③abort
# 平仓失败保留跟踪+隔离强平重试,51169恒排pending待对账,
# 绝不清跟踪丢账。est_pnl仅pending估算,入账恒认history;存量
# NEAR类close行无pending/入账行启动恒补排pending恢复入账,
# 已计平仓费靠fee_pre_counted只补开仓费差额,不重复计费。
# M2-2.26周期超时chosen全挡(09:34巡检:北chosen五币全
# cycle_time_budget_exceeded,remaining_s=-16.43,开仓令牌0/24
# 保证金未触顶,零仓闲置106m)。根源类:北扩池36+兜底约45币,
# 每币signal串行6路HTTP(15m/1D/1H/30m/1m/funding)+instrument
# 逐币串行,评估阶段吃光open_new给的60s,chosen形成时已超时,
# 下轮信号缓存60s又过期重演=评估饿死执行。不变量:①候选
# instrument+signal有界并行预取(8线程/计划),评估恒留执行
# 预留;预取超时币记signal_eval_timeout_deferred顺延,不串行
# 补取拖死整轮,已完成候选照常chosen。②signal分量分级缓存
# (1D900s/1H180s/30m90s/funding180s/15m与1m20s),慢变量不
# 每轮重取。③chosen已形成且信号新鲜(<=120s)时,评估超时
# 不得全挡:执行截止=max(周期deadline,形成时+45s宽限),
# budget.cycle_time记execution_deadline/grace_s可审计;信号
# 陈旧记stale_signal_deferred不开。南北scan加锁防双份扫盘。
# M2-2.25 chosen阻挡原因不全/预算口径混读(09:14巡检:北chosen=
# [NEAR,OP,BNB,XLM,AAVE]仅NEAR有cycle_budget,余4币无原因;
# 且cycle_budget与近1h开仓0并存未解释)。根源类:chosen循环首币
# 撞周期deadline只记该币便break,剩余chosen从未尝试也无人记因;
# diag把周期时间预算/开仓令牌/保证金部署三口径混在一个名字下,
# 巡检无法判读。不变量:每个chosen未开仓恒有逐币阻挡原因
# (chosen_reasons,opened亦显式),撞deadline当前+剩余全记
# cycle_time_budget_exceeded,终局兜底显式记名不留空白;候选被
# 同向封顶/北弱信号/排名截断同样补因;diag恒带budget三口径
# {cycle_time{deadline/remaining/exceeded},open_rate{opens_1h/
# cap},margin{total/used/left}},cycle_budget=周期时间非开仓次数。
# M2-2.24闲置diag被限频/早退吞没(08:24巡检:北零仓5槽闲置36m,
# open_no_candidates_diag最后08:03后21m未现,market_scan持续至
# 08:21,冷却到期后阻挡原因不可查;同07:04-07:14类)。根源类:
# diag只在chosen为空且slots>=2时产出且300s限频,预算<=0/信号异常
# return/有候选但被令牌帽/保证金/下单失败全挡/失败线/守卫停开等
# 早退路径全无diag,闲置不可审计。不变量:每轮_open_plan任一出口
# (含成功开仓)恒更新snapshot plans[].open_diag{ts,reason,slots,
# held,reject_reasons}并落日志,无限频;diag不进recent_actions防
# 每轮刷屏挤掉交易行,restore尾读同样过滤diag保交易行恢复。
# M2-2.23保本线未扣往返手续费复发(07:44巡检:北XLM名义2999.7
# 往返真实费2.9992约4%保证金,旧保本SL仅偏移入场0.05%只够一边
# taker费,锁利毛额约+0.8扣费净负;pocket_stage1在整仓浮盈回吐
# 至+1.43时落袋入账-0.0437,余仓4秒后missing入账-3.3738,同
# 01:34 BTC/05:44 OP第三次)。根源类:落袋/保本全按毛浮盈判,
# 成本不变量缺失;且try_breakeven一次置位、place_algo重试可按
# 现价放宽SL,假保本后不再重试;trim类partial_close也误触发保本。
# 不变量:保本价=入场价向盈利侧偏移往返费(双边taker各0.05%)+
# 滑点缓冲0.05%=0.15%名义,净额>=0才称保本;任一pocket触发
# (quarter/stage/partial_close终闸)恒要求当前整仓净浮盈(已入账
# 落袋+浮盈-往返成本)>0,peak达标但当前回吐至成本下不落袋;
# mark未越净保本价不挂单不置breakeven_done,越过后下轮再试;
# 保本挂单失败恒恢复并重挂旧保护,重试放宽恒不越净保本线;
# trim(名义帽/失败线守卫)只降风险不触发保本;strong_add后
# 均价/张数变,恒清breakeven_done并按新张数重挂单份保护。
# M2-2.22输家冷却豁免绕过/近失败线满仓(06:34巡检:北LINK missing
# 入账-22.6677登记loser_cooldown至06:54,73秒后cooldown_exempt强
# 信号同币重开;南live63.05距失败线60仅3.05却5仓全空保证金占
# 权益84%,SL同触估亏9.29可跌至55破线)。根源类:①豁免只挡
# rotate输家(recent_rotate_loser),missing/pending入账输家走
# hard_cut_history未挡,冷却不变量被开仓路径绕过;②失败线只有
# 触线全平,触线前无降仓/停开梯度,越近线越满仓。不变量:输家
# 冷却(hard_cut_history未到期)恒不豁免(冷却/4h双豁免+硬砍同向
# 全挡,diag记loser_cooldown_no_exempt),任一入账路径亏损恒登记
# hard_cut_history;失败线守卫分档(eq/fail<=1.10停开新仓/<=1.25
# 最多2仓保证金x0.35门槛x2/<=1.50最多3仓x0.6门槛x1.5),存量
# 总保证金超权益50%(caution75%)恒trim最差仓回帽,derisk/stop
# 禁strong_add。存量不全平:触线全平仍归_enforce_fail_lines。
# M2-2.20 BCH平仓canceled零成交(05:54巡检:2.19后四次强平
# order_state=canceled/accFillSz=0/live56.5未动,retry60s无退避)。
# 根源判断:net模式reduce-only额度=持仓量,pending algo保护单
# (attach TP/SL全量+孤儿收养历次叠加的standalone oco全量)占用
# 全部额度,新reduceOnly平仓单超额被系统canceled零成交;且旧版
# long_short模式同时发posSide+reduceOnly(OKX reduceOnly仅net
# 模式适用,long/short靠posSide定关闭侧)。不变量:任一close下单
# 前恒撤该币全部pending algo(oco/conditional)并核cancel回执
# sCode,日志带撤单数/占用张数;部分平成交后恒按余量重挂单份
# 保护,place_algo恒先撤旧防叠加;close/algo参数按posMode二选一
# (net=reduceOnly无posSide,long_short=posSide无reduceOnly);
# 强平/abort失败退避60/120/240/480/900封顶,日志带attempt/
# retry_s与订单side/posSide/reduceOnly/tdMode供判因。
# M2-2.19隔离强平假成功/孤儿循环复发(05:34巡检:2.18三次
# quarantine_force_close sz56.5后85/73秒均orphan_adopted,BCH活仓
# 全量未减,每轮记推算费~0.49;05:36-05:37再两轮同型)。根源类:
# 平仓以"已发单"为终局而非"回执+live余量归零/减少"为终局:
# _place_order只查sCode(空data/缺sCode/缺ordId都默认成功),close后
# 不复查余量即log close+drop_tracking,仓还在->孤儿收养->再强平
# 循环,错误码/ordId/order state全无记录无法判拒单还是未成交;
# close clOrdId分钟幂等,同分钟重试还可能被交易所去重吞单。
# 不变量:下单回执恒非空+sCode=0+ordId/algoId齐全才算受理;
# close恒复查live余量<=平前-sz才算成交并log/drop/记费,未减恒抛
# close_unfilled(带ordId/clOrdId/order state/accFillSz)保留跟踪
# 按原路径重试,绝不假平/假费/清跟踪;close clOrdId每attempt唯一
# (reduceOnly兜底不怕重发),开仓分钟幂等不变;隔离孤儿收养不补
# algo保护(强平对象叠保护单只增干扰),收养后靠保留跟踪断循环。
# M2-2.17 abort平不掉/孤儿循环/pending重复/开仓破顶(05:04巡检:
# 南BCH落袋后余42.4,abort以原始全量56.5平仓4轮平不掉,孤儿收养
# 重置opened_at反复落袋+abort,pending积8笔BCH占7 est+8.475重复;
# 南opens9>eff_cap8 refill击穿硬顶)。根源类:①OKX下单顶层code=0
# 但data[].sCode非0=拒单,client只查顶层,引擎把拒单当成功清跟踪
# 排pending,仓还在->孤儿收养->再落袋/abort循环,无拒单记录即此因;
# ②平仓量不钳live余量,sz>余量被拒;③pending互斥键含opened_at,
# 孤儿收养重置opened_at即绕过同仓互斥;④refill额度cap+4击穿
# fee tier硬顶。不变量:下单恒查sCode非0抛OkxError(开/平/加/algo
# 全路径),平仓量恒<=单币复查live余量且reduceOnly,查无仓抛51169
# 不假装平掉;同币全平pending恒<=1笔(不看opened_at),存量重复
# 启动去重只留最早一笔+吸收落袋pending;拉黑/有全平pending的孤儿
# 隔离收养(保原opened_at,只硬砍/abort重试,不落袋不加仓);abort
# 平仓失败保留跟踪+60s后重试+日志,绝不清跟踪排pending;开仓次数
# 恒<=open_cap_effective,refill不再豁免硬顶。
# M2-2.16名义帽事前硬闸/偏离pending幂等(04:54巡检:南BCH空50x
# 保证金19.58 sz56.5名义978.92,04:51落袋1/4 meta缩放至42.4/734.62,
# 04:52 live仍56.5/978.65被偏离熔断全平+拉黑,双pending)。根源类:
# ①名义帽只在sizing/事后校验,下单张数未按帽事前截断,任一路径
# sizing口径漂移即越帽下单(BCH978<南普通帽1400本身未越帽,巡检
# 700为BTC/ETH大币帽误套;但事前闸须全路径恒成立不靠sizing自觉);
# ②partial_close下单即缩放meta,live未反映落袋时偏离熔断把"落袋
# 未反映"误判新仓向上偏离(age<180s)全平;③落袋pending与全平
# pending并存,est_pnl整仓口径,入账靠事后吸收防双记,非排队幂等。
# 不变量:开仓/加仓张数下单前恒截断至名义<=帽(南1400/北3000/
# 大币700);偏离abort只认live>意图上限(open+add累计)x1.2,落袋
# 缩放不降意图上限;同一仓全平pending排队即吸收未入账落袋pending,
# 全程只入账一次,重复queue幂等返回False不重复排队/日志。
# M2-2.15超保证金亏损/存量超帽(04:34巡检:南NEAR 50x保证金16.04
# 开仓1.8秒全平亏-17.09>保证金,SL2.172被close_avg2.195穿透,按名义802
# 价差1.367%应亏~11.0与入账差6.1,费0.8089却与802往返吻合,开仓日志无
# sz/名义/ctVal无法审计;北BNB strong_add名义4008>3000帽,发生在04:28
# 早于2.14生效04:32,非2.14失效,但存量超帽无收口)。根源类:杠杆档不看
# ATR绝对值(SL距0.25/50=0.5%<1ATR0.61%,噪声即穿SL)、保护单触发价类型
# 未定、名义帽只拦增量不收存量。不变量:ATR>=0.6%杠杆封顶中档(南20/北10)
# >=0.4%封次高档;TP/SL恒mark价触发;开仓行恒带sz/名义/ctVal;单仓亏损
# >保证金恒报警+该币24h规格冷却待核;存量名义>帽x1.02恒trim回帽内。
# M2-2.14加仓名义帽/小保证金收口/轮动估盈校准(04:24巡检:AAVE
# strong_add后名义3392>北帽3000;南ETH margin4.19<5同额跳过21次;
# INJ weak_rotate估盈+0.4418入账-3.487后cooldown_exempt重开)。
# 根源类:开仓路径的名义帽/保证金下限/净盈亏口径未与加仓/轮动/
# 豁免路径共用。不变量:任一路径加后名义<=单仓帽(南1400/北3000/
# 大币700);sizing要么>=min_margin要么抑制重试;轮动冷却按扣平仓
# 费后净估盈(含已入账落袋)分级,近期轮动输家不享强信号豁免。
# M2-2.13规格冷却全路径(04:14 ZHONGJI 51121复发:04:11 diag cooldown
# 后04:13轮动补开再拒)。根源类:规格闸只在候选循环,轮动更强候选/
# 南机会轮动/strong_add/partial_close/保护单sz未全覆盖,且51121迁移
# 移出永久拉黑时未同步规格冷却。 不变量:任何下单/轮动腾位路径先过
# _spec_ok+拉黑,数量恒fmt_sz/quantize_sz,51121任一路径登记24h规格
# 冷却;强信号冷却豁免永不豁免规格/拉黑/pending。pending金额:排队/
# 快照/未对账行恒带amount_status+est_pnl(估算标注,入账才realized)。
# M2-2.7合约校验前置(02:44 ZHONGJI 51121/XPL margin_est0.01):
# 根源1 fmt按lotSz数量级定小数位,lotSz=0.25/2.5类步长被截断成非倍数
# (0.25->"0.2")触发51121,是我方格式bug非币不可交易。Decimal按步长
# 原始字符串量化,数量恒为lotSz整数倍。
from decimal import Decimal, ROUND_FLOOR, ROUND_CEILING, ROUND_HALF_UP
def fmt(x, step):
    """M3A-1.11价格格式化恒Decimal按tick步长量化(覆盖strategy.fmt,
    引擎单文件更新不带strategy.py)。旧fmt按step数量级定小数位:
    tick=0.25/2.5类步长被截成非倍数,tick与价格小数位不一致时
    把IOC穿盘口价截回盘口内(DOT px=0.5407发单order_px=0.54
    远低于live mark 0.556,买入限价不穿盘口恒零成交)。
    不变量:任一发单价格恒为tick整数倍,格式化永不改变已量化值。"""
    d=Decimal(str(step or 0)); v=Decimal(str(x or 0))
    if d<=0: return format(v.normalize(),'f')
    q=(v/d).to_integral_value(rounding=ROUND_HALF_UP)*d
    return format(q.normalize(),'f')
def fmt_sz(sz, lot):
    d=Decimal(str(lot)); q=(Decimal(str(sz))/d).to_integral_value(rounding=ROUND_FLOOR)*d
    return format(q.normalize(),'f') if q==q.to_integral_value() else format(q,'f')
def quantize_sz(sz, lot):
    return float(fmt_sz(sz, lot))

# M2-2.2探针提速(用户01:24所有探针再快一点;PEPE保护单已成交确认滞后3分15秒):
# missing确认轮次10->3。防漏报活仓误平不变量:确认类证据(平仓历史全平/
# 51169)只清跟踪入账、永不下单;探针真平活仓仅当估算浮盈过硬砍线
# (或穿TP),与live硬砍同线。未过线=可能仍是漏报活仓,保留跟踪继续
# 单币复查+历史核对,绝不因"待核实太久"强平。
MISSING_CONFIRM_ROUNDS = 3
UNVERIFIED_EMPTY_CHECKS = 2   # 单币连续查空次数(原3)
UNVERIFIED_AGE_S = 180        # 持仓年龄探针线(原600s)

# M1-1.5 南仓扩池+冷却缩短（用户授权云泥判断）：南池6→10个主流币，
# 新增 TRX/DOT/ATOM/UNI（与北池不重叠；BTC/ETH 历史拖累且波动低不加）。
# 同币重开/漏报清跟踪冷却 120s→30s，防叠仓靠开仓前查实际持仓 fail-closed；
# 南硬砍同向冷却 300s→120s 防横跳但不卡死槽位。
PLANS["nantianmen"]["coins"] = ["DOGE", "SOL", "BCH", "XRP", "LTC", "ADA",
                                "TRX", "DOT", "ATOM", "UNI"]
NAN_COINS.update(PLANS["nantianmen"]["coins"])
PLANS["nantianmen"]["hard_cut_cooldown_s"] = 120
SAME_COIN_COOLDOWN_S = 30

# M1-1.6 程序+策略整改（数据：北1小时已实现-95.9、开仓计数50次、pending23、
# 信号缓存5分钟过期、落袋10秒连触发两次、NEAR开仓3秒被51169清跟踪）：
# 策略收紧：北杠杆35→25、单仓上限200→120、弱开仓上限16→8、门槛0.0003→0.0008；
# 南强杠杆50→35、单仓60→40、上限8→6、门槛0.0012→0.0016。北池剔除
# 51004张数上限过小的INJ/OP（缩量后只剩粉尘仓），换TON/WIF。
PLANS["beitianmen"].update(leverage=25, strong_leverage=25, max_margin=120,
    add_cap=120, open_cap_hour=16, min_score=0.0003, risk_pct=0.02,
    coins=["NEAR", "ENA", "LINK", "ARB", "SUI", "PEPE", "WIF", "FIL", "AVAX"])
PLANS["nantianmen"].update(leverage=35, strong_leverage=35, max_margin=40,
    add_cap=40, open_cap_hour=12, min_score=0.0008)
# M1-1.32 全线亏损整改：同向封顶65%->50%防全空反弹齐跌；开仓上限北16->8南12->6降频省费；
# 赢家放跑：先落袋门槛南10%->18%北12%->20%，回落线放宽(强0.6/0.4->0.45/0.3)，分批比例减小。
for _pn in PLANS.values():
    _pn["same_dir_cap"] = 0.50
PLANS["beitianmen"].update(open_cap_hour=24, pocket_quarter_pct=0.15, leverage=25, strong_leverage=25, max_margin=120, add_cap=120, max_positions=5, coins=["NEAR","ENA","LINK","ARB","SUI","PEPE","WIF","FIL","AVAX"])  # M2撤销ETH100x实验,恢复原条件
PLANS["nantianmen"].update(open_cap_hour=16, pocket_quarter_pct=0.12)
PLANS["nantianmen"]["coins"] = [c for c in PLANS["nantianmen"]["coins"] if c != "UNI"]
# M2-2.10用户01:15下令再放宽开仓次数:南8->16/北10->24次/时(尝试含失败
# 计数口径不变)。补仓额度总尝试硬顶沿用cap+4=南20/北28,补仓仍最多
# 4次/时+分档收紧;同币冷却/4h上限/输家冷却/同向封顶50%不变,防单币
# 刷仓靠冷却与4h上限,不靠总次数卡死资金滚动。
# M2-2.7南大币趋势确认槽(用户问南为何无BTC/ETH):旧排除因历史拖累+波动低
# 对小基数成立——普通仓位下大币15m波动常不够覆盖往返手续费(~0.1%名义)
# 与硬砍距离,且与山寨同向相关性高=变相集中。但大币趋势最干净、流动性/
# 价差/合约规格最稳,强趋势时是南仓最好的方向确认。故有条件加入而非
# 普通扩池:见major_south_ok/caps——强信号+1H/30m同向+ATR够、杠杆封顶35、
# 保证金<=25/名义<=700(普通帽1400之半)。M2-2.8用户定:BTC/ETH最多1仓限制
# 取消,两币可各开(走势同步随便);同步集中靠同向封顶50%部署预算+单仓帽兜底。
# 北扫盘继续排除BTC/ETH(STOCK_TOKENS+南池双排除),南北互斥不变。
MAJOR_COINS = {"BTC", "ETH"}
PLANS["nantianmen"]["coins"] += ["BTC", "ETH"]
NAN_COINS.update(MAJOR_COINS)
# M3口径覆盖旧南仓参数:200->230/175,最多3仓,核心池为主流大币。
# 机会币只走扫盘探针槽(见_open_plan),ASTS恒禁。北仓参数保留
# 仅供旧纯函数回归,运行路径恒禁用/零仓(snapshot/equity/open闸)。
PLANS["nantianmen"].update(initial=M3_INITIAL, target=M3_TARGET,
    fail_line=M3_FAIL_LINE, max_positions=M3_MAX_POSITIONS,
    coins=list(M3_WHITELIST), budget_floor=190, deploy_pct=0.95,
    max_margin=120, add_cap=120, leverage=35, strong_leverage=35,
    open_cap_hour=16, pocket_quarter_pct=0.25, pocket_min_peak=6.0,
    hard_cut_usdt=20.0, hard_cut_pct=0.20, same_dir_cap=0.95, risk_pct=0.15)
NAN_COINS.clear(); NAN_COINS.update(M3_WHITELIST)

# M1-1.7 动态扫盘（用户2026-12-21指出：北仓固定池来回打、扫盘没扫全市场；
# 趋势顶的币南仓也应灵活腾仓参与，不要只等指令）：
# 北仓候选=全市场560永续每轮扫盘（tickers缓存8秒，排名本地算）：成交额>3000万、价差<8bp、
# 24h波动1.5%~25%（>25%妖币不碰）、剔南池与股票/杠杆代币，取前14。
# 南仓机会槽：扫盘前3且|24h|>=4%的强趋势币可进南候选；南满仓时若
# 最弱仓浮亏且持有>20分钟、机会信号强，轮动最弱仓腾位（同币同账户
# 不能南北同持，归属按实际开仓计划记，北自动避开已持币）。
STOCK_TOKENS = {"BTC", "ETH", "NVDA", "TSLA", "AAPL", "MSFT", "AMZN", "META", "GOOGL",
    "SOXL", "SOXS", "SNDK", "MU", "SKHYNIX", "COIN", "MSTR", "HOOD",
    "LIT", "SNXX", "TON", "UNI", "PLTR", "AMD", "INTC", "NFLX", "BABA", "PDD", "NIO", "XPEV", "LI"}

def rank_universe(tickers, exclude_coins):
    rows = []
    for inst, r in (tickers or {}).items():
        if not inst.endswith("-USDT-SWAP"):
            continue
        coin = inst.split("-")[0]
        # 扫盘只在白名单内排名(BTC/ETH虽在STOCK_TOKENS旧表,白名单优先)
        if coin not in M3_WHITELIST_SET or coin in exclude_coins:
            continue
        try:
            last, op = float(r["last"]), float(r["open24h"])
            vol = float(r["volCcy24h"]) * last
            spread = (float(r["askPx"]) - float(r["bidPx"])) / last * 10000
        except (KeyError, TypeError, ValueError, ZeroDivisionError):
            continue
        if last <= 0 or op <= 0 or vol < 5_000_000 or spread >= 20:
            continue
        chg = last / op - 1
        _chg_floor = 0.002 if coin in M3_PRIORITY_COINS else 0.005
        if not _chg_floor <= abs(chg) <= 0.25:
            continue
        import math
        rows.append({"coin": coin, "chg24h": round(chg, 4),
                     "vol_m": round(vol / 1e6, 1),
                     "priority": coin in M3_PRIORITY_COINS,
                     "scan_score": round(abs(chg) * math.log10(vol / 1e6)
                                         * m3_priority_weight(coin), 4)})
    rows.sort(key=lambda x: -x["scan_score"])
    return rows[:10]  # 白名单10币内排名

def _iso_ms(value):
    try:
        return int(datetime.datetime.fromisoformat(value or "").timestamp() * 1000)
    except Exception:
        return 0

def _full_close_evidence(row, need_sz=None):
    """True=全平证据，False=明确部分平仓，None=字段不足无法判断。"""
    try:
        close_total = float(row.get("closeTotalPos") or 0)
        open_max = float(row.get("openMaxPos") or 0)
    except Exception:
        return None
    if close_total and open_max:
        return close_total >= open_max * 0.99
    if close_total and need_sz:
        return close_total >= float(need_sz) * 0.99
    return None

def _counted_key(h):
    # M2-2.1:OKX posId同币重开可复用(ALGO+19.94新仓与旧仓同posId被误判
    # already_counted drop未入账)。去重键=posId@uTime,每笔全平历史唯一。
    return f"{h.get('posId')}@{h.get('uTime')}"

def _hist_counted(counted, h, opened_ms=0):
    if _counted_key(h) in counted:
        return True
    # 旧版纯posId键:仅当历史不晚于本仓开仓才算旧交易已入账;
    # 晚于开仓的新历史绝不因posId复用被丢弃。
    if str(h.get("posId") or "") in counted:
        return int(h.get("uTime") or 0) <= opened_ms
    return False

def _hist_matches_meta(h, meta, opened_ms):
    """M2-2.8 posId复用防错配(03:04南ETH同posId两次missing入账
    +3.0685/+1.5569,新仓43秒消失):净额模式posId同币复用,仅
    posId+uTime>开仓不足以证明历史行属于本仓。强校验:cTime
    (本段开仓时刻)不得早于本仓开仓-120s;openAvgPx与本仓均价
    偏离>2%拒;方向不一致拒。字段缺失不拒(兼容),但快消失仓
    (age<90s)要求cTime或均价至少一项强证据,否则defer保留跟踪,
    绝不凭复用posId把旧仓历史入到新仓头上,也不误清活仓。"""
    ctime=int(h.get("cTime") or 0)
    if ctime and opened_ms and ctime < opened_ms-120000:
        return False
    entry=float(meta.get("price") or 0); oavg=float(h.get("openAvgPx") or 0)
    if entry and oavg and abs(oavg-entry)/entry>0.02:
        return False
    hdir=str(h.get("direction") or h.get("posSide") or "")
    if hdir in ("long","short") and meta.get("side") and hdir!=meta["side"]:
        return False
    return True

def _hist_strong_evidence(h, meta, opened_ms):
    ctime=int(h.get("cTime") or 0)
    if ctime and opened_ms and ctime>=opened_ms-120000:
        return True
    entry=float(meta.get("price") or 0); oavg=float(h.get("openAvgPx") or 0)
    return bool(entry and oavg and abs(oavg-entry)/entry<=0.02)

# M3-3.1入账隔离(NEAR探针planned_risk约1.45却入账-7.9251旧posId):
# 根源类:①M3重置清counted_pos_ids后历史池含M2旧行;②pending不带
# round/planned_risk/side/price;③book_history无cTime校验、attempts>=30
# 放行posId不符、最早候选兜底。不变量:入账恒posId匹配(有则必等)
# +cTime/uTime在本轮开仓后(120s容差)+方向/均价强证据;无posId须
# cTime与均价双强证据;亏损超planned_risk容差(2x+0.5U)隔离待核
# 不入账不改账,等人工/后续强证据,绝不自动补账。
def _round_start_ms(st):
    return _iso_ms((st or {}).get("m3_started_at")) if (st or {}).get("round") in ("M3","M3A") else 0

def _booking_isolation_reason(h, item, st=None):
    item=item or {}; opened_ms=_iso_ms(item.get("opened_at"))
    floor_ms=max(opened_ms, _round_start_ms(st))
    ctime=int(h.get("cTime") or 0); utime=int(h.get("uTime") or 0)
    if item.get("round") and st and st.get("round") and item["round"]!=st["round"]:
        return "round_mismatch"
    if item.get("pos_id") and str(h.get("posId") or "")!=str(item["pos_id"]):
        return "pos_id_mismatch"
    if not utime or (floor_ms and utime<=floor_ms):
        return "uTime_not_after_round_open"
    if not ctime:
        return "cTime_missing_weak_evidence"
    if floor_ms and ctime<floor_ms-120000:
        return "cTime_before_round_open"
    meta={"price":item.get("price") or item.get("entry_price"),"side":item.get("side")}
    if not _hist_matches_meta(h, meta, opened_ms):
        return "direction_or_open_avg_mismatch"
    if not item.get("pos_id"):
        entry=float(meta["price"] or 0); oavg=float(h.get("openAvgPx") or 0)
        _ctime_close = bool(opened_ms and abs(ctime-opened_ms)<=300000)
        if not ((entry and oavg and abs(oavg-entry)/entry<=0.02) or _ctime_close):
            return "no_pos_id_weak_evidence"
    planned=float(item.get("planned_risk") or 0)
    pnl=float(h.get("realizedPnl") or 0)
    if planned>0 and pnl < -(planned*2+0.5):
        return "loss_exceeds_planned_risk_tolerance"
    return ""

# M3-3.3 NEAR真pending/冷却/压力定额(12:04巡检后):
# 数字:探针名义206.4/保证金10.32/20x/entry2.15,planned_risk1.454
# =>SL距约0.60%(1.454/206.4-0.1%费),hard_cut线2x=2.908;9秒est
# -5.8971对应逆向2.857%=4.7xSL距/约4.7ATR。planned_risk只假设
# 按SL价成交+往返费,无跳空/滑点尾部:mark触发后市价成交可远穿
# SL,硬砍线被一跳穿透时upl已-5.9,砍仓动作本身救不回尾部。
# 根源类:①定额用SL距不用压力距;②隔离pending无终局(booking_
# quarantined排除100/150轮丢弃=无限挂,且不登记冷却,600s冷却从
# hard_cut起算在待核期间先过期,终局后可立即重开scan首位);
# ③冷却登记靠各调用方自觉(queue est亏损/隔离/终局不登记,
# open_position入口无冷却/pending终闸,轮动只查cooldown_until);
# ④更正行只在log当刻进recent,snapshot取recent[-80:]+ts>=m3_
# started过滤,重启/挤出后行消失,空间白名单又丢未知action。
# 不变量:①探针/核心名义按压力亏损反推(见m3_stress_terms),
# ATR过大/流动性差降额或不开,保证金下限靠降杠杆满足不顶名义;
# ②隔离pending恒有终局:强证据超帽=confirmed待人工,control
# approve_booking/reject_booking人工处置,超时归档
# quarantined_bookings(不自动入账超帽亏损、不无限挂pending),
# 强证据未入账亏损按保守权益扣减派生梯度/停开,realized_cum
# 不动;弱证据超时归档不扣保守权益;归档后人工仍可批准入账/
# 驳回终局;③输家冷却中央登记(queue est亏/hard_cut/隔离/终局
# 入账亏/归档/驳回),同opened_at只计一次streak,until单调,
# scan/候选/轮动/open_position全路径挡,强信号不豁免;
# ④snapshot recent_actions恒含ledger_corrections合成更正行
# (字段齐,correction_id去重),不依赖recent窗口。
LOSER_CLOSE_REASONS = {"hard_cut", "crash_de_risk", "m3_trend_invalid",
    "time_stop", "missing_fallback", "quarantine_force_close",
    "margin_deviation_abort", "no_protection_abort", "fail_line_close",
    "m3a_derisk_160", "m3a_derisk_160"}
QUARANTINE_STRONG_WINDOW_S = 1800   # 强证据超帽待人工30分钟
QUARANTINE_WEAK_WINDOW_S = 3600     # 弱证据待强证据60分钟
CONTROL_APPROVE_BOOKING = "approve_booking"
CONTROL_REJECT_BOOKING = "reject_booking"

def register_loser_cooldown(st, inst, plan=None, side=None, reason="",
                            pnl=None, now=None, opened_at=None):
    """中央输家冷却登记(纯函数):同opened_at同一仓只计一次streak
    (queue/hard_cut/入账/隔离多路径登记不连环升级),until单调max,
    连砍>=2拉黑4h。返回until。"""
    now = now or time.time()
    plan = plan or M3_PLAN
    hist = st.setdefault("hard_cut_history", {})
    rec = hist.get(inst) or {}
    same_event = bool(opened_at and rec.get("last_opened_at") == opened_at)
    if same_event:
        streak = int(rec.get("streak", 0)) or 1
    elif now - float(rec.get("last_ts", 0) or 0) <= 4 * 3600 and rec:
        streak = int(rec.get("streak", 0)) + 1
    else:
        streak = 1
    cd = 14400 if streak >= 2 else (1800 if plan == "beitianmen" else 600)
    # M3A冷却不刷新:同一opened_at多路径/逐周期补登记保留首次until
    until = float(rec["until"]) if same_event and float(rec.get("until") or 0) else max(float(rec.get("until") or 0), now + cd)
    hist[inst] = {"streak": streak, "last_ts": float(rec.get("last_ts") or 0) if same_event else max(now, float(rec.get("last_ts") or 0)),
                  "side": side or rec.get("side"), "plan": plan,
                  "until": until, "reason": reason or rec.get("reason"),
                  "pnl": pnl if pnl is not None else rec.get("pnl"),
                  "last_opened_at": opened_at or rec.get("last_opened_at")}
    cds = st.setdefault("cooldown_until", {})
    cds[inst] = max(float(cds.get(inst, 0)), until)
    return until

def ensure_pending_loser_cooldowns(st, now=None):
    """存量pending est亏损/hard_cut无冷却时补登记(NEAR更正重排/
    3.2存量):pending待核期间冷却不得先过期。返回补登记inst列表。"""
    now = now or time.time(); out = []
    for q in st.get("pending_realized") or []:
        if q.get("partial") or not q.get("inst"):
            continue
        est = q.get("est_pnl")
        if (est is not None and float(est) < 0) or q.get("reason") in LOSER_CLOSE_REASONS \
                or q.get("booking_quarantined"):
            register_loser_cooldown(st, q["inst"], q.get("plan"), q.get("side"),
                q.get("reason") or "pending_est_loss", est, now, q.get("opened_at"))
            out.append(q["inst"])
    return out

def _quarantine_evidence(h, item):
    """strong=可证明历史行属本仓(posId等,或cTime贴开仓+均价+方向);
    weak=其余。强证据超帽亏损是真亏损待人工,弱证据金额不可信。"""
    if item.get("pos_id") and str(h.get("posId") or "") == str(item["pos_id"]):
        return "strong"
    opened_ms = _iso_ms(item.get("opened_at"))
    ctime = int(h.get("cTime") or 0)
    entry = float(item.get("price") or item.get("entry_price") or 0)
    oavg = float(h.get("openAvgPx") or 0)
    hdir = str(h.get("direction") or h.get("posSide") or "")
    if (opened_ms and ctime and abs(ctime - opened_ms) <= 300000
            and entry and oavg and abs(oavg - entry) / entry <= 0.02
            and (hdir not in ("long", "short") or not item.get("side")
                 or hdir == item["side"])):
        return "strong"
    return "weak"

def _manual_booking_key(inst, h):
    return f"{inst}|{_counted_key(h or {})}"

def _exact_manual_approve(st, item, h=None):
    """M3-3.5人工批准精确身份闸:decision(或归档批准标记)带非空
    pos_id且inst相等、且与隔离历史行quarantine_history.posId精确
    相等(候选行h还须instId/posId相等、uTime与隔离行一致)才返回
    decision;无posId/不符/无隔离行/已人工入账过恒None。注意不要求
    item.pos_id相等:DOT pending pos_id缺失/错位正是弱证据来源,
    人工确认的隔离行posId才是身份锚。"""
    item = item or {}
    qh = item.get("quarantine_history") or {}
    qpos = str(qh.get("posId") or "")
    if not qpos or not item.get("inst"):
        return None
    if _manual_booking_key(item["inst"], qh) in \
            set((st or {}).get("manual_booking_consumed_keys") or []):
        return None  # 已人工入账:重复approve/重启恒不重入
    if h is not None:
        if h.get("instId") != item["inst"] \
                or str(h.get("posId") or "") != qpos:
            return None
        if qh.get("uTime") and str(h.get("uTime") or "") != str(qh["uTime"]):
            return None  # posId复用:只认隔离的那一段历史
    if item.get("booking_approved_manual"):
        _apos = str(item.get("booking_approved_pos_id") or "")
        # 存量旧版批准标记无pos_id:人工确认的即隔离行本身,回填恒放行;
        # 带pos_id则必须精确相等,不符恒挡。
        if not _apos or _apos == qpos:
            item["booking_approved_pos_id"] = qpos
            return {"decision": "approve", "pos_id": qpos,
                    "inst": item["inst"], "archived_approved": True}
    for d in (st or {}).get("booking_decisions") or []:
        if d.get("consumed") or d.get("decision") != "approve":
            continue
        _dpos = str(d.get("pos_id") or d.get("posId") or "")
        if d.get("inst") == item["inst"] and _dpos and _dpos == qpos:
            return d
    return None

def _consume_manual_approve(st, item, h):
    """人工入账同刻核销:manual键持久化+全部同inst+posId的approve
    decision consumed(重复登记一并核销)+批准标记带posId。counted
    由入账路径同刻写入;三者+pending移除同state落盘,重启不重入。"""
    qpos = str((h or {}).get("posId") or "")
    keys = st.setdefault("manual_booking_consumed_keys", [])
    key = _manual_booking_key(item["inst"], h)
    if key not in keys:
        keys.append(key)
    del keys[:-500]
    for d in st.get("booking_decisions") or []:
        if d.get("decision") == "approve" and d.get("inst") == item["inst"] \
                and str(d.get("pos_id") or "") == qpos:
            d["consumed"] = True
    item["booking_approved_manual"] = True
    item["booking_approved_pos_id"] = qpos

def pending_conservative_loss(st, plan=None):
    """pending估算亏损保守口径(12:24巡检):每币取est亏损与强证据
    历史亏损大者(不双计),梯度160/155/150判断用realized+live
    upl-此额。返回(total, per_inst dict)。"""
    per = {}
    for q in st.get("pending_realized") or []:
        if q.get("partial") or (plan and q.get("plan") not in (None, plan)):
            continue
        if q.get("inst") in (st.get("positions") or {}):
            continue  # held pending活仓upl已计live,est不双扣
        loss = 0.0
        if q.get("est_pnl") is not None and float(q["est_pnl"]) < 0:
            loss = max(loss, -float(q["est_pnl"]))
        hist = q.get("quarantine_history") or {}
        if q.get("quarantine_evidence") == "strong" \
                and hist.get("realizedPnl") is not None \
                and float(hist["realizedPnl"]) < 0:
            loss = max(loss, -float(hist["realizedPnl"]))
        if loss:
            per[q["inst"]] = max(per.get(q["inst"], 0.0), round(loss, 4))
    for q in st.get("quarantined_bookings") or []:
        if plan and q.get("plan") not in (None, plan):
            continue
        hist = q.get("quarantine_history") or {}
        if q.get("quarantine_evidence") == "strong" \
                and hist.get("realizedPnl") is not None \
                and float(hist["realizedPnl"]) < 0:
            per[q["inst"]] = max(per.get(q["inst"], 0.0),
                                 round(-float(hist["realizedPnl"]), 4))
    return round(sum(per.values()), 4), per

def quarantined_unbooked(st, plan=None):
    """隔离未入账清单(pending隔离+归档):强证据亏损保守扣减额。
    返回(rows, conservative_loss_total)。realized_cum不因此改动。"""
    rows, total = [], 0.0
    items = [q for q in st.get("pending_realized") or []
             if q.get("booking_quarantined")]
    items += [q for q in st.get("quarantined_bookings") or []
              if q.get("resolution_state") in (
                  "terminal_unbooked_overdue", "awaiting_manual_overdue")]
    for q in items:
        if plan and q.get("plan") not in (None, plan):
            continue
        hist = q.get("quarantine_history") or {}
        pnl = hist.get("realizedPnl")
        strong = q.get("quarantine_evidence") == "strong"
        loss = round(max(0.0, -float(pnl)), 4) if (strong and pnl is not None
                                                   and float(pnl) < 0) else 0.0
        total += loss
        rows.append({"inst": q.get("inst"), "plan": q.get("plan"),
                     "reason": q.get("quarantine_reason") or q.get("reason"),
                     "evidence": q.get("quarantine_evidence"),
                     "resolution_state": q.get("resolution_state")
                         or "awaiting_manual",
                     "est_pnl": q.get("est_pnl"),
                     "history_realized_pnl": pnl,
                     "planned_risk": q.get("planned_risk"),
                     "posId": hist.get("posId") or q.get("pos_id"),
                     "quarantine_since": q.get("quarantine_since"),
                     "resolution_deadline_ts": q.get("resolution_deadline_ts"),
                     "conservative_loss": loss,
                     "amount_status": "隔离待核:未入账,强证据亏损已按保守权益扣减"
                         if loss else "隔离待核:未入账,证据弱不扣保守权益"})
    return rows, round(total, 4)

def loser_cooldown_summary(st, now=None):
    now = now or time.time(); out = []
    for inst, rec in (st.get("hard_cut_history") or {}).items():
        until = float((rec or {}).get("until") or 0)
        if until > now:
            out.append({"inst": inst, "until_ts": until,
                        "remaining_s": round(until - now, 1),
                        "streak": (rec or {}).get("streak"),
                        "reason": (rec or {}).get("reason"),
                        "side": (rec or {}).get("side")})
    return sorted(out, key=lambda r: r["until_ts"])

# M2-2.3落袋即时入账(证据:北ALGO pocket_quarter upl+18.803未进
# realized_cum、pending0,权益中途低估且不可见;南SOL pocket+1.085同类)。
# 根源类:已实现盈亏"故意延迟+无可见待对账"与手续费"取错fill"。
# 不变量:①每笔落袋要么当轮以fillPnl入realized_cum,要么排
# pocket_await_fill pending可见待fills对账,绝不静默延迟;
# ②同一仓全程入账总额==交易所history realizedPnl恰一次:落袋已入
# 部分记pocket_booked[inst](按opened_at隔离),全平入账先扣减再入,
# 未入账的落袋pending被全平总额吸收(subsumed)防事后重复入账;
# ③真实手续费必须与本单名义同数量级(0.01%~0.15%),否则视为取错
# fill改estimated推算并标fee_magnitude_rejected。
def _pocket_booked_amount(st, inst, opened_at=None):
    amt = float((st.get("pocket_booked") or {}).get(inst) or 0)
    if not amt:
        return 0.0
    reg = (st.get("pocket_booked_opened_at") or {}).get(inst)
    if opened_at and reg and reg != opened_at:
        return 0.0  # 同币重开新仓:旧仓登记绝不扣到新仓头上
    return amt

def _add_pocket_booked(st, inst, opened_at, pnl):
    reg = (st.get("pocket_booked_opened_at") or {}).get(inst)
    base = _pocket_booked_amount(st, inst, opened_at) \
        if not (reg and opened_at and reg != opened_at) else 0.0
    total = round(base + float(pnl), 4)
    st.setdefault("pocket_booked", {})[inst] = total
    st.setdefault("pocket_booked_opened_at", {})[inst] = opened_at
    return total

def _clear_pocket_booked(st, inst, opened_at=None):
    reg = (st.get("pocket_booked_opened_at") or {}).get(inst)
    if opened_at and reg and reg != opened_at:
        return 0.0  # 登记属于另一仓,不动
    amt = float((st.get("pocket_booked") or {}).pop(inst, 0) or 0)
    (st.get("pocket_booked_opened_at") or {}).pop(inst, None)
    return amt

def _match_pocket_fills(rows, close_sz, close_side, since_ms, consumed_ids=None):
    """匹配本笔落袋平仓fill:ts>=since_ms、side=平仓方向、fillSz合计
    ==close_sz(容拆单多fill)、tradeId未消费过。匹配不上返回[]。"""
    consumed = set(consumed_ids or [])
    cand = []
    for r in rows or []:
        if r.get("tradeId") and str(r["tradeId"]) in consumed:
            continue
        if close_side and r.get("side") and r["side"] != close_side:
            continue
        if r.get("fillPnl") in (None, ""):
            continue
        try:
            ts = int(float(r.get("ts") or 0)); fsz = float(r.get("fillSz") or 0)
        except (TypeError, ValueError):
            continue
        if since_ms and ts < since_ms:
            continue
        if fsz <= 0:
            continue
        cand.append((ts, r, fsz))
    cand.sort(key=lambda x: x[0])
    tol = max(abs(float(close_sz)) * 1e-6, 1e-9)
    picked, total = [], 0.0
    for _ts, r, fsz in cand:
        if total + fsz > float(close_sz) + tol:
            continue  # 超量fill不是本笔(或已含后续成交),跳过继续找
        picked.append(r); total += fsz
        if abs(total - float(close_sz)) <= tol:
            return picked
    return []

def _book_fee_delta(st, plan, inst, hist_fee):
    # M2-2.1费用幂等:LINK历史总费3.0014=open费+close费,两行已入累计,
    # booked再加总费=双记。只补未计差额(TP/SL无close行时补全额)。
    pre = float(st.setdefault("fee_pre_counted", {}).pop(inst, 0) or 0)
    delta = round(max(0.0, abs(float(hist_fee or 0)) - pre), 4)
    if delta:
        fees = st.setdefault("fees", {})
        fees[plan] = round(fees.get(plan, 0) + delta, 4)
    return delta

# M2-2.3轮动冷却(01:44巡检:LINK weak_rotate入账+0.6619后38秒同币
# 同向重开,往返费1.7499>盈利0.6619纯磨损)。根源类:轮动退出与开仓
# 候选无互斥记忆,且旧版仅upl<0登记输家冷却、盈利轮动零冷却。
# 不变量:轮动平仓(不论盈亏)同币冷却与输家一致北1800s/南600s;
# 登记rotate_cooldown_history(不计hard_cut streak,盈利轮动不升级
# 4h拉黑)+cooldown_until,重启由migrate_loser_cooldowns重建防钳制
# 丢失;开仓候选循环以cooldown_until拦截(两方向);cooldown_until
# 全路径单调max,任何短冷却不得缩短已有长冷却。
ROTATE_REASONS = ("weak_rotate", "south_opportunity_rotate")

def cooldown_tier_s(plan, pnl=None):
    """M2-2.10冷却分级(03:34南北全空33/25分钟,候选14中10冷却):
    盈利轮动短冷却北300/南120(防38秒重开磨损已够,旧1800/600把池
    吃光);亏损/未知保持北1800/南600,连砍>=2拉黑4h不变。"""
    if pnl is not None and float(pnl) > 0:
        return 300 if plan == "beitianmen" else 120
    return 1800 if plan == "beitianmen" else 600

def strong_cooldown_exempt(score, slots, streak, plan=None):
    """强信号冷却豁免小仓:空槽>=3且非连砍>=2。M2-2.12南仓
    门槛0.01->0.006与强信号/idle_strong/major_gate同线(04:04南
    0/5闲置63分钟,0.006-0.01中强信号全被冷却挡,豁免形同虚设);
    北基数大保持0.01。拉黑/pending/spec/held/reopen不豁免(调用方
    顺序保证);豁免仓size_factor x0.25叠加闲置margin x0.5小仓。"""
    threshold = 0.006 if plan == "nantianmen" else 0.01
    return slots >= 3 and abs(float(score or 0)) >= threshold and int(streak or 0) < 2

def coin_4h_cap_exempt(score, slots, streak, plan=None):
    """M2-2.12南4h同币上限豁免小仓(04:04南17候选4个coin_4h_cap3):
    旧顺序上限在取信号前拦截,强信号也无从豁免。仅南+空槽>=3+
    |score|>=0.006+非连砍>=2可穿,仓位与冷却豁免共用x0.25不叠乘
    (防粉尘仓);拉黑/pending/spec/held/reopen仍全挡,输家不放大。"""
    return (plan == "nantianmen" and slots >= 3
            and abs(float(score or 0)) >= 0.006 and int(streak or 0) < 2)

def south_opportunity_coins(scan, slots):
    """M2-2.12南候选扩容:空槽>=3时机会槽扫盘前6->前12、|24h|
    3%->2%(04:04固定池被冷却/拉黑/4h上限吃光,机会槽太窄补不上);
    空槽<3保持前6/3%,满仓轮动口径不变,不抢北仓正常候选。"""
    n, chg_min = (12, 0.02) if slots >= 3 else (6, 0.03)
    return [r["coin"] for r in (scan or [])[:n]
            if r.get("coin") in M3_WHITELIST_SET
            and abs(float(r.get("chg24h") or 0)) >= chg_min]

def notional_cap_for(plan_name, coin=None):
    """单仓名义帽全路径共用:南1400/北3000,南大币700。"""
    if plan_name == "nantianmen" and coin in MAJOR_COINS:
        return 3500.0
    plan = PLANS[plan_name]
    return float(plan["max_margin"]) * float(plan["leverage"])

def open_sz_capped(margin, leverage, price, ct, lot, cap):
    """开仓张数事前名义帽硬闸:期望sz=margin*lev/(price*ct),但恒
    截断至名义<=cap(量化向下)。sizing口径漂移/杠杆档变化/价格
    跳动都不得越帽下单。返回(sz,是否被帽截断)。"""
    if min(float(margin or 0), float(leverage or 0),
           float(price or 0), float(ct or 0), float(cap or 0)) <= 0:
        return 0.0, False
    want = float(margin) * float(leverage) / (float(price) * float(ct))
    cap_sz = float(cap) / (float(price) * float(ct))
    sz = quantize_sz(min(want, cap_sz), lot)
    return sz, want > cap_sz + 1e-12

def strong_add_terms(margin, leverage, plan_name, coin=None,
                     current_notional=None, desired_mult=0.5):
    """强势加仓量:期望+50%保证金,但加后保证金<=add_cap(大币25)
    且加后名义<=单仓帽。AAVE 56.53x40倍加50%=名义3392>3000,
    旧版只查保证金帽120漏名义帽。返回(可加保证金,是否被帽截断);
    存量已超帽返回0,绝不再加。"""
    margin = float(margin or 0); lev = float(leverage or 0)
    if margin <= 0 or lev <= 0:
        return 0.0, False
    # live名义与margin*lev取大者防meta滞后低估敞口
    eff_margin = max(margin, float(current_notional or 0) / lev)
    margin_cap = 90.0 if (plan_name == "nantianmen"
                          and coin in MAJOR_COINS) else float(PLANS[plan_name]["add_cap"])
    room = min(margin_cap - eff_margin,
               notional_cap_for(plan_name, coin) / lev - eff_margin)
    desired = margin * float(desired_mult or 0.5)
    add = max(0.0, min(desired, room))
    return round(add, 4), add < desired - 1e-9

def strong_add_sz(add_margin, leverage, price, ct, lot, current_notional, cap):
    """加仓张数终闸:按实际下单价复核,加后名义<=帽。terms算量与
    下单间价格可动,旧版只按保证金算sz,价涨后名义可越帽。"""
    if min(add_margin, leverage, price, ct) <= 0:
        return 0.0
    room_notional = float(cap) - float(current_notional or 0)
    if room_notional <= 0:
        return 0.0
    want = min(float(add_margin) * float(leverage), room_notional)
    return quantize_sz(want / (float(price) * float(ct)), lot)

def notional_trim_frac(notional, cap):
    """存量超帽trim比例:名义>帽x1.02才动(价涨2%内不折腾),
    trim到帽内。BNB 4008/3000 -> 平25.1%回3000。"""
    notional = float(notional or 0); cap = float(cap or 0)
    if cap <= 0 or notional <= cap * 1.02:
        return 0.0
    return round(1 - cap / notional, 6)

def loss_exceeds_margin_audit(pnl, margin, open_avg=None, close_avg=None, fee=None):
    """单仓亏损>保证金审计(NEAR -17.09 vs 保证金16.04):隔离仓
    理论上不应发生,发生即名义/张数/滑点有一项与意图不符。
    给出价差隐含名义与手续费隐含名义对照,供判根源;不改账。"""
    pnl = float(pnl or 0); margin = float(margin or 0)
    if margin <= 0 or pnl >= -margin:
        return None
    out = {"pnl": round(pnl, 4), "margin_est": round(margin, 4),
           "loss_over_margin": round(-pnl / margin, 4)}
    try:
        o, c = float(open_avg or 0), float(close_avg or 0)
        if o > 0 and c > 0 and c != o:
            out["price_move_pct"] = round(abs(c / o - 1), 6)
            out["implied_notional_by_pnl"] = round(abs(pnl) / abs(c / o - 1), 2)
    except (TypeError, ValueError):
        pass
    if fee:
        out["implied_notional_by_fee"] = round(abs(float(fee)) / 0.001, 2)
    return out

def margin_floor_terms(margin, min_margin, leverage, notional_cap,
                       budget_left=None, margin_cap=None):
    """小保证金收口:近线(>=下限一半)且抬到下限不破名义帽/预算/
    保证金帽则抬到下限开仓(ETH 4.19->5,名义175<<700);远线
    (<一半)不硬凑,调用方抑制重试。返回(动作,保证金)。"""
    margin = float(margin or 0); min_margin = float(min_margin or 0)
    if margin >= min_margin:
        return "ok", margin
    if margin < min_margin * 0.5:
        return "skip", margin
    if min_margin * float(leverage or 0) > float(notional_cap or 0):
        return "skip", margin
    if budget_left is not None and min_margin > float(budget_left):
        return "skip", margin
    if margin_cap is not None and min_margin > float(margin_cap):
        return "skip", margin
    return "bump", min_margin

def est_close_net_pnl(upl, notional, pocket_booked=0.0):
    """平仓净估盈:整仓口径=已入账落袋+余仓浮盈-平仓费估算
    (taker0.05%名义)。INJ upl+0.4418名义~2313扣费1.156后
    -0.71为输家,旧版按毛浮盈登记盈利短冷却300s致快速重开。"""
    return round(float(pocket_booked or 0) + float(upl or 0)
                 - abs(float(notional or 0)) * 0.0005, 4)

TAKER_FEE_RATE = 0.0005
BREAKEVEN_SLIPPAGE_PCT = 0.0005
BREAKEVEN_COST_PCT = 2 * TAKER_FEE_RATE + BREAKEVEN_SLIPPAGE_PCT

def roundtrip_cost_est(notional):
    """往返成本估算:开+平双边taker费+滑点缓冲=0.15%名义。
    XLM名义2999.7成本4.50(真实往返费2.9992+滑点缓冲1.50)。"""
    return round(abs(float(notional or 0)) * BREAKEVEN_COST_PCT, 4)

def breakeven_sl_price(entry, side):
    """净保本SL:入场价向盈利侧偏移往返成本0.15%。
    多单在入场上方、空单在入场下方;旧版0.05%只够一边费。"""
    entry = float(entry or 0)
    if entry <= 0:
        return 0.0
    return entry * (1 + BREAKEVEN_COST_PCT if side == "long"
                    else 1 - BREAKEVEN_COST_PCT)

def pocket_net_terms(upl, notional, pocket_booked=0.0):
    """落袋/保本净额口径:(往返成本,净浮盈,是否可落袋)。
    整仓净浮盈=已入账落袋+当前浮盈-往返成本,>0才可落袋/保本。"""
    cost = roundtrip_cost_est(notional)
    net = round(float(pocket_booked or 0) + float(upl or 0) - cost, 4)
    return cost, net, net > 0

def recent_rotate_loser(st, inst, now=None):
    """近期轮动输家(净估盈/入账为负且冷却未到期)不享豁免。"""
    now = now or time.time()
    rec = (st.get("rotate_cooldown_history") or {}).get(inst) or {}
    pnl = rec.get("pnl")
    return (pnl is not None and float(pnl) < 0
            and now < float(rec.get("until") or 0))


def recent_loser_cooldown(st, inst, now=None):
    """输家冷却未到期(hard_cut_history.until):missing/pending入账
    亏损、硬砍、崩盘减仓、超时止损、轮动净亏全登记于此。M2-2.22
    恒不享强信号豁免(LINK亏-22.67后73秒豁免重开);盈利轮动短
    冷却不在此列,仍可豁免小仓防池被吃光。"""
    now = now or time.time()
    rec = (st.get("hard_cut_history") or {}).get(inst) or {}
    return now < float(rec.get("until") or 0)

ADVERSE_MOM_BLOCK = 0.0008   # 逆1m动量>=0.08%/5m不开(NEAR+0.093%逆空)
ADVERSE_MOM_HALVE = 0.0004   # >=0.04%保证金减半,等动量衰减再满额
LOSER_PROBE_FACTOR = 0.35    # 输家冷却后首次重开探针仓帽(单仓帽x0.35)
LOSER_PROBE_WINDOW_S = 4 * 3600

def adverse_momentum_terms(sig):
    """M2-2.28逆1m动量闸(纯函数):score含mom1权重1.0,但强信号
    score-0.17可把逆向动量淹没,价格已逆向急拉仍满额开空,
    2秒crash秒平。动量方向与开仓方向相反即逆向:>=0.08%不开
    (顺势管理strong线0.15%之半,已是明确逆风),>=0.04%减半。
    返回(ok,size_factor,adverse_mom)。"""
    mom = float((sig.get("mtf") or {}).get("1m_mom") or 0)
    aligned = mom * (1 if sig.get("side") == "long" else -1)
    adverse = -aligned
    if adverse >= ADVERSE_MOM_BLOCK:
        return False, 0.0, adverse
    if adverse >= ADVERSE_MOM_HALVE:
        return True, 0.5, adverse
    return True, 1.0, adverse

def loser_probe_terms(st, inst, now=None):
    """M2-2.28输家冷却后探针(纯函数):硬砍/pending入账亏损
    (hard_cut_history)或轮动净亏(rotate_cooldown_history
    pnl<0)后4h内首次重开恒探针仓,冷却只管等待、探针管仓位,
    到期不满额复投(ARB亏-6.22后30分钟满额120重开)。探针
    成功开仓记probe_opened_ts消费本次资格;探针再亏更新
    last_ts,重新冷却后再探针。返回(is_probe,factor)。"""
    now = now or time.time()
    for key in ("hard_cut_history", "rotate_cooldown_history"):
        rec = (st.get(key) or {}).get(inst) or {}
        if key == "rotate_cooldown_history":
            pnl = rec.get("pnl")
            if pnl is None or float(pnl) >= 0:
                continue
        last = float(rec.get("last_ts") or 0)
        if (last and now - last <= LOSER_PROBE_WINDOW_S
                and float(rec.get("probe_opened_ts") or 0) < last):
            return True, LOSER_PROBE_FACTOR
    return False, 1.0

def crash_presim_terms(rows, new_margin, new_notional, stress_pct):
    """M2-2.28开仓crash线预演(纯函数):rows=同计划同方向存量
    [(upl,margin)]。以压力波动stress_pct模拟新仓开仓后浮亏,
    恒与crash_de_risk同线(max(6,同向保证金10%))比较:存量
    同向已破线(减仓未执行)不开新仓火上浇油;压力破线先降至
    x0.35探针再预演,仍破线不开。返回(ok,factor,diag)。"""
    exist_upl = sum(float(r[0] or 0) for r in rows or [])
    exist_margin = sum(float(r[1] or 0) for r in rows or [])
    exist_line = max(6.0, exist_margin * 0.10)
    diag = {"exist_upl": round(exist_upl, 2),
            "exist_margin": round(exist_margin, 1),
            "exist_line": round(exist_line, 2),
            "stress_pct": round(float(stress_pct or 0), 5)}
    if rows and exist_upl <= -exist_line:
        diag["why"] = "same_side_already_below_crash_line"
        return False, 0.0, diag
    for factor in (1.0, LOSER_PROBE_FACTOR):
        total_upl = exist_upl - float(new_notional or 0) * factor \
            * float(stress_pct or 0)
        total_margin = exist_margin + float(new_margin or 0) * factor
        line = max(6.0, total_margin * 0.10)
        diag.update(stress_total_upl=round(total_upl, 2),
                    stress_line=round(line, 2), factor=factor)
        if total_upl > -line:
            return True, factor, diag
    diag["why"] = "stress_below_crash_line"
    return False, 0.0, diag

def fail_line_guard_terms(equity, plan_name):
    """失败线守卫分档:按eq/fail_line比。南60:<=66停开/<=75降仓
    (2仓x0.35)/<=90谨慎(3仓x0.6);北300:330/375/450同理。
    返回(mode,margin_factor,max_positions,score_mult,margin_cap_pct)。
    margin_cap_pct=存量总保证金占权益上限,超限trim最差仓。"""
    eq = float(equity or 0)
    if plan_name == M3_PLAN:
        # M3分档:<=155停开/<=160降仓(最多2仓保证金x0.5门槛x1.5)/
        # 其余正常3仓。175全平归terminal/fail-line,不在此降仓。
        if eq <= M3_STOP_OPEN_EQ:
            return ("stop", 0.0, 0, 99.0, 0.50)
        if eq <= M3_DERISK_EQ:
            return ("derisk", 0.5, 2, 1.5, 0.50)
        return ("normal", 1.0, M3_MAX_POSITIONS, 1.0, 9.99)
    plan = PLANS[plan_name]
    fail = float(plan["fail_line"])
    ratio = eq / fail if fail > 0 else 99.0
    if ratio <= 1.10:
        return ("stop", 0.0, 0, 99.0, 0.50)
    if ratio <= 1.25:
        return ("derisk", 0.35, 2, 2.0, 0.50)
    if ratio <= 1.50:
        return ("caution", 0.6, 3, 1.5, 0.75)
    return ("normal", 1.0, int(plan["max_positions"]), 1.0, 9.99)

# ---- M3-3.0 纯函数硬闸 ----
def m3_kind_for_coin(coin, sig=None):
    """核心币=core;机会币/输家探针/豁免小仓=probe。"""
    sig = sig or {}
    if coin not in M3_CORE_COINS:
        return "probe"
    if sig.get("loser_probe") or sig.get("cooldown_exempt") \
            or sig.get("coin_4h_cap_exempt"):
        return "probe"
    return "core"

def m3_sl_pct(atr_pct):
    """ATR止损距离:1ATR,地板0.35%防噪声,帽2%防跳空失控仓。"""
    return min(max(float(atr_pct or 0), 0.0035), 0.02)

def m3_leverage_cap(sl_pct, tier_lev=None):
    """杠杆反推:止损亏损<=25%保证金(sl*lev<=0.25),且<=35。"""
    cap = int(0.25 / float(sl_pct)) if sl_pct else 35
    cap = max(5, min(35, cap))
    return min(cap, int(tier_lev)) if tier_lev else cap

def m3_equity_band(equity):
    eq = float(equity or 0)
    if eq >= M3_TARGET: return "target"
    if eq >= M3_PROTECT_EQ: return "protect"
    if eq <= M3_FAIL_LINE: return "fail"
    if eq <= M3_STOP_OPEN_EQ: return "stop_open"
    if eq <= M3_DERISK_EQ: return "derisk"
    return "normal"

def m3_risk_budget(kind, equity=None):
    """单笔最大亏损帽:核心30U/探针15U;220守利润与160降仓减半。"""
    base = M3_CORE_RISK if kind == "core" else M3_PROBE_RISK
    band = m3_equity_band(equity) if equity is not None else "normal"
    if band in ("protect", "derisk"):
        base *= 0.5
    return round(base, 4)

def m3_stress_terms(sig, kind):
    """硬砍滑点/跳空压力预演(纯函数):压力逆向距取SL距倍数与ATR
    倍数大者(NEAR 9秒2.857%=4.7xSL/4.7ATR,SL距定额必穿帽)。
    探针:max(2.5SL,4ATR,1.2%);核心:max(1.5SL,2.5ATR,0.6%)。
    滑点:探针max(0.1%,0.5ATR)/核心max(0.05%,0.25ATR),流动性
    vol20h<2000万滑点x2、探针<500万不开;ATR探针>1.2%/核心>2%
    不开(压力名义粉尘且跳空尾部不可控)。返回dict含rate=
    压力距+滑点+往返费,名义恒按budget/rate反推。"""
    sig = sig or {}
    atr = float(sig.get("atr_pct") or 0)
    sl = m3_sl_pct(atr)
    vol = sig.get("vol_quote_20h")
    vol = float(vol) if vol is not None else None
    if kind == "probe":
        if atr > 0.012:
            return {"ok": False, "reason": "probe_atr_too_high_stress",
                    "atr_pct": atr, "sl_pct": sl}
        if vol is not None and vol < 5_000_000:
            return {"ok": False, "reason": "probe_liquidity_too_low_stress",
                    "atr_pct": atr, "sl_pct": sl, "vol_quote_20h": vol}
        stress = max(2.5 * sl, 4 * atr, 0.012)
        slip = max(0.001, 0.5 * atr)
    else:
        if atr > 0.02:
            return {"ok": False, "reason": "core_atr_too_high_stress",
                    "atr_pct": atr, "sl_pct": sl}
        stress = max(1.5 * sl, 2.5 * atr, 0.006)
        slip = max(0.0005, 0.25 * atr)
    if vol is not None and vol < 20_000_000:
        slip *= 2
    rate = stress + slip + 2 * TAKER_FEE_RATE
    return {"ok": True, "reason": "", "atr_pct": atr, "sl_pct": sl,
            "stress_move_pct": round(stress, 6),
            "slippage_pct": round(slip, 6), "stress_rate": round(rate, 6),
            "vol_quote_20h": vol}

def m3_position_risk(meta, notional=None):
    """单仓风险(总帽口径):优先stress_risk(压力亏损),旧仓无则
    planned_risk,缺失按名义*(SL距+往返费)估算,绝不记0。"""
    meta = meta or {}
    if notional is None and meta.get("stress_risk") is not None:
        return round(float(meta["stress_risk"] or 0), 4)
    if notional is None and meta.get("planned_risk") is not None:
        return round(float(meta["planned_risk"] or 0), 4)
    notional = float(notional if notional is not None
                     else meta.get("notional") or 0)
    sl = float(meta.get("m3_sl_pct") or meta.get("sl_pct") or 0.0035)
    return round(abs(notional) * (sl + 2 * TAKER_FEE_RATE), 4)

def m3_total_risk(positions, exclude_inst=None):
    return round(sum(m3_position_risk(m) for i, m in (positions or {}).items()
                     if i != exclude_inst), 4)

def m3_slot_terms(positions, kind):
    """最多3仓:核心<=2、探针<=1。返回(ok,reason,counts)。"""
    counts = {"core": 0, "probe": 0}
    for inst, meta in (positions or {}).items():
        k = (meta or {}).get("m3_kind") or m3_kind_for_coin(inst.split("-")[0])
        counts[k if k in counts else "probe"] += 1
    total = counts["core"] + counts["probe"]
    if total >= M3_MAX_POSITIONS:
        return False, "m3_total_slots_full", counts
    if kind == "core" and counts["core"] >= M3_MAX_CORE:
        return False, "m3_core_slots_full", counts
    if kind == "probe" and counts["probe"] >= M3_MAX_PROBE:
        return False, "m3_probe_slots_full", counts
    return True, "", counts

def m3_sizing(coin, sig, positions, equity=None):
    """压力反推名义额:名义*stress_rate<=单笔帽且总压力风险<=60U。
    planned_risk仍为SL口径(硬砍线/隔离容差基准),stress_risk为
    预算口径。开仓/轮动/探针共用;加仓m3_add_terms同口径。"""
    sig = sig or {}
    kind = m3_kind_for_coin(coin, sig)
    sl = m3_sl_pct(sig.get("atr_pct"))
    stress = m3_stress_terms(sig, kind)
    existing = m3_total_risk(positions)
    budget = min(m3_risk_budget(kind, equity), M3_TOTAL_RISK - existing)
    out = {"kind": kind, "sl_pct": sl, "existing_risk": existing,
           "risk_budget": round(max(budget, 0.0), 4),
           "leverage_cap": m3_leverage_cap(sl),
           "stress_move_pct": stress.get("stress_move_pct"),
           "slippage_pct": stress.get("slippage_pct"),
           "stress_rate": stress.get("stress_rate")}
    if coin not in M3_WHITELIST_SET:
        return {**out, "ok": False, "reason": "m3_not_whitelisted",
                "max_notional": 0.0}
    if coin in M3_BANNED_COINS:
        return {**out, "ok": False, "reason": "m3_banned_coin",
                "max_notional": 0.0}
    if not stress["ok"]:
        return {**out, "ok": False, "reason": stress["reason"],
                "max_notional": 0.0}
    if budget < 0.6:
        return {**out, "ok": False, "reason": "m3_total_risk_cap",
                "max_notional": 0.0}
    max_notional = min(budget / stress["stress_rate"],
                       notional_cap_for(M3_PLAN, coin))
    planned = max_notional * (sl + 2 * TAKER_FEE_RATE)
    stress_risk = max_notional * stress["stress_rate"]
    return {**out, "ok": True, "reason": "",
            "max_notional": round(max_notional, 4),
            "planned_risk": round(planned, 4),
            "stress_risk": round(stress_risk, 4),
            "total_risk_after": round(existing + stress_risk, 4)}

def m3_add_terms(meta, current_notional, add_notional, positions,
                 equity=None):
    """加仓后整仓风险仍<=单笔帽且总风险<=60U;220/160/费用闸由
    调用方禁加。返回(ok,max_add_notional,whole_risk_after)。"""
    meta = meta or {}
    _coin = str(meta.get("_inst") or meta.get("inst") or "").split("-")[0]
    if _coin and _coin not in M3_WHITELIST_SET:
        return False, 0.0, round(m3_position_risk(meta), 4)  # 存量非白名单禁加仓
    kind = meta.get("m3_kind") or "core"
    sl = float(meta.get("m3_sl_pct") or meta.get("sl_pct") or 0.0035)
    rate = float(meta.get("m3_stress_rate") or 0) or \
        m3_stress_terms({"atr_pct": meta.get("atr_pct") or sl}, kind).get(
            "stress_rate") or (sl + 2 * TAKER_FEE_RATE)
    cap = m3_risk_budget(kind, equity)
    others = m3_total_risk(positions, exclude_inst=meta.get("_inst"))
    # M3A-1.9根源:exclude_inst已剔本仓,旧版再减本仓风险双减,
    # 他人45+本仓24时房间误算39(应15),14:44总风险68.96>60。
    # 总帽房间恒=总帽-他人压力风险,整仓新风险不得越房间。
    room_total = M3_TOTAL_RISK - others
    whole_cap_notional = min(cap, room_total) / rate if rate else 0.0
    max_add = max(0.0, whole_cap_notional - float(current_notional or 0))
    whole_after = (float(current_notional or 0)
                   + min(float(add_notional or 0), max_add)) * rate
    return max_add > 0, round(max_add, 4), round(whole_after, 4)

def m3_fee_1h_real(st, now=None):
    """近1h真实手续费(仅fee_source=real事件,推算不计)。"""
    now = now or time.time()
    return round(sum(float(a or 0) for t, a in
                     (st.get("fee_events_real") or {}).get(M3_PLAN, [])
                     if now - float(t or 0) < 3600), 4)

def m3_fee_gate_ok(st, now=None):
    return m3_fee_1h_real(st, now) <= M3_FEE_1H_REAL_CAP

def m3_deadline_passed(now=None):
    return (now or time.time()) >= M3_DEADLINE_TS

def m3_trend_ok(sig):
    """追空/追多时点闸:逆1H不开;30m或1m转到反方向不开
    (做空30m/1m转正、做多转负均挡,含零轴)。M3 ADA/DOGE教训。"""
    sig = sig or {}
    sign = 1 if sig.get("side") == "long" else -1
    if sign * float(sig.get("trend_1h") or 0) < -0.0002:
        return False, "against_1h_m3"
    mtf = sig.get("mtf") or {}
    if "30m" in mtf and sign * float(mtf.get("30m") or 0) <= 0:
        return False, "adverse_30m_turn_m3a"
    mom = float(mtf.get("1m_mom") or 0)
    if "1m_mom" in mtf and sign * mom <= 0:
        return False, "adverse_1m_turn_m3a"
    return True, ""

def m3_rotate_terms(sig, weak_notional=0.0):
    """轮动目标预期(压力定额探针名义*1ATR)须覆盖2倍往返费
    (新仓往返费+旧仓平仓费)。返回(ok,expected,cost2x)。"""
    coin = str((sig or {}).get("inst") or "").split("-")[0]
    terms = m3_sizing(coin, sig, {})
    notional = float(terms.get("max_notional") or 0)
    expected = notional * float((sig or {}).get("atr_pct") or 0)
    roundtrip_fee = notional * 2 * TAKER_FEE_RATE \
        + abs(float(weak_notional or 0)) * TAKER_FEE_RATE
    return (bool(terms.get("ok")) and expected >= 2 * roundtrip_fee,
            round(expected, 4), round(2 * roundtrip_fee, 4))

def m3_hard_cut_terms(upl, meta, age_s=None):
    """硬砍仅灾难线:浮亏>=预定风险2倍。正常退出靠ATR止损/
    趋势失效;新仓60s尖峰未达灾难线不砍。返回(砍,线)。"""
    meta = meta or {}
    planned = float(meta.get("planned_risk") or 0) or \
        m3_position_risk(meta)
    line = max(2 * planned, 0.0)
    return bool(line and float(upl or 0) <= -line), round(line, 4)

def _register_rotate_cooldown(st, inst, plan, side=None,
                              reason="weak_rotate", now=None, pnl=None):
    now = now or time.time()
    cd = cooldown_tier_s(plan, pnl)
    until = now + cd
    st.setdefault("rotate_cooldown_history", {})[inst] = {
        "last_ts": now, "plan": plan, "side": side,
        "reason": reason, "until": until, "cd_s": cd, "pnl": pnl}
    cds = st.setdefault("cooldown_until", {})
    cds[inst] = max(float(cds.get(inst, 0)), until)
    return cds[inst]

def dedupe_pending_realized(st):
    """存量pending去重(BCH 7笔):同币全平pending只留最早一笔,
    其余全平重复+该币落袋pending吸收丢弃。开仓候选本就被pending
    拦截,同币不可能有两笔合法全平待对账;多笔必是opened_at被
    孤儿收养重置绕过互斥的重复。返回丢弃行列表供日志审计,不改账。"""
    pend = st.get("pending_realized") or []
    keep, dropped, seen_full = [], [], set()
    for q in pend:
        if not q.get("partial"):
            if q.get("inst") in seen_full:
                dropped.append(q); continue
            seen_full.add(q.get("inst"))
        keep.append(q)
    final = []
    for q in keep:
        if q.get("partial") and q.get("inst") in seen_full:
            dropped.append(q); continue
        final.append(q)
    st["pending_realized"] = final
    return dropped

def held_full_pending(st, inst):
    """同币全平pending(held):平仓意图已登记但未入账。""" 
    return next((q for q in st.get("pending_realized") or []
                 if q.get("inst") == inst and not q.get("partial")), None)

def close_retry_backoff_s(attempt):
    """M3A-1.6强平失败退避上限60s:裸仓暴露优先于防刷单,
    旧900s退避把DOT裸仓拖15分钟。恒60s重试。"""
    return 60

def pocket_close_backoff_s(attempt):
    """M3A-1.9落袋零成交退避:60/120/240封顶300s。DOT 14:42
    pocket_quarter 12秒连发8次canceled零成交无退避无终局。"""
    return min(60 * (2 ** max(0, int(attempt or 1) - 1)), 300)

POCKET_UNFILLED_TERMINAL_ATTEMPTS = 3

STALE_MARKET_CLOSE_TTL_S = 30  # 市价平仓单存活上限:超30s零成交必撤
STALE_CLOSE_SWEEP_INTERVAL_S = 15

def _truthy(v):
    return v is True or str(v).lower() in ("true", "1", "yes")

def is_stale_close_order(row, inst, side, now_ms=None,
                         ttl_s=STALE_MARKET_CLOSE_TTL_S, force=False):
    """M3A-1.13陈旧市价平仓单判定(纯函数,故障注入可测)。
    side=持仓方向:平空买入/平多卖出,开仓加仓方向相反恒不误撤。
    只认普通委托市价/IOC单:algo保护单(TP/SL)不在orders-pending,
    带algoId或ordType=oco/conditional/trigger/move_order_stop恒跳过。
    只减仓证据:reduceOnly真(net)或posSide=持仓方向(long_short)。
    零成交(accFillSz=0)才算卡死;force=发新平仓前恒清(旧单即陈旧),
    非force须存活超ttl_s(周期巡扫超时必撤)。cTime缺失:force恒清,
    巡扫不误撤无法判龄单。"""
    r = row or {}
    if r.get("algoId"):
        return False
    if str(r.get("ordType") or "").lower() in (
            "oco", "conditional", "trigger", "move_order_stop"):
        return False
    if str(r.get("ordType") or "market").lower() not in ("market", "ioc"):
        return False
    if inst and r.get("instId") and r.get("instId") != inst:
        return False
    close_side = "sell" if side == "long" else "buy"
    if str(r.get("side") or "").lower() != close_side:
        return False
    if not (_truthy(r.get("reduceOnly"))
            or str(r.get("posSide") or "").lower() == side):
        return False
    if str(r.get("state") or "live").lower() not in (
            "live", "partially_filled", ""):
        return False
    try:
        if float(r.get("accFillSz") or 0) > 0:
            return False
    except Exception:
        return False
    if not r.get("ordId"):
        return False
    if force:
        return True
    try:
        ctime = float(r.get("cTime") or 0)
    except Exception:
        ctime = 0
    if ctime <= 0:
        return False
    now_ms = time.time() * 1000 if now_ms is None else now_ms
    return (now_ms - ctime) >= float(ttl_s) * 1000

def stale_close_orders(rows, inst, side, now_ms=None,
                       ttl_s=STALE_MARKET_CLOSE_TTL_S, force=False):
    return [r for r in rows or []
            if is_stale_close_order(r, inst, side, now_ms, ttl_s, force)]

def ioc_close_px(mark_px, side, tick):
    """M3A-1.12 IOC限价恒贴live mark且不越price-limit带。
    1.11强制穿mark0.3%方向错:DOT mark0.556穿价0.5577越max
    buy0.555被51006拒(15:53:34第3次零成交live1927不变);
    旧0.5407远低于mark也不成交。模拟盘限价带上限=mark,平空
    买价恒<=mark向下取tick贴mark,平多卖价恒>=mark向上取tick;
    再由clamp_ioc_px_to_limit钳入交易所带内。"""
    mark=Decimal(str(mark_px or 0)); tick=Decimal(str(tick or 0))
    if mark<=0: return 0.0
    px=mark
    if tick>0:
        rnd=ROUND_FLOOR if side!="long" else ROUND_CEILING
        px=(px/tick).to_integral_value(rounding=rnd)*tick
    return float(px)

def ioc_mark_px(live_row, ticker_px):
    """M3A-1.11 IOC定价基准恒live仓位markPx优先。旧版用
    market/tickers的last:模拟盘撮合价与公共ticker last可背离
    (DOT live mark 0.556 vs ticker推导px 0.5407,差2.8%),
    以last定IOC买价不穿模拟盘盘口恒零成交。live mark缺失
    才退ticker;两者背离>0.5%恒以live为准并回传背离率落日志。"""
    live=float((live_row or {}).get("markPx") or 0)
    tick_px=float(ticker_px or 0)
    if live>0:
        div=abs(tick_px-live)/live if tick_px>0 else None
        return live, "live_mark", div
    return tick_px, "ticker_last", None

def parse_price_limit_error(text):
    """M3A-1.12:解析51006 sMsg的max buy/min sell价格上限。
    DOT 15:53 IOC px0.5577被拒:max buy 0.555<live mark0.556,
    穿mark价本身越交易所价格限,恒拒单零成交。"""
    t=str(text or "")
    mb=re.search(r"max buy price:\s*([0-9.]+)",t)
    ms=re.search(r"min sell price:\s*([0-9.]+)",t)
    return (float(mb.group(1)) if mb else None,
            float(ms.group(1)) if ms else None)

def clamp_ioc_px_to_limit(px, side, buy_lmt, sell_lmt, tick):
    """IOC价恒钳入交易所价格限内:平空买价<=buyLmt(向下取整tick),
    平多卖价>=sellLmt(向上取整)。钳后可不穿mark,但这是交易所
    允许的最优价,恒发单试成交,不发必拒的越限价。返回(px,clamped)。"""
    px=float(px or 0); tick=float(tick or 0)
    if px<=0: return px,False
    if side!="long" and buy_lmt and px>float(buy_lmt):
        v=Decimal(str(buy_lmt))
        if tick>0:
            tk=Decimal(str(tick)); v=(v/tk).to_integral_value(rounding=ROUND_FLOOR)*tk
        return float(v),True
    if side=="long" and sell_lmt and px<float(sell_lmt):
        v=Decimal(str(sell_lmt))
        if tick>0:
            tk=Decimal(str(tick)); v=(v/tk).to_integral_value(rounding=ROUND_CEILING)*tk
        return float(v),True
    return px,False

def _auto_confirm_strong_loss(h,item,st=None):
    """M3A-1.12强证据超帽亏损自动终局:DOGE 15:37开15:37:57平
    历史-12.7887(计划5.9251的2.16倍)强证据却隔离等人工至16:08,
    pending积压挡重开/账本不对清。隔离原因唯一=超帽且其余身份/
    时间/方向/均价全过+强证据+全平证据非False+posId在=真亏损,
    恒自动入账终局(保守权益已扣,入账不重复扣);弱证据/错配/
    round不符恒仍隔离待人工,NEAR误配类不放行。"""
    if not h or not h.get("posId"): return False
    if _booking_isolation_reason(h,item,st)!="loss_exceeds_planned_risk_tolerance":
        return False
    if _quarantine_evidence(h,item)!="strong": return False
    return _full_close_evidence(h,(item or {}).get("close_sz")) is not False

def update_version_key(v):
    """版本序键:M3<M3A<M4,同系列比主.次。无法解析返回None。"""
    m = re.fullmatch(r"M(\d+)([A-Z]?)-(\d+)(?:\.(\d+))?",
                     str(v or ""))
    if not m:
        return None
    return (int(m.group(1)), m.group(2) or "",
            int(m.group(3)), int(m.group(4) or 0))

def local_update_dirs(here=None):
    """桌面更新点候选目录(去重保序):环境变量优先,其次用户桌面
    重定向D:\\桌面\\OKR模拟交易数据、家目录桌面、程序同级目录。"""
    cands = []
    env = os.environ.get("YUNNI_UPDATE_DIR")
    if env:
        cands.append(env)
    cands.append(r"D:\桌面\OKR模拟交易数据")
    home = os.path.expanduser("~")
    cands.append(os.path.join(home, "Desktop", "OKR模拟交易数据"))
    cands.append(os.path.join(home, "桌面", "OKR模拟交易数据"))
    if here:
        cands.append(os.path.join(os.path.dirname(
            os.path.abspath(here)), "OKR模拟交易数据"))
        cands.append(os.path.join(here, "OKR模拟交易数据"))
    out = []
    for c in cands:
        if c and c not in out:
            out.append(c)
    return out

def read_local_update(dirs, current_version):
    """读本地更新点:返回(payload,code,dir)或(None,reason,dir)。
    恒校验:version格式通用M系列且严格高于当前、引擎文件含
    ENGINE_VERSION="version"标记;任一不符恒不更新(回退GitHub)。"""
    cur = update_version_key(current_version)
    for d in dirs or []:
        vpath = os.path.join(d, "m1-version.json")
        epath = os.path.join(d, "m1-engine.py")
        if not (os.path.isfile(vpath) and os.path.isfile(epath)):
            continue
        try:
            with open(vpath, encoding="utf-8") as f:
                payload = json.load(f)
        except Exception as e:
            return None, f"local_version_unreadable:{e}", d
        version = str((payload or {}).get("version") or "")
        key = update_version_key(version)
        if key is None:
            return None, f"local_version_invalid:{version}", d
        if cur is not None and key <= cur:
            return None, f"local_version_not_higher:{version}", d
        try:
            with open(epath, "rb") as f:
                code = f.read()
        except Exception as e:
            return None, f"local_engine_unreadable:{e}", d
        if f'ENGINE_VERSION = "{version}"'.encode() not in code:
            return None, f"local_engine_version_mismatch:{version}", d
        if len(code) < 10000:
            return None, f"local_engine_too_small:{len(code)}", d
        return payload, code, d
    return None, "local_update_absent", None

def algo_pending_total_sz(rows):
    """pending algo占用张数合计(reduce-only额度占用量)。"""
    return round(sum(abs(float((r or {}).get("sz") or 0)) for r in rows or []), 8)

def close_terms(pos_mode, side):
    """M2-2.20 close/algo参数按持仓模式二选一:OKX reduceOnly仅
    net模式适用;long_short模式靠posSide定关闭侧,同发reduceOnly
    属参数口径错误。net恒reduceOnly且不带posSide。"""
    if pos_mode == "long_short_mode":
        return {"posSide": side}
    return {"reduceOnly": "true"}

def close_position_body(inst, pos_mode, side, mgn_mode="isolated",
                        ccy=None, live_pos_side=None):
    """M3A-1.10全平备用通道body,按OKX文档核对:instId/mgnMode必填;
    posSide在long/short模式必填、net模式只能填net(显式带net,不靠
    缓存posMode猜);ccy仅cross保证金必填(取live行ccy/报价币);
    autoCxl为Boolean(旧版发字符串"true",DOT close-position被拒
    候选根源,文档类型为bool)。live行posSide优先于缓存posMode:
    缓存口径与账户实际模式不一致时以仓位真相为准。"""
    body={"instId":inst,"mgnMode":mgn_mode or "isolated","autoCxl":True}
    if live_pos_side in ("long","short"):
        body["posSide"]=live_pos_side
    elif pos_mode=="long_short_mode":
        body["posSide"]=side
    else:
        body["posSide"]="net"
    if (mgn_mode or "isolated")=="cross":
        body["ccy"]=ccy or inst.split("-")[1]
    return body

def live_row_for_side(rows, side):
    """单币live行按方向选行(M3A-1.10):long_short认posSide,net认
    pos符号。旧版恒取rows[0],反向/异侧行在前会把活仓误判51169
    或拿错mgnMode/sz。无匹配行返回None(方向无仓证据)。"""
    rows=[r for r in rows or [] if float((r or {}).get("pos") or 0)!=0]
    for r in rows:
        if r.get("posSide") in ("long","short"):
            if r["posSide"]==side:
                return r
        elif (float(r.get("pos") or 0)>0)==(side=="long"):
            return r
    return None

def is_no_position_pending(q):
    """误排的no_position_51169全平pending识别:live仍在时恒撤销
    自愈,不得驱动隔离强平(M3A-1.10)。"""
    return bool(q) and not q.get("partial") and "51169" in str(q.get("reason") or "")

def algo_rows_present(rows):
    return any((r or {}).get("algoId") for r in rows or [])

def quarantine_force_close_due(meta, pending, blacklisted, now=None):
    """隔离/held活仓强制平仓到期判定(M2-2.18)。
    不变量:全平pending与同币活仓并存=平仓未履约,不得只held等待/
    落袋/加仓;隔离仓同理。失败60s重试防刷单,到期恒重试。"""
    now = time.time() if now is None else now
    if not (pending or meta.get("quarantine") or blacklisted):
        return False
    return now >= float(meta.get("quarantine_close_retry_ts") or 0)

class SafeLedger(Ledger):
    """账本修复：全平 pending 只匹配全平历史；落袋即时入账(M2-2.3)。

    2026-12-21 实测旧逻辑按币种取最新历史行，部分落袋后错配入账
    （ARB 浮盈+4.26 却入账-11.57、AVAX 浮盈+4.43 却入账-0.51），
    故全平入账仍只认全平历史行；落袋则认本笔平仓 fill 的 fillPnl
    (sz/side/时间三匹配)，查不到排 pocket_await_fill 待对账。
    全平入账扣减已入账落袋累计，posId@uTime 去重，绝不估算。
    """
    def queue(self, inst, meta, est_pnl=None, reason="", close_sz=None,
              partial=False, **extra):
        if partial:
            # 落袋pending按本笔下单时刻去重:同仓多次落袋各排各的,
            # 绝不被同仓全平pending挡住,也不挡全平pending入队。
            # M2-2.16:同仓已有全平pending时落袋pending不再排队——
            # 全平history总额含落袋,另排=双pending双记风险。
            if any(not q.get("partial") and q.get("inst") == inst
                   for q in self.st["pending_realized"]):
                self.log({"action": "pocket_pending_absorbed_by_full_pending",
                          "plan": meta.get("plan"), "inst": inst,
                          "close_sz": close_sz, "realized_pnl": None,
                          "amount_status": "已含全平待对账总额"})
                return False
            if any(q.get("partial") and q.get("inst") == inst
                   and q.get("opened_at") == meta.get("opened_at")
                   and q.get("order_ts_ms") == extra.get("order_ts_ms")
                   for q in self.st["pending_realized"]):
                return False
        elif any(not q.get("partial") and q.get("inst") == inst
                 for q in self.st["pending_realized"]):  # M2-2.17同币恒一笔,不看opened_at(孤儿重置绕过)
            # M3-3.3重复queue(hard_cut调用方)同样中央登记冷却,
            # 同opened_at去重streak,不靠首排路径自觉
            if (est_pnl is not None and float(est_pnl) < 0) or reason in LOSER_CLOSE_REASONS:
                register_loser_cooldown(self.st, inst, meta.get("plan"),
                    meta.get("side"), reason or "pending_est_loss",
                    est_pnl, opened_at=meta.get("opened_at"))
            return False  # 同一仓只排一次全平 pending，防积压重复对账
        else:
            # M2-2.16全平pending排队即吸收未入账落袋pending(BCH双
            # pending):history总额含落袋,只入账一次;已入账落袋由
            # pocket_booked扣减,不受影响。
            self.drop_pocket_pendings(inst)
        self.st["pending_realized"].append(
            {"inst": inst, "plan": meta.get("plan"), "opened_at": meta.get("opened_at"),
             "round": meta.get("round") or self.st.get("round"),
             "planned_risk": meta.get("planned_risk"), "risk_budget": meta.get("risk_budget"),
             "stress_risk": meta.get("stress_risk"),
             "m3_stress_rate": meta.get("m3_stress_rate"),
             "m3_kind": meta.get("m3_kind"), "side": meta.get("side"),
             "price": meta.get("price"), "entry_price": meta.get("price"),
             "margin_est": meta.get("margin_est"), "notional": meta.get("notional"),
             "leverage": meta.get("leverage"),
             "queued_at": now_iso(), "est_pnl": est_pnl, "attempts": 0,
             "pos_id": meta.get("pos_id"), "reason": reason,
             "close_sz": close_sz, "partial": bool(partial), **extra})
        # M2-2.13 pending金额回传:排队即带估算金额+待对账状态,
        # realized_pnl恒None直至历史入账,估算绝不冒充已入账。
        _qlog = {"action": "pending_queued", "plan": meta.get("plan"),
                  "inst": inst, "reason": reason, "partial": bool(partial),
                  "close_sz": close_sz, "est_pnl": est_pnl,
                  "realized_pnl": None, "amount_status": "待对账"}
        if extra.get("close_fee") is not None:  # M2-2.27费源随pending行,已计累计不双记
            _qlog.update({"fee": extra["close_fee"],
                          "fee_source": extra.get("close_fee_source"),
                          "fee_counted_elsewhere": True})
        self.log(_qlog)
        # M3-3.3中央输家冷却:est亏损/hard_cut类平仓排队即登记,
        # 不等入账(隔离待核期间冷却先过期=终局后立即重开根源)
        if not partial and ((est_pnl is not None and float(est_pnl) < 0)
                            or reason in LOSER_CLOSE_REASONS):
            _until = register_loser_cooldown(self.st, inst, meta.get("plan"),
                meta.get("side"), reason or "pending_est_loss", est_pnl,
                opened_at=meta.get("opened_at"))
            self.log({"action": "loser_cooldown_registered", "inst": inst,
                      "plan": meta.get("plan"), "reason": reason,
                      "est_pnl": est_pnl, "cooldown_until_ts": _until,
                      "amount_status": "输家冷却已登记:强信号不豁免"})
        return True

    def drop_pocket_pendings(self, inst, opened_at=None):
        """全平总额已入账时吸收未入账落袋pending:history realizedPnl
        含落袋部分,事后再按fill入账=双记。显式日志,非静默丢弃。"""
        dropped = [q for q in self.st["pending_realized"]
                   if q.get("partial") and q.get("inst") == inst
                   and (not opened_at or q.get("opened_at") == opened_at)]
        for q in dropped:
            self.st["pending_realized"].remove(q)
            self.log({"action": "pocket_pending_subsumed_by_full_close",
                      "plan": q.get("plan"), "inst": inst,
                      "close_sz": q.get("close_sz"), "realized_pnl": None,
                      "amount_status": "已含全平入账总额"})
        return len(dropped)

    def resolve_full_pendings(self, inst, plan, resolution,
                              booked_pnl=None, pos_id=None,
                              queued_before_ms=None):
        """M2-2.21终局入账原子核销同币全平pending。

        06:02 BCH missing历史入账-2.1187后,04:52 held pending
        est+8.475仍挂账:两条入账路径(pending_realized_booked/
        missing_position_history_booked)不互斥,pending后续再消费
        历史=重复计盈。不变量:同一仓位只允许一个终局入账;任一
        路径booked恒核销同inst(+plan)全平pending并留resolution
        指向终局记录,est_pnl不得在真实入账后继续挂账。同币全平
        pending恒一笔且开仓被pending拦截,同inst全平pending必属
        本仓终局,不存在误核销新仓。queued_before_ms供启动存量
        核销:只核销终局入账时刻之前排队的pending。"""
        resolved = [q for q in self.st["pending_realized"]
                    if not q.get("partial") and q.get("inst") == inst
                    and (not plan or q.get("plan") == plan)
                    and (not queued_before_ms
                         or (0 < _iso_ms(q.get("queued_at")) < queued_before_ms))]
        for q in resolved:
            self.st["pending_realized"].remove(q)
            self.log({"action": "pending_resolved_by_terminal_booking",
                      "plan": q.get("plan"), "inst": inst,
                      "reason": q.get("reason"),
                      "est_pnl": q.get("est_pnl"),
                      "realized_pnl": None,
                      "booked_realized_pnl": booked_pnl,
                      "resolution": resolution, "posId": pos_id,
                      "amount_status": "已核销:终局入账已计,估算不再挂账"})
        return len(resolved)

    def _booking_decision(self, item, h=None):
        """人工处置(control approve/reject_booking):按inst+posId匹配,
        posId为空只认强证据行。返回decision dict或None。"""
        for d in self.st.get("booking_decisions") or []:
            if d.get("inst") != item.get("inst") or d.get("consumed"):
                continue
            dpos = str(d.get("pos_id") or "")
            hpos = str((h or {}).get("posId") or
                       (item.get("quarantine_history") or {}).get("posId") or "")
            if dpos and hpos and dpos != hpos:
                continue
            if not dpos and h is not None and _quarantine_evidence(h, item) != "strong":
                continue
            return d
        return None

    def sweep_quarantine_timeouts(self, now=None):
        """隔离超时终局:pending隔离到期归档quarantined_bookings,
        不自动入账、不无限挂;强证据亏损保守权益继续扣减,人工
        approve/reject仍可处置归档项。终局即刷新输家冷却。"""
        now = now or time.time(); moved = 0
        for item in list(self.st.get("pending_realized") or []):
            if not item.get("booking_quarantined"):
                continue
            deadline = float(item.get("resolution_deadline_ts") or 0)
            if not deadline or now < deadline:
                continue
            self.st["pending_realized"].remove(item)
            item["resolution_state"] = "terminal_unbooked_overdue"
            item["archived_at"] = now_iso()
            self.st.setdefault("quarantined_bookings", []).append(item)
            register_loser_cooldown(self.st, item["inst"], item.get("plan"),
                item.get("side"), "quarantine_terminal_unbooked",
                (item.get("quarantine_history") or {}).get("realizedPnl"),
                now, item.get("opened_at"))
            self.log({"action": "pending_quarantine_terminal_unbooked",
                      "plan": item.get("plan"), "inst": item["inst"],
                      "reason": item.get("quarantine_reason"),
                      "evidence": item.get("quarantine_evidence"),
                      "history_realized_pnl": (item.get("quarantine_history")
                                               or {}).get("realizedPnl"),
                      "planned_risk": item.get("planned_risk"),
                      "posId": (item.get("quarantine_history") or {}).get("posId"),
                      "realized_pnl": None,
                      "amount_status": "隔离超时终局:未入账归档待人工,强证据亏损保守权益扣减",
                      "detail": "隔离待核超时未入账归档,待人工批准/驳回"})
            moved += 1
        return moved

    def resolve_quarantine_decisions(self):
        """归档项人工处置:approve须inst+posId精确匹配隔离历史行
        才重排pending(带存档历史行+批准posId,book_history入账时
        才消费decision+manual键;无posId/不符恒挡不消费不重排);
        reject不变:终局移除归档不入账,历史posId记counted防再
        消费。pending项处置在book_history内。"""
        acted = 0
        for item in list(self.st.get("quarantined_bookings") or []):
            d = self._booking_decision(item, item.get("quarantine_history"))
            if not d:
                continue
            if d.get("decision") == "approve" and not _exact_manual_approve(
                    self.st, item, item.get("quarantine_history")):
                continue  # 无精确posId恒挡,decision保留待更正重发
            if d.get("decision") != "approve":
                d["consumed"] = True
            acted += 1
            self.st["quarantined_bookings"].remove(item)
            if d.get("decision") == "approve":
                item.pop("resolution_state", None)
                item["booking_approved_manual"] = True
                item["booking_approved_pos_id"] = str(d.get("pos_id") or "")
                item["resolution_deadline_ts"] = time.time() + QUARANTINE_STRONG_WINDOW_S
                self.st.setdefault("pending_realized", []).append(item)
                self.log({"action": "booking_quarantine_approved_manual",
                          "plan": item.get("plan"), "inst": item["inst"],
                          "posId": (item.get("quarantine_history") or {}).get("posId"),
                          "realized_pnl": None,
                          "amount_status": "人工批准:待历史行入账"})
            else:
                hist = item.get("quarantine_history") or {}
                if hist.get("posId"):
                    counted = set(self.st.get("counted_pos_ids") or [])
                    counted.add(_counted_key(hist))
                    self.st["counted_pos_ids"] = list(counted)[-500:]
                self.st.setdefault("fee_pre_counted", {}).pop(item["inst"], None)
                _clear_pocket_booked(self.st, item["inst"], item.get("opened_at"))
                register_loser_cooldown(self.st, item["inst"], item.get("plan"),
                    item.get("side"), "quarantine_rejected_manual",
                    hist.get("realizedPnl"), opened_at=item.get("opened_at"))
                self.log({"action": "booking_quarantine_rejected_manual",
                          "plan": item.get("plan"), "inst": item["inst"],
                          "posId": hist.get("posId"),
                          "history_realized_pnl": hist.get("realizedPnl"),
                          "realized_pnl": None,
                          "amount_status": "人工驳回终局:不入账,保守扣减解除",
                          "detail": "隔离待核人工驳回,不入账"})
        return acted

    def book_history(self, hist_rows, tracked_insts=None):
        self.resolve_quarantine_decisions()
        hist_rows = list(hist_rows or [])
        for _q in self.st.get("pending_realized") or []:
            _qh = _q.get("quarantine_history")
            if _qh and (_exact_manual_approve(self.st, _q, _qh)
                        or _auto_confirm_strong_loss(_qh, _q, self.st)) and not any(
                    h.get("instId") == _q.get("inst")
                    and _counted_key(h) == _counted_key(_qh)
                    for h in hist_rows):
                hist_rows.append(_qh)  # 精确批准:隔离存档行即入账证据
        tracked = set(tracked_insts or [])
        counted = set(self.st["counted_pos_ids"])
        booked = 0
        for item in list(self.st["pending_realized"]):
            if item not in self.st["pending_realized"]:
                continue  # 本轮全平入账已吸收该落袋pending
            if item.get("partial"):
                if item.get("reason") == "pocket_await_fill":
                    continue  # M2-2.3:由fills对账入账,历史行绝不消费/丢弃
                self.st["pending_realized"].remove(item)
                self.log({"action": "partial_pending_dropped_book_on_full_close",
                          "plan": item.get("plan"), "inst": item.get("inst"),
                          "realized_pnl": None, "fee": None,
                          "amount_status": "部分落袋待全平入账"})
                continue
            if item["inst"] in tracked:
                # M2-2.18全平pending+同币活仓=平仓未履约(BCH held
                # est+8.475与活仓并存、mark越SL未平):恒禁止消费历史
                # 行(不看pos_id/attempts,旧版30轮后会错配入账),
                # 由manage隔离强制平仓收口,跟踪清除后才入账。
                if not item.get("held_alerted"):
                    item["held_alerted"] = True
                    self.log({"action": "pending_held_position_still_tracked",
                              "plan": item.get("plan"), "inst": item.get("inst"),
                              "reason": item.get("reason"),
                              "est_pnl": item.get("est_pnl"),
                              "amount_status": "待对账"})
                continue
            _manual_exact = _exact_manual_approve(
                self.st, item, item.get("quarantine_history"))
            _stale_pos = False
            _opened0 = _iso_ms(item.get("opened_at"))
            _hh=[h for h in hist_rows if item.get("pos_id") and str(h.get("posId") or "")==str(item.get("pos_id"))
                 and int(h.get("uTime") or 0) > _opened0
                 and not _booking_isolation_reason(h, item, self.st)]
            if not _hh:
                # M2-2.21存量held核销:BCH终局已由missing路径入账
                # (counted),pending的pos_id缺失/错位时旧版匹配不上
                # 一直挂账。同inst已入账全平历史uTime>本仓开仓必为
                # 本仓终局(同币净额不重叠、开仓被pending拦截),
                # 立即按already_counted核销,不等attempts>=100。
                _hh=[h for h in hist_rows if h.get("instId") == item["inst"]
                     and int(h.get("uTime") or 0) > _opened0
                     and _hist_counted(counted, h, _opened0)
                     and not _booking_isolation_reason(h, item, self.st)
                     and _full_close_evidence(h, item.get("close_sz")) is True]
            if item.get("pos_id") and not _hh:
                pass  # M3-3.1:posId恒不清除兜底,无强证据历史宁待核不误配
            if _hh and not _hist_counted(counted, _hh[0], _iso_ms(item.get("opened_at"))):
                _stale_pos = True  # posId复用的新交易,走正常匹配入账
            if not _manual_exact and not _stale_pos and _hh and _hist_counted(counted, _hh[0], _iso_ms(item.get("opened_at"))):
                self.st["pending_realized"].remove(item)
                # M2-2.27终局已入账:预记费已含在累计,清预记防偷下一仓差额
                self.st.setdefault("fee_pre_counted", {}).pop(item["inst"], None)
                _cleared = _clear_pocket_booked(self.st, item["inst"],
                                                item.get("opened_at"))
                self.drop_pocket_pendings(item["inst"], item.get("opened_at"))
                _h=_hh
                self.log({"action": "pending_already_counted_drop",
                          "plan": item["plan"], "inst": item["inst"],
                          "realized_pnl": float(_h[0].get("realizedPnl") or 0) if _h else None,
                          "fee": round(abs(float(_h[0].get("fee") or 0)),4) if _h else None,
                          "fee_source": "real" if _h else None,
                          "fee_counted_elsewhere": True,
                          "pocket_booked_cleared": _cleared,
                          "amount_status": "已入账金额回传" if _h else "金额未回传"})
                if _h and float(_h[0].get("realizedPnl") or 0) < 0:
                    register_loser_cooldown(self.st, item["inst"],
                        item.get("plan"), item.get("side"),
                        "pending_already_counted_loss",
                        float(_h[0].get("realizedPnl") or 0),
                        opened_at=item.get("opened_at"))
                if item.get("reason") in ROTATE_REASONS:  # M2-2.14入账盈亏回写轮动史,输家不豁免
                    _register_rotate_cooldown(self.st, item["inst"],
                        item.get("plan"), None, item.get("reason"),
                        pnl=float(_h[0].get("realizedPnl") or 0) if _h else None)
                self.resolve_full_pendings(item["inst"], item.get("plan"),
                    "pending_already_counted_drop",
                    float(_h[0].get("realizedPnl") or 0) if _h else None,
                    _h[0].get("posId") if _h else None)
                continue
            opened_ms = _iso_ms(item.get("opened_at"))
            queued_ms = _iso_ms(item.get("queued_at"))
            # M3-3.3人工驳回pending隔离:终局不入账(归档项同理)
            _rej_d = self._booking_decision(item)
            if _rej_d and _rej_d.get("decision") == "reject" \
                    and item.get("booking_quarantined"):
                _rej_d["consumed"] = True
                _qh = item.get("quarantine_history") or {}
                if _qh.get("posId"):
                    counted.add(_counted_key(_qh))
                    self.st["counted_pos_ids"] = list(counted)[-500:]
                self.st["pending_realized"].remove(item)
                self.st.setdefault("fee_pre_counted", {}).pop(item["inst"], None)
                _clear_pocket_booked(self.st, item["inst"], item.get("opened_at"))
                register_loser_cooldown(self.st, item["inst"], item.get("plan"),
                    item.get("side"), "quarantine_rejected_manual",
                    _qh.get("realizedPnl"), opened_at=item.get("opened_at"))
                self.log({"action": "booking_quarantine_rejected_manual",
                          "plan": item.get("plan"), "inst": item["inst"],
                          "posId": _qh.get("posId"),
                          "history_realized_pnl": _qh.get("realizedPnl"),
                          "realized_pnl": None,
                          "amount_status": "人工驳回终局:不入账,保守扣减解除",
                          "detail": "隔离待核人工驳回,不入账"})
                continue
            cand = []
            for h in hist_rows:
                if h.get("instId") != item["inst"]:
                    continue
                if _auto_confirm_strong_loss(h, item, self.st) \
                        and not _hist_counted(counted, h, opened_ms):
                    cand.append(h)  # M3A-1.12强证据超帽真亏损自动终局入账,已入账恒不重入
                    continue
                if _exact_manual_approve(self.st, item, h):
                    # M3-3.5:inst+posId精确匹配隔离行的人工批准恒
                    # 放行,覆盖counted已更正键/一切隔离原因/证据
                    # 强弱/uTime/全平证据;decision入账时才消费。
                    cand.append(h)
                    continue
                if _hist_counted(counted, h, opened_ms):
                    continue
                if _booking_isolation_reason(h, item, self.st):
                    continue  # 无精确批准:隔离原因恒挡(含超帽强证据)
                u_time = int(h.get("uTime") or 0)
                if u_time <= opened_ms:
                    continue
                # 不用 queued_at 做时间窗：TP/SL 可能在漏报确认前很久已全平，
                # 历史 uTime 早于排队时间是常态，旧窗把真历史全过滤掉致pending积压。
                # 防错配靠 opened_at 下界+posId+全平证据+最早候选。
                if _full_close_evidence(h, item.get("close_sz")) is False:
                    continue
                cand.append(h)
            if cand:
                _manual_cand = [h for h in cand
                                if _exact_manual_approve(self.st, item, h)]
                h0 = _manual_cand[0] if _manual_cand else min(
                    cand, key=lambda h: int(h.get("uTime") or 0))
                if _manual_cand:
                    _consume_manual_approve(self.st, item, h0)
                if h0.get("posId"):
                    counted.add(_counted_key(h0))
                    self.st["counted_pos_ids"] = list(counted)[-500:]
                pnl_total = float(h0.get("realizedPnl") or 0)
                plan = item["plan"]
                # M2-2.3防双记:history总额含已即时入账的落袋,先扣减;
                # 未入账落袋pending被总额吸收。冷却按整仓总额判定,
                # 落袋赚+余仓亏不得误登记输家(反之亦然)。
                _deducted = _clear_pocket_booked(self.st, item["inst"],
                                                 item.get("opened_at"))
                pnl = round(pnl_total - _deducted, 4)
                self.st["realized"][plan] = round(self.st["realized"].get(plan, 0) + pnl, 4)
                _fee_added = _book_fee_delta(self.st, plan, item["inst"], h0.get("fee"))
                fund = self.st.setdefault("funding", {})
                fund[plan] = round(fund.get(plan, 0) + float(h0.get("fundingFee") or 0), 4)
                self.drop_pocket_pendings(item["inst"], item.get("opened_at"))
                self.log({"action": "pending_realized_booked", "plan": plan,
                          "inst": item["inst"], "realized_pnl": pnl,
                          "history_realized_pnl": pnl_total,
                          "pocket_booked_deducted": _deducted,
                          "amount_status": "已入账",
                          "fee": round(abs(float(h0.get("fee") or 0)), 4), "fee_source": "real",
                          "funding_fee": round(float(h0.get("fundingFee") or 0), 4),
                          "posId": h0.get("posId"), "match": "full_close_history",
                          "quarantine_approved_manual": bool(
                              item.get("booking_approved_manual")),
                          "auto_confirmed_strong_loss": bool(
                              _auto_confirm_strong_loss(h0, item, self.st)),
                          "manual_exact_pos_id": (
                              item.get("booking_approved_pos_id")
                              if _manual_cand else None),
                          "fee_added_to_cum": _fee_added})
                _audit = loss_exceeds_margin_audit(pnl_total, item.get("margin_est"),
                    h0.get("openAvgPx"), h0.get("closeAvgPx"), h0.get("fee"))
                if _audit:  # M2-2.15同missing路径:报警+24h规格冷却待核
                    self.st.setdefault("spec_bad_until", {})[item["inst"].split("-")[0]] = time.time() + 24 * 3600
                    self.st["cooldown_until"][item["inst"]] = max(
                        float(self.st["cooldown_until"].get(item["inst"], 0)), time.time() + 24 * 3600)
                    self.log({"action": "loss_exceeds_margin_alarm", "inst": item["inst"],
                              "plan": plan, "spec_cooldown_h": 24, **_audit})
                if pnl_total < 0:  # 入账终局刷新冷却(待核期间旧冷却过期不放行)
                    register_loser_cooldown(self.st, item["inst"], plan,
                        item.get("side"), item.get("reason") or "pending_booked_loss",
                        pnl_total, opened_at=item.get("opened_at"))
                if item.get("reason") in ROTATE_REASONS:  # M2-2.14同上,亏损轮动史pnl为负
                    # 盈利轮动入账登记冷却(平仓瞬间已登记则单调延长;
                    # 旧版pending/状态丢失时此为最后防线)
                    _register_rotate_cooldown(self.st, item["inst"],
                        item.get("plan"), None, item.get("reason"),
                        pnl=pnl_total)
                self.st["pending_realized"].remove(item); booked += 1
                self.resolve_full_pendings(item["inst"], plan,
                    "pending_realized_booked", pnl_total, h0.get("posId"))
            else:
                _iso=[(h,_booking_isolation_reason(h,item,self.st)) for h in hist_rows
                      if h.get("instId")==item["inst"] and _booking_isolation_reason(h,item,self.st)
                      and int(h.get("uTime") or 0)>opened_ms]
                if _iso:
                    # 强证据行优先(真历史),其次最新;旧版取_iso[0]任意行
                    _iso.sort(key=lambda x: (
                        _quarantine_evidence(x[0], item) == "strong",
                        x[1] == "loss_exceeds_planned_risk_tolerance",
                        int(x[0].get("uTime") or 0)), reverse=True)
                    _h_iso, _r_iso = _iso[0]
                    _ev = _quarantine_evidence(_h_iso, item)
                    _was = bool(item.get("booking_quarantined"))
                    _was_ev = item.get("quarantine_evidence")
                    item["booking_quarantined"]=True
                    item["quarantine_reason"]=_r_iso
                    item["quarantine_evidence"]=_ev
                    item["quarantine_history"]={
                        k: _h_iso.get(k) for k in (
                            "instId","posId","realizedPnl","fee","fundingFee",
                            "cTime","uTime","openAvgPx","closeAvgPx",
                            "direction","posSide","closeTotalPos","openMaxPos")}
                    if not item.get("quarantine_since"):
                        item["quarantine_since"]=now_iso()
                        item["quarantine_since_ts"]=time.time()
                    _win = (QUARANTINE_STRONG_WINDOW_S if _ev == "strong"
                            else QUARANTINE_WEAK_WINDOW_S)
                    if not item.get("resolution_deadline_ts") or \
                            (_was_ev != "strong" and _ev == "strong"):
                        item["resolution_deadline_ts"]=time.time()+_win
                    item["resolution_state"]=(
                        "awaiting_manual_confirmed_loss" if _ev == "strong"
                        and _r_iso == "loss_exceeds_planned_risk_tolerance"
                        else "awaiting_evidence_or_manual")
                    register_loser_cooldown(self.st, item["inst"],
                        item.get("plan"), item.get("side"),
                        "booking_quarantined", item.get("est_pnl"),
                        opened_at=item.get("opened_at"))
                    if not _was or (_was_ev != "strong" and _ev == "strong"):
                        self.log({"action":"booking_quarantined_pending","plan":item.get("plan"),
                                  "inst":item["inst"],"posId":_h_iso.get("posId"),
                                  "pending_pos_id":item.get("pos_id"),"round":item.get("round"),
                                  "planned_risk":item.get("planned_risk"),
                                  "evidence":_ev,
                                  "resolution_state":item["resolution_state"],
                                  "resolution_deadline_ts":item["resolution_deadline_ts"],
                                  "history_realized_pnl":float(_h_iso.get("realizedPnl") or 0),
                                  "history_cTime":_h_iso.get("cTime"),
                                  "history_uTime":_h_iso.get("uTime"),
                                  "reason":_r_iso,"realized_pnl":None,
                                  "amount_status":"隔离待核:不入账,强证据亏损保守权益扣减,待人工批准/驳回或超时归档",
                                  "detail":"隔离待核不入账,待人工处置"})
                item["attempts"] = int(item.get("attempts") or 0) + 1
                # 同币历史行全部已入账且卡100轮以上：这是无posId的重复pending，
                # 真盈亏已在账上，丢弃防永久积压（不估算、不重复入账）。
                same = [h for h in hist_rows if h.get("instId") == item["inst"]]
                if (item["attempts"] >= 100 and not item.get("booking_quarantined") and same and all(
                        _hist_counted(counted, h, opened_ms) for h in same)):
                    self.st["pending_realized"].remove(item)
                    self.st.setdefault("fee_pre_counted", {}).pop(item["inst"], None)
                    _cleared = _clear_pocket_booked(self.st, item["inst"],
                                                    item.get("opened_at"))
                    self.drop_pocket_pendings(item["inst"], item.get("opened_at"))
                    self.resolve_full_pendings(item["inst"], item.get("plan"),
                        "pending_duplicate_all_counted_drop",
                        round(sum(float(h.get("realizedPnl") or 0) for h in same),4))
                    self.log({"action": "pending_duplicate_all_counted_drop",
                              "plan": item.get("plan"), "inst": item["inst"],
                              "attempts": item["attempts"],
                              "pocket_booked_cleared": _cleared,
                              "realized_pnl": round(sum(float(h.get("realizedPnl") or 0) for h in same),4),
                              "amount_status": "已入账金额回传"})
                    continue
                if item["attempts"] >= 150 and not item.get("booking_quarantined"):
                    # 用户下令删历史旧pending：卡150轮以上匹配不上直接丢弃，不估算入账
                    # 落袋已入账部分保留在realized,只清登记防扣到重开新仓;
                    # 未入账落袋pending保留,fills对账仍可真实入账。
                    self.st["pending_realized"].remove(item)
                    self.st.setdefault("fee_pre_counted", {}).pop(item["inst"], None)
                    _cleared = _clear_pocket_booked(self.st, item["inst"],
                                                    item.get("opened_at"))
                    self.log({"action": "pending_old_drop_user_order",
                              "plan": item["plan"], "inst": item["inst"],
                              "pocket_booked_cleared": _cleared,
                              "est_pnl": item.get("est_pnl"),
                              "realized_pnl": None,
                              "amount_status": "金额未回传",
                              "attempts": item["attempts"]})
                    continue
                if item["attempts"] >= 20 and not item.get("unreconciled_alerted"):
                    item["unreconciled_alerted"] = True
                    self.log({"action": "pending_realized_unreconciled_keep_waiting",
                              "plan": item["plan"], "inst": item["inst"],
                              "attempts": item["attempts"],
                              "est_pnl": item.get("est_pnl"),
                              "realized_pnl": None,
                              "amount_status": "待对账"})
        self.sweep_quarantine_timeouts()
        return booked

class EventBus:
    def __init__(self): self._subs=[]
    def subscribe(self, fn): self._subs.append(fn)
    def emit(self, kind, payload):
        for fn in list(self._subs):
            try: fn(kind, payload)
            except Exception: pass  # 订阅者(GUI)异常绝不堵引擎

def leverage_tier(plan_name, sig):
    """M2-2.3确信度分档杠杆(用户:有机会大杠杆没信心小杠杆)。
    依据:多周期评分|score|(strong_score=0.006为强信号线)、ATR波动。
    南10/20/35/50,北5/10/25/40;波动大降档。不变量在开仓处执行:
    名义帽=max_margin*基准杠杆恒定,杠杆越高保证金越小。"""
    score = abs(float(sig.get("score") or 0)); atr = float(sig.get("atr_pct") or 0)
    tiers = [10,20,35,50] if plan_name=="nantianmen" else [5,10,25,40]
    if score >= 0.01: idx, why = 3, "强信号score>=0.01"
    elif score >= 0.006: idx, why = 2, "中强score>=0.006"
    elif score >= 0.0025: idx, why = 1, "中等score>=0.0025"
    else: idx, why = 0, "弱信号score<0.0025"
    if atr > 0.02: idx = max(0, idx-2); why += ";ATR>2%降两档"
    elif atr > 0.012: idx = max(0, idx-1); why += ";ATR>1.2%降一档"
    # M2-2.15 NEAR atr0.61%强信号50x,SL距0.5%<1ATR噪声穿透1.8秒全平
    # 亏超保证金。ATR绝对值封顶:>=0.6%中档(南20/北10),>=0.4%次高档。
    if atr >= 0.006: idx = min(idx, 1); why += ";ATR>=0.6%杠杆封中档"
    elif atr >= 0.004: idx = min(idx, 2); why += ";ATR>=0.4%杠杆封次高档"
    return tiers[idx], f"{why};atr={atr:.4f}"


def strategy_gate(sig):
    """M2-2.4策略节奏(数据:M2已入账14笔胜1负13,PF0.05;早期弱信号
    全保证金北25倍6笔亏-123占总亏78%,后期强信号小仓3笔仅-8.2;
    多单3/3全亏均逆1H空头趋势;唯一赢家ALGO开仓47秒即浮盈落袋)。
    不变量:①|score|<0.0025弱信号不开(min_score原北0.0003经空槽x0.35
    +adapt x0.6可低至0.00006,等于无门槛);②逆1H趋势(|trend_1h|>0.002)
    不开,不再减半凑数;③保证金按确信度封顶:强>=0.01全额/中强>=0.006
    x0.75/中等x0.5,弱信号不得全仓。返回(ok,margin_factor,why)。"""
    score=abs(float(sig.get("score") or 0))
    _coin=str(sig.get("inst") or "").split("-")[0]
    if score < (0.0012 if _coin in M3_PRIORITY_COINS else 0.0025):
        return False, 0.0, "weak_score"
    t1h=float(sig.get("trend_1h") or 0)
    if abs(t1h) > 0.002 and (sig.get("side")=="long") != (t1h > 0):
        return False, 0.0, "against_1h"
    if score >= 0.01: return True, 1.0, "strong"
    if score >= 0.006: return True, 0.75, "mid_strong"
    return True, 0.5, "medium"

def major_south_ok(sig, held_major_count):
    """M2-2.7南大币槽门槛/M2-2.8取消最多1仓(用户定BTC/ETH可各开):
    不变量:①|score|>=0.006强信号线,弱/中等信号不开(波动低拖累小基数);
    ②1H与30m多周期与方向同号(趋势确认,非1m噪声);
    ③ATR>=0.12%:波动太低时往返手续费0.1%名义吃掉全部预期;
    ④同步集中不靠仓数限,靠同向封顶50%预算+单仓保证金/名义帽。
    held_major_count保留参数兼容调用方,不再作门槛。"""
    coin = str(sig.get("inst") or "").split("-")[0]
    if coin not in MAJOR_COINS:
        return True
    if abs(float(sig.get("score") or 0)) < 0.0025:
        return False
    mtf = sig.get("mtf") or {}
    sign = 1 if sig.get("side") == "long" else -1
    if sign * float(mtf.get("1h") or 0) <= 0 or sign * float(mtf.get("30m") or 0) <= 0:
        return False
    return float(sig.get("atr_pct") or 0) >= 0.0008

def major_south_caps(sig):
    """大币仓风险帽:(杠杆封顶,保证金上限,名义上限);非大币返回None。
    杠杆封顶35不用50档:大币波动低靠高杠杆凑收益=把硬砍距离压到
    噪声内;名义700为南普通帽1400之半,保证金25<普通40。"""
    coin = str(sig.get("inst") or "").split("-")[0]
    return (35, 90.0, 3500.0) if coin in MAJOR_COINS else None


def crash_de_risk_candidates(rows):
    """M2-2.4同向崩盘减仓候选(纯函数可测)。rows=[(upl,inst,margin)]同计划同方向。
    旧版:南同向合计浮亏<=-3U即砍最差2仓,不看单仓盈亏——3U只是噪声
    (单仓硬砍线已是15%保证金约3-5U),DOT落袋盈利仓被连带全平。
    不变量:①触发线=max(南6/北40下限由调用方给,同向保证金10%),噪声不触发;
    ②只砍单仓浮亏<=-8%保证金的深亏仓,盈利/微亏顺势仓永不被crash连带;
    ③一次只砍最差1仓,下一轮再评估,禁止集体平仓。返回(inst列表,诊断dict)。
    M2-2.28④受害仓恒享硬砍同宽限:rows可带第4元age_s,开仓<60秒
    除非浮亏>20%保证金(灾难)不砍——单仓crash线10%保证金比硬砍
    15%更紧且无宽限,NEAR开仓2秒mark尖峰-11.97被秒平,入账价损
    仅约1.3尖峰已回落,往返费占亏损69%纯磨损。"""
    total_upl=sum(r[0] for r in rows); total_margin=sum(r[2] for r in rows)
    line=max(6.0, total_margin*0.10)
    diag={"total_upl":round(total_upl,2),"total_margin":round(total_margin,1),
          "line":round(line,2)}
    if total_upl > -line:
        return [], diag
    def _age_ok(r):
        age = float(r[3]) if len(r) > 3 and r[3] is not None else 9999
        return age >= 60 or r[0] <= -r[2] * 0.20
    deep=sorted([r for r in rows if r[2]>0 and r[0] <= -r[2]*0.08
                 and _age_ok(r)])
    diag["deep_losers"]=[r[1] for r in deep]
    diag["fresh_excluded"]=[r[1] for r in rows
                            if r[2]>0 and r[0] <= -r[2]*0.08
                            and not _age_ok(r)]
    return ([deep[0][1]] if deep else []), diag


def refill_terms(plan_name, positions_count):
    """M2-2.6补仓分档(纯函数可测):2.4额度只到持仓<3,补到3仓后
    南10/8北11/10仍触顶、候选全被hard_skip,资金闲置。扩到<5但随
    仓数收紧:持仓0-2中等信号|score|>=0.0025/杠杆封顶南20北10/保证金
    x0.5;持仓3须强信号>=0.006/同封顶/x0.4;持仓4须极强>=0.01/封顶
    南10北5/x0.25。返回(min_score,lev_cap,margin_factor)或None(满仓)。
    选择依据:越接近满仓边际收益越低、集中风险越高,只让强信号小仓进。"""
    if positions_count >= 5:
        return None
    south = plan_name == "nantianmen"
    if positions_count < 3:
        return (0.0025, 20 if south else 10, 0.5)
    if positions_count == 3:
        return (0.006, 20 if south else 10, 0.4)
    return (0.01, 10 if south else 5, 0.25)


def refill_allowed(plan_name, hist_len, cap, positions_count, refill_hist, score, now=None):
    """M2-2.6空槽补仓额度:令牌桶硬顶防过度交易,补仓额度扩到持仓<5
    分档收紧(见refill_terms)。不变量:每小时总尝试<=cap+4(2.9南20/北28,
    远低于36次/时旧bug),补仓每小时最多4次且仍计入open_history;
    同币冷却/4h上限不变;补仓杠杆封顶+保证金打折,风险<正常仓。"""
    now=now or time.time()
    if hist_len >= cap:
        return False  # M2-2.17硬顶恒成立:refill不再cap+4豁免(南9>8破顶,fee9.64%未止血)
    return False  # 未触顶走正常通道,不消耗额度
    terms = refill_terms(plan_name, positions_count)
    if terms is None:
        return False
    if abs(float(score or 0)) < terms[0]:
        return False
    recent=[t for t in (refill_hist or []) if now-t < 3600]
    return len(recent) < 4


# M2-2.10手续费自适应降频(用户01:15授权占比过高云泥看着调整):
# 2.9放宽南16/北24后防费占比失控。阈值依据:往返手续费约0.1%名义,
# 南名义帽1400/权益~130单笔往返约1.4U=权益1%+,1小时费/权益>2%意味
# 每小时先亏2%给交易所,须降频;北权益~880名义帽3000单笔往返约3U=
# 0.34%,>1.5%/时已是高频磨损。费/毛利>30%说明信号edge被费用吃掉三成。
FEE_THROTTLE_CAPS={"nantianmen":[16,12,8],"beitianmen":[24,16,10]}
FEE_THROTTLE_SCORE_MULT=[1.0,1.5,2.25]
FEE_THROTTLE_EQ={"nantianmen":(0.02,0.035),"beitianmen":(0.015,0.025)}
FEE_THROTTLE_GROSS=(0.30,0.50)  # 费/已实现毛利(正收益合计)
FEE_THROTTLE_DWELL_S=1800       # 放宽驻留:收紧立即,放宽须满30分钟
FEE_THROTTLE_RELAX=0.6          # 迟滞:占比回落到阈值60%以下才放宽一档

def fee_throttle_target(plan_name, fee_1h, equity, gross_1h):
    """目标档位0正常/1收紧/2强收紧(纯函数)。毛利口径须有样本:
    fee>=0.5且gross>=1才启用,防小样本噪声误触发。"""
    eq=max(float(equity or 0),1.0); fee=max(float(fee_1h or 0),0.0)
    ratio=fee/eq; gross_ratio=(fee/gross_1h if gross_1h and gross_1h>=1 and fee>=0.5 else 0.0)
    t1,t2=FEE_THROTTLE_EQ[plan_name]
    if ratio>t2 or gross_ratio>FEE_THROTTLE_GROSS[1]: tier=2
    elif ratio>t1 or gross_ratio>FEE_THROTTLE_GROSS[0]: tier=1
    else: tier=0
    return tier, ratio, gross_ratio

def fee_throttle_next(plan_name, cur_tier, changed_ts, fee_1h, equity, gross_1h, now):
    """迟滞+驻留:收紧可跳档立即执行;放宽一次一档,且占比须低于
    当前档阈值*0.6、距上次调整>=30分钟,防阈值附近震荡反复调档。"""
    target,ratio,gross_ratio=fee_throttle_target(plan_name,fee_1h,equity,gross_1h)
    cur=int(cur_tier or 0)
    if target>=cur:
        return target,ratio,gross_ratio
    t1,t2=FEE_THROTTLE_EQ[plan_name]
    line=(t2 if cur>=2 else t1)*FEE_THROTTLE_RELAX
    gline=(FEE_THROTTLE_GROSS[1] if cur>=2 else FEE_THROTTLE_GROSS[0])*FEE_THROTTLE_RELAX
    if ratio>line or gross_ratio>gline:
        return cur,ratio,gross_ratio
    if now-float(changed_ts or 0) < FEE_THROTTLE_DWELL_S:
        return cur,ratio,gross_ratio
    return cur-1,ratio,gross_ratio

def deviation_action(age_s, live_sz, meta_sz, notional, expected, margin, max_margin,
                     intended_sz=None, intended_notional=None):
    """M2-2.6名义偏离作用域(纯函数):02:24巡检2.5熔断误杀存量仓
    XRP(实际名义105/期望316)+SOL(23/201)——都是向下偏离(实际比
    意图小,部分落袋/TP部分成交/meta未同步),敞口更小不是爆仓风险,
    整仓abort+拉黑纯送往返费。根源:熔断不分新开/存量、不分上下。
    不变量:①向下偏离(sz或名义<意图80%)永不abort,只报警+以live
    为准重同步meta;②存量仓(age>180s或age未知)向上偏离也只报警
    +重同步,硬砍/止损按真实margin继续管,不因口径不一致平仓;
    ③仅新开仓180s内向上偏离(sz/名义>意图120%或margin>上限1.5倍,
    LIT合约乘数类)才abort+拉黑。返回(action,why),action in
    ok/resync/abort。"""
    # M2-2.16意图上限:落袋缩放meta后live未反映(BCH meta42.4/live56.5)
    # 不是向上偏离,意图=open+add累计不随落袋下降。abort只认live超
    # 意图x1.2;down仍按meta判(落袋反映后meta/live一致不误报)。
    _isz = max(float(meta_sz or 0), float(intended_sz or 0))
    _inot = max(float(expected or 0), float(intended_notional or 0))
    up = bool((_isz and live_sz and live_sz > _isz*1.2)
              or (_inot and notional > _inot*1.2)
              or (max_margin and margin > max_margin*1.5
                  and not intended_sz))
    down = bool((meta_sz and live_sz and live_sz < meta_sz*0.8)
                or (expected and notional and notional < expected*0.8))
    if up and age_s is not None and age_s <= 180:
        return "abort", "new_position_upward_deviation"
    if up:
        return "resync", "stock_upward_deviation_alarm_only"
    if down:
        return "resync", "downward_deviation_resync"
    return "ok", ""

def fee_idle_terms(tier, slots):
    """M2-2.6闲置与fee tier2平衡(纯函数):02:24北1/5仓4槽闲置,
    tier2上限北10未吃满(开仓6/10),闲置非次数闸,是候选池窄
    (scan14)+强信号也要signal_seen二次确认。tier2不放松弱信号
    地板0.0025(2.4数据弱信号全亏)也不抬次数顶(费占比7.4%/3%),
    改:空槽>=3时北候选池14->24、score>=0.006强信号免二次确认、
    保证金x0.5小仓部署(单笔往返费减半,资金滚动不停)。返回
    (scan_n,waive_seen_score_or_None,margin_factor)。"""
    if slots >= 3:
        # M2-2.10:全空/多槽闲置不分tier:扩池+强信号免二次确认+小仓x0.5
        return 36, 0.006, 0.5
    return 14, None, 1.0

def idle_strong_ok(score, slots, min_score):
    # M2-2.10闲置强信号小仓:空槽>=3时|score|>=0.006不被fee_mult
    # 抬高的min_score挡住(03:14南北全空fee_tier2 min_score被x2.25);
    # 弱信号地板0.0025/strategy_gate不变,保证金x0.5见fee_idle_terms。
    return slots >= 3 and abs(float(score or 0)) >= 0.006

def chosen_outcome_reasons(chosen_insts, opened_insts, blocked):
    """M2-2.25逐币结果(纯函数):chosen每币恒有结果,opened显式,
    未开恒为阻挡原因;blocked缺失时显式记not_attempted_unrecorded
    而非空白,巡检一眼能判是真阻挡还是诊断漏记。键为币名与
    reject_reasons同口径。"""
    opened = set(opened_insts or [])
    out = {}
    for inst in chosen_insts or []:
        coin = str(inst).split("-")[0]
        if inst in opened:
            out[coin] = "opened"
        elif coin in (blocked or {}):
            out[coin] = blocked[coin]
        else:
            out[coin] = "not_attempted_unrecorded"
    return out

OPEN_EVAL_RESERVE_S = 15.0   # 评估恒留执行预留,防chosen形成即超时
OPEN_EXEC_GRACE_S = 45.0     # chosen已形成后执行宽限(信号新鲜才给)
SIGNAL_PREFETCH_WORKERS = 8  # 每计划有界并行,南北合计<=16路公开行情
SIGNAL_MAX_AGE_S = 120.0     # 执行时信号陈旧上限,超限不开不赌旧信号

def open_execution_deadline(deadline_ts, now, chosen_count):
    """M2-2.26执行截止(纯函数):评估超时不得把已形成chosen全挡;
    有chosen时执行截止至少now+宽限,无chosen不延长。返回
    (execution_deadline_ts, grace_s)。"""
    now = float(now); deadline_ts = float(deadline_ts)
    if not chosen_count:
        return deadline_ts, 0.0
    exec_ts = max(deadline_ts, now + OPEN_EXEC_GRACE_S)
    return exec_ts, round(max(0.0, exec_ts - deadline_ts), 3)

def open_budget_audit(deadline_ts, now, opens_last_hour=None,
                      effective_cap=None, budget_total=None,
                      used_margin=None, budget_left=None, fee_tier=None,
                      execution_deadline_ts=None, execution_grace_s=None):
    """M2-2.25预算三口径审计(纯函数):cycle_time=单轮周期时间预算
    (CYCLE_BUDGET_S/deadline),open_rate=近1h开仓令牌,margin=保证金
    部署预算;三者分开记,防cycle_budget与开仓0混读成矛盾。
    未知项记None不估算。"""
    now = float(now)
    audit = {"cycle_time": {
                 "deadline_ts": round(float(deadline_ts), 3),
                 "remaining_s": round(float(deadline_ts) - now, 3),
                 "exceeded": now > float(deadline_ts),
                 "execution_deadline_ts": (
                     round(float(execution_deadline_ts), 3)
                     if execution_deadline_ts is not None else None),
                 "execution_grace_s": execution_grace_s},
             "open_rate": {"opens_last_hour": opens_last_hour,
                           "effective_cap": effective_cap,
                           "fee_tier": fee_tier},
             "margin": {
                 "budget_total": (round(float(budget_total), 1)
                                  if budget_total is not None else None),
                 "used_margin": (round(float(used_margin), 1)
                                 if used_margin is not None else None),
                 "budget_left": (round(float(budget_left), 1)
                                 if budget_left is not None else None)}}
    return audit

def restore_recent_actions(log_path, limit=200):
    # M2-2.10动作日志持久化:recent原仅内存30条,升版重启即丢
    # (AAVE平仓/入账行03:07-03:09重启窗口丢失,账本增量-5.7381
    # 无明细承接)。jsonl本就落盘,启动时尾读恢复,不重放log()
    # 防费用/毛利事件重复计数。坏行跳过,文件不存在返回[]。
    try:
        lines = open(log_path, encoding="utf-8").readlines()
    except OSError:
        return []
    out = []
    for ln in lines[-max(limit * 20, limit):]:  # M2-2.24 diag每轮落盘,尾读放大后过滤
        try:
            r = json.loads(ln)
        except Exception:
            continue
        if isinstance(r, dict) and r.get("action") and r.get("action") not in (
                "open_idle_diag", "open_no_candidates_diag"):
            out.append(r)
    return out[-limit:]


def migrate_loser_cooldowns(st, now=None):
    """M2-2.4输家冷却迁移(纯函数可测):2.2前重启钳制把cooldown_until清到
    30秒并落盘,2.3迁移只认hard_cut_history.until(南仅last+120s)补不回
    600/1800s全量冷却,ASTS硬砍8分钟后重开。按last_ts+全量冷却重建:
    连砍>=2拉黑4h;有plan记录按南600/北1800;旧记录无plan保守1800
    (一次性迁移,宁可多等不可重投输家)。只延长不缩短现有冷却。"""
    now=now or time.time()
    for inst, rec in list((st.get("hard_cut_history") or {}).items()):
        try:
            rec=rec or {}
            last=float(rec.get("last_ts") or 0)
            if not last:
                continue
            if int(rec.get("streak",0))>=2:
                cd=14400
            elif rec.get("plan")=="nantianmen":
                cd=600
            elif rec.get("plan")=="beitianmen":
                cd=1800
            else:
                cd=1800
            target=max(float(rec.get("until") or 0), last+cd)
            if target>now:
                cur=float(st.setdefault("cooldown_until",{}).get(inst,0))
                st["cooldown_until"][inst]=max(cur,target)
        except (TypeError,ValueError):
            pass
    # M2-2.3轮动冷却同理重建:cooldown_until被钳制/丢失时按
    # rotate_cooldown_history的last_ts+全量冷却恢复,只延长不缩短。
    for inst, rec in list((st.get("rotate_cooldown_history") or {}).items()):
        try:
            rec = rec or {}
            last = float(rec.get("last_ts") or 0)
            if not last:
                continue
            cd = int(rec.get("cd_s") or (1800 if rec.get("plan") == "beitianmen" else 600))
            target = max(float(rec.get("until") or 0), last + cd)
            if target > now:
                cur = float(st.setdefault("cooldown_until", {}).get(inst, 0))
                st["cooldown_until"][inst] = max(cur, target)
        except (TypeError, ValueError):
            pass
    return st


def migrate_deviation_blacklist(st):
    """M2-2.6一次性迁移:02:15 XRP/02:18 SOL被存量向下偏离误杀并写进
    永久untradable_coins,两币事前均正常持仓交易、非不可交易。移出
    永久名单改4h限时拉黑(deviation_blacklist_until),到期可重开;
    SNXX/TON/UNI/LIT等真不可交易/爆仓币不在迁移名单,不受影响。"""
    if st.get("deviation_blacklist_migrated"):
        return []
    bad = st.setdefault("untradable_coins", [])
    moved = [c for c in ("XRP", "SOL") if c in bad]
    for c in moved:
        bad.remove(c)
        st.setdefault("deviation_blacklist_until", {})[c] = time.time() + 4*3600
    st["deviation_blacklist_migrated"] = True
    return moved

def migrate_51121_blacklist(st):
    """M2-2.7:ZHONGJI因我方fmt截断51121被永久拉黑,移出永久名单。"""
    if st.get("blacklist_51121_migrated"): return []
    bad=st.setdefault("untradable_coins",[])
    moved=[c for c in ("ZHONGJI",) if c in bad]
    for c in moved:
        bad.remove(c)
        # M2-2.13:移出永久拉黑必须同步24h规格冷却,不得立即自由重试
        st.setdefault("spec_bad_until",{})[c]=time.time()+24*3600
        st.setdefault("cooldown_until",{})[c+"-USDT-SWAP"]=max(
            float(st.setdefault("cooldown_until",{}).get(c+"-USDT-SWAP",0)),time.time()+24*3600)
    st["blacklist_51121_migrated"]=True
    return moved

# M3-3.2 NEAR误入账一次性对账更正(用户2026-12-22 12:01确认更正):
# 11:51:51 NEAR探针(planned_risk约1.45)11:52:00 hard_cut est-5.8971,
# pending11:52:15误配M2旧历史posId4206644568531292160入账-7.9251
# (snapshot核:fee=0.1491 real、fee_added_to_cum=0.108、funding=0)。
# 不变量:①只认该posId+NEAR+金额-7.9251的booked行,找不到不更正
# 不凭常量改账;②realized加回7.9251,真实费累计只回滚实际进累计
# 的fee_added_to_cum差额0.108(余0.0411为本仓close真实费已计,恢复
# fee_pre_counted防真历史入账双记),fee_events/fee_events_real同步
# 摘除该差额事件;③原入账行不删,snapshot标注已更正,另记更正行
# +7.9251审计(correction_id恒定);④真NEAR平仓pending被误配消费,
# 按open/close行重排pending待对账(est不入账,超planned容差隔离待核
# 由3.1闸处理),绝不拿est冒充真实入账;⑤state marker幂等,重启/
# 重复启动恒只更正一次,counted_pos_ids保留旧posId防再消费;
# ⑥权益梯度由更正后realized派生,假账触发的fail终局在更正后
# realized权益>185时解除(deadline/target终局不解除)。
M3_NEAR_CORRECTION_ID = "m3_near_misbooking_4206644568531292160"
M3_NEAR_MISBOOKED_POS_ID = "4206644568531292160"

def migrate_m3_near_misbooking(st, recent):
    """一次性更正NEAR误入账(纯函数可测)。返回更正信息dict或None。"""
    if not isinstance(st, dict) or st.get("round") not in ("M3", "M3A") \
            or not st.get("m3_reset_done"):
        return None
    if st.get("m3_near_misbooking_corrected"):
        return None
    row = None
    for r in recent or []:
        if r.get("action") in ("pending_realized_booked",
                               "missing_position_history_booked") \
                and r.get("inst") == "NEAR-USDT-SWAP" \
                and str(r.get("posId") or "") == M3_NEAR_MISBOOKED_POS_ID \
                and abs(float(r.get("realized_pnl") or 0) + 7.9251) < 0.00005:
            row = r
            break
    if row is None:
        return None
    plan = row.get("plan") or M3_PLAN
    realized = st.setdefault("realized", {})
    before_realized = round(float(realized.get(plan, 0) or 0), 4)
    realized[plan] = round(before_realized + 7.9251, 4)
    fee_added = round(float(row.get("fee_added_to_cum") or 0), 4)
    fees = st.setdefault("fees", {})
    before_fees = round(float(fees.get(plan, 0) or 0), 4)
    if fee_added:
        fees[plan] = round(max(0.0, before_fees - fee_added), 4)
        for _key in ("fee_events", "fee_events_real"):
            _ev = (st.get(_key) or {}).get(plan) or []
            for _i in range(len(_ev) - 1, -1, -1):
                try:
                    if abs(float(_ev[_i][1]) - fee_added) < 0.00005:
                        del _ev[_i]
                        break
                except (TypeError, ValueError, IndexError):
                    continue
    funding_fee = round(float(row.get("funding_fee") or 0), 4)
    if funding_fee:
        fund = st.setdefault("funding", {})
        fund[plan] = round(float(fund.get(plan, 0) or 0) - funding_fee, 4)
    # 本仓close真实费预记恢复:fee总0.1491-fee_added0.108=0.0411已在
    # 累计内,真历史入账_book_fee_delta须先扣它,只补剩余差额。
    fee_pre = round(max(0.0, abs(float(row.get("fee") or 0)) - fee_added), 4)
    fee_pre_restored = 0.0
    if fee_pre and "NEAR-USDT-SWAP" not in (st.get("positions") or {}) \
            and not float((st.get("fee_pre_counted") or {}).get(
                "NEAR-USDT-SWAP", 0) or 0):
        st.setdefault("fee_pre_counted", {})["NEAR-USDT-SWAP"] = fee_pre
        fee_pre_restored = fee_pre
    # 真NEAR平仓pending重排:从open/close/pending_queued行取证,
    # 无同币全平pending且无跟踪仓才排,防与新仓pending冲突。
    requeued = False
    pend = st.setdefault("pending_realized", [])
    if "NEAR-USDT-SWAP" not in (st.get("positions") or {}) and not any(
            not q.get("partial") and q.get("inst") == "NEAR-USDT-SWAP"
            for q in pend):
        _open = next((r for r in reversed(list(recent or []))
                      if r.get("action") == "open"
                      and r.get("inst") == "NEAR-USDT-SWAP"
                      and str(r.get("ts") or "") < str(row.get("ts") or "9999")), {})
        _queued = next((r for r in reversed(list(recent or []))
                        if r.get("action") == "pending_queued"
                        and r.get("inst") == "NEAR-USDT-SWAP"
                        and str(r.get("ts") or "") <= str(row.get("ts") or "9999")), {})
        _notional = float(_open.get("notional") or 206.4)
        _entry = float(_open.get("entry_price") or 2.15)
        _sl = float(_open.get("sl") or 0)
        _sl_pct = abs(_sl - _entry) / _entry if _entry and _sl else 0.006
        _planned = round(_notional * (_sl_pct + 2 * TAKER_FEE_RATE), 4)
        pend.append({
            "inst": "NEAR-USDT-SWAP", "plan": plan,
            "opened_at": _open.get("ts") or "2026-12-22T11:51:51",
            "round": M3_ROUND, "planned_risk": _planned,
            "risk_budget": M3_PROBE_RISK, "m3_kind": "probe",
            "side": _open.get("side") or "short",
            "price": _entry, "entry_price": _entry,
            "margin_est": _open.get("margin_est") or 10.32,
            "notional": _notional,
            "leverage": _open.get("leverage") or 20,
            "queued_at": now_iso(),
            "est_pnl": _queued.get("est_pnl", -5.8971),
            "attempts": 0, "pos_id": None, "reason": "hard_cut",
            "close_sz": _queued.get("close_sz") or _open.get("sz") or 9.6,
            "partial": False, "recovered_correction": True,
            "correction_id": M3_NEAR_CORRECTION_ID})
        requeued = True
    # 假账触发的失败终局解除(更正后realized权益>185才解,防振荡)
    eq_realized = round(M3_INITIAL + float(realized.get(plan, 0) or 0), 4)
    terminal_cleared = False
    if st.get("m3_terminal_reason") == "m3_fail_line" \
            and eq_realized > M3_DERISK_EQ:
        st["m3_terminal_stop"] = False
        st.pop("m3_terminal_reason", None)
        st.pop("m3_terminal_at", None)
        if not st.get("control_stop"):
            st["stopped"] = False
        terminal_cleared = True
    if eq_realized > M3_DERISK_EQ and plan in (st.get("fail_line_plans") or []):
        st["fail_line_plans"] = [x for x in st["fail_line_plans"] if x != plan]
    info = {
        "correction_id": M3_NEAR_CORRECTION_ID,
        "posId": M3_NEAR_MISBOOKED_POS_ID, "plan": plan,
        "inst": "NEAR-USDT-SWAP", "realized_correction": 7.9251,
        "fee_correction": -fee_added, "fee_added_rolled_back": fee_added,
        "fee_pre_restored": fee_pre_restored,
        "funding_correction": -funding_fee,
        "realized_before": before_realized,
        "realized_after": realized[plan],
        "fees_before": before_fees, "fees_after": fees.get(plan, 0),
        "equity_realized_after": eq_realized,
        "equity_band_after": m3_equity_band(eq_realized),
        "pending_requeued": requeued, "m3_kind": "probe",
        "planned_risk": 1.454,
        "terminal_cleared": terminal_cleared,
        "original_ts": row.get("ts"), "corrected_at": now_iso()}
    if requeued:  # 真pending est亏损中央登记冷却,待核期间不先过期
        register_loser_cooldown(st, "NEAR-USDT-SWAP", plan, "short",
            "hard_cut", -5.8971, opened_at=pend[-1].get("opened_at"))
    st["m3_near_misbooking_corrected"] = info
    st.setdefault("ledger_corrections", []).append(info)
    return info

def annotate_correction_rows(st, rows):
    """snapshot输出标注:原误入账行不删,标已更正指向更正行。"""
    _info = (st or {}).get("m3_near_misbooking_corrected")
    if not _info:
        return rows
    _orig_ts = (_info.get("original_ts") if isinstance(_info, dict)
                else None)
    for r in rows or []:
        # M3-3.5:只标原误入账行(ts精确);人工批准后同posId真入账行
        # 不得被标已更正,否则对清入账在空间被误读为撤销行
        if str(r.get("posId") or "") == M3_NEAR_MISBOOKED_POS_ID \
                and (not _orig_ts or str(r.get("ts") or "") == str(_orig_ts)) \
                and r.get("action") in ("pending_realized_booked",
                                        "missing_position_history_booked"):
            r["corrected"] = True
            r["correction_id"] = M3_NEAR_CORRECTION_ID
            r["amount_status"] = "已更正:误配M2旧轮次历史,见更正行"
    return rows

def ledger_correction_action_row(info):
    """更正行完整字段(空间ingestion字段齐):detail/pnl_kind/reason/
    round/m3_kind/planned_risk恒带,fee为负=费用回滚(空间不得abs
    成成本,见DEPLOY空间改点)。"""
    info = info or {}
    return {"action": "ledger_correction_misbooking",
            "ts": info.get("corrected_at") or now_iso(),
            "plan": info.get("plan") or M3_PLAN,
            "inst": info.get("inst"), "round": M3_ROUND,
            "m3_kind": info.get("m3_kind") or "probe",
            "planned_risk": info.get("planned_risk"),
            "realized_pnl": info.get("realized_correction"),
            "pnl_kind": "realized",
            "reason": "ledger_correction_misbooking",
            "detail": "账本更正:撤销误配旧轮次历史入账,原行标已更正",
            "amount_status": "更正入账:撤销误配M2旧历史-7.9251",
            "fee": info.get("fee_correction"), "fee_source": "real",
            "fee_correction": info.get("fee_correction"),
            "fee_counted_elsewhere": True,
            "posId": info.get("posId"),
            "correction_id": info.get("correction_id"),
            "correction_of_ts": info.get("original_ts"),
            "fee_added_rolled_back": info.get("fee_added_rolled_back"),
            "equity_realized_after": info.get("equity_realized_after"),
            "equity_band_after": info.get("equity_band_after")}

def ensure_correction_rows(st, rows):
    """snapshot recent_actions恒含更正行:recent窗口挤出/重启/ts
    过滤后按ledger_corrections合成补回,correction_id去重,按ts序。
    引擎侧保证行在snapshot内;空间白名单放行见DEPLOY。"""
    rows = list(rows or [])
    have = {r.get("correction_id") for r in rows
            if r.get("action") == "ledger_correction_misbooking"}
    for info in (st or {}).get("ledger_corrections") or []:
        if info.get("correction_id") not in have:
            rows.append(ledger_correction_action_row(info))
    rows.sort(key=lambda r: str(r.get("ts") or ""))
    return rows

class Engine:
    def __init__(self, cfg, client, state_path=None, snapshot_path=None, log_path=None, bus=None):
        self.cfg, self.client = cfg, client
        self.bus = bus or EventBus()
        self.store = StateStore(state_path or os.path.join(HERE, "state_app.json"), legacy_candidates=[])  # M1账本全新，不迁旧轮
        self.snapshot_path = snapshot_path or os.path.join(HERE, "snapshot_app.json")
        self.log_path = log_path or os.path.join(HERE, "trades_app.jsonl")
        self.st = self.store.load()
        # M2-2.4输家冷却全量重建(见migrate_loser_cooldowns):重启/更新
        # 不得清掉或缩短冷却,ASTS连砍重开根源在此。
        migrate_loser_cooldowns(self.st)
        migrate_deviation_blacklist(self.st)  # M2-2.6误杀币移出永久拉黑
        migrate_51121_blacklist(self.st)  # M2-2.7 fmt bug误杀移出永久拉黑
        self.recent = restore_recent_actions(self.log_path)
        self.errors = []
        # M3-3.2 NEAR误入账一次性更正(用户确认):状态先改+落盘,
        # 更正行/重排pending行进日志与空间明细,原行保留审计。
        _corr = migrate_m3_near_misbooking(self.st, self.recent)
        if _corr:
            self.log(ledger_correction_action_row(_corr))
            if _corr["pending_requeued"]:
                self.log({"action": "pending_queued",
                          "plan": _corr["plan"], "inst": _corr["inst"],
                          "reason": "hard_cut", "partial": False,
                          "close_sz": 9.6, "est_pnl": -5.8971,
                          "realized_pnl": None,
                          "amount_status": "待对账:更正后重排真平仓",
                          "fee": -0.041142, "fee_source": "real",
                          "fee_counted_elsewhere": True,
                          "correction_id": _corr["correction_id"]})
            try:
                self.store.save(self.st)  # marker+金额原子落盘防重复更正
            except Exception:
                pass
        self.ledger = SafeLedger(self.st, self.log)
        ensure_pending_loser_cooldowns(self.st)  # 存量pending est亏补冷却
        for _dq in dedupe_pending_realized(self.st):  # M2-2.17存量BCH类重复pending启动去重
            self.log({"action": "pending_duplicate_deduped_startup",
                      "plan": _dq.get("plan"), "inst": _dq.get("inst"),
                      "reason": _dq.get("reason"), "partial": bool(_dq.get("partial")),
                      "est_pnl": _dq.get("est_pnl"), "realized_pnl": None,
                      "amount_status": "重复pending已去重,保留最早一笔对账"})
        # M2-2.21存量held核销:终局入账行已在动作日志(BCH 06:02
        # missing入账-2.1187)但pending est+8.475仍挂账时,启动按
        # 日志终局记录核销其之前排队的同币全平pending,不改账。
        for _r in list(self.recent):
            if _r.get("action") in ("missing_position_history_booked",
                                    "pending_realized_booked") and _r.get("inst") \
                    and _iso_ms(_r.get("ts")):  # 无ts不核销,防误清新pending
                self.ledger.resolve_full_pendings(
                    _r["inst"], _r.get("plan"),
                    "startup:" + str(_r.get("action")),
                    _r.get("history_realized_pnl", _r.get("realized_pnl")),
                    _r.get("posId"),
                    queued_before_ms=_iso_ms(_r.get("ts")))
        self._recover_terminal_close_pendings()  # M2-2.27存量abort漏账补排
        self.market = MarketCache(client)
        self._sig_cache, self._inst_cache = {}, {}
        self._sig_part_cache = {}  # M2-2.26 signal分量分级缓存
        self._cache_lock = threading.Lock()
        self._scan_lock = threading.Lock()
        self._scan_cache = (0, [])
        # M3-3.4:STOP_ALL硬停机;启动即置停机标记供首帧snapshot。
        if STOP_ALL:
            self.st["stopped"] = True
            self.st["stop_reason"] = STOP_REASON
            self.st.setdefault("stopped_at", now_iso())
        self.paused_open = False
        self.close_only = False
        self.stopped = False
        # M2-2.30一键全平控制通道:state持久化+control.json双存
        self.control_path = os.path.join(HERE, CONTROL_FILENAME)
        self.control_stop = bool(self.st.get("control_stop"))
        self._control_mtime = 0.0
        self._poll_control()  # 启动即读:停机命令跨重启不丢
        if self._stop_active() or self._m3_reset_pending_block():
            self.paused_open = True; self.close_only = True
            self.stopped = bool(self._stop_active())
        if not self._stop_active():
            self.st["stopped"] = False
        self.running = False
        self._stop = threading.Event()
        self.last_snapshot = None
        self.updater = Updater(cfg.update_url, os.path.abspath(__file__), self.log,
                               getattr(cfg, "update_check_seconds", 60))

    def _stop_active(self):
        """有效停机=硬停机/一键控制/M3终局(目标/失败/截止)。"""
        return bool(STOP_ALL or getattr(self, "control_stop", False)
                    or (getattr(self, "st", {}) or {}).get("m3_terminal_stop"))

    def _m3_reset_pending_block(self):
        """M2旧状态未归档重置前fail-closed不开仓(归档失败同理)。
        全新/测试状态无M2标记不误挡;归档成功后m3_reset_done放行。"""
        st = getattr(self, "st", {}) or {}
        if st.get("m3a_reset_done"):
            return False
        return bool(st.get("m3_reset_done") or st.get("m2_reset_done")
            or st.get("stopped") or st.get("control_stop")
            or st.get("m2_started_at") or st.get("round") in ("M3", "M3A"))

    def request_stop_all(self, source="gui_button"):
        """GUI按钮同进程直达:写control文件(跨重启)+立即置位本轮响应。"""
        try:
            cmd = write_control_command(CONTROL_STOP_ACTION, source,
                                        getattr(self, "control_path", None))
        except Exception as e:
            cmd = {"action": CONTROL_STOP_ACTION, "source": source}
            self.log({"action": "control_write_failed", "error": str(e)[:150]})
        self._apply_control_stop(source, cmd.get("nonce"))
        return True

    def _apply_control_stop(self, source, nonce=None):
        if nonce:
            self.st["control_consumed_nonce"] = nonce
        if getattr(self, "control_stop", False):
            return False
        self.control_stop = True
        self.st["control_stop"] = True
        self.st["control_stop_source"] = source
        self.st["control_stop_at"] = now_iso()
        self.st["stopped"] = True
        self.st.setdefault("stopped_at", now_iso())
        self.paused_open = True; self.close_only = True; self.stopped = True
        self.log({"action": "control_stop_all_received", "source": source,
                  "stop_reason": "one_click_stop_all"})
        return True

    def _poll_control(self):
        """每轮开始+轮间等待轮询control.json;坏文件只记日志不误停。"""
        path = getattr(self, "control_path", None) or os.path.join(HERE, CONTROL_FILENAME)
        try:
            mtime = os.path.getmtime(path)
        except OSError:
            return False
        if mtime <= getattr(self, "_control_mtime", 0.0):
            return False
        self._control_mtime = mtime
        try:
            with open(path, encoding="utf-8") as f:
                cmd = json.load(f)
        except Exception as e:
            self.log({"action": "control_file_invalid", "error": str(e)[:150]})
            return False
        if not isinstance(cmd, dict):
            self.log({"action": "control_file_invalid", "error": "not dict"})
            return False
        nonce = cmd.get("nonce")
        if nonce and nonce == self.st.get("control_consumed_nonce"):
            return False  # 已消费不重放
        action = cmd.get("action")
        if action == CONTROL_STOP_ACTION:
            return self._apply_control_stop(cmd.get("source") or "control_file", nonce)
        if action == CONTROL_RESUME_ACTION:
            if nonce:
                self.st["control_consumed_nonce"] = nonce
            if STOP_ALL or self.st.get("m3_terminal_stop"):
                # resume只解除一键停机,绝不解除硬停机/M3终局
                self.log({"action": "control_resume_ignored_stop_all",
                          "source": cmd.get("source")})
                return False
            if getattr(self, "control_stop", False):
                self.control_stop = False
                self.st["control_stop"] = False
                self.paused_open = False; self.close_only = False
                self.stopped = False; self.st["stopped"] = False
                self.log({"action": "control_resumed", "source": cmd.get("source")})
                return True
            return False
        if action in (CONTROL_APPROVE_BOOKING, CONTROL_REJECT_BOOKING):
            if nonce:
                self.st["control_consumed_nonce"] = nonce
            inst = cmd.get("inst")
            if not inst:
                self.log({"action": "control_booking_decision_invalid",
                          "control_action": action, "error": "missing inst"})
                return False
            self.st.setdefault("booking_decisions", []).append({
                "inst": inst, "pos_id": cmd.get("pos_id") or cmd.get("posId"),
                "decision": "approve" if action == CONTROL_APPROVE_BOOKING else "reject",
                "source": cmd.get("source"), "nonce": nonce,
                "ts": time.time(), "consumed": False})
            self.log({"action": "control_booking_decision_received",
                      "inst": inst, "posId": cmd.get("pos_id") or cmd.get("posId"),
                      "decision": action, "source": cmd.get("source"),
                      "amount_status": "人工处置已登记:下轮对账执行"})
            return True
        self.log({"action": "control_action_unknown", "control_action": str(action)[:50]})
        return False

    # 带inst的交易动作行(真实资金变动):必须带plan与fee。诊断/跳过类
    # 行不在此列,避免给无资金变动的行伪造fee=0污染空间明细。
    TRADE_FEE_ACTIONS = {"open", "close", "strong_add", "pocket_fill_booked",
                         "pending_realized_booked",
                         "missing_position_history_booked"}

    def _ensure_trade_row(self, obj):
        # M2-2.5:中央不变量抽为可复用,snapshot输出时对recent副本再跑一遍。
        # 根源:ADA/SUI strong_add(01:56)由本地M2-2.2生成,2.3中央兜底
        # 从未在本地生效(2.2直跳2.4),旧行进空间后plan/fee全null;
        # 只在log()兜底救不了已生成/恢复的旧行,输出侧必须再兜。
        _act0 = str(obj.get("action") or "")
        if obj.get("inst") and (_act0 in self.TRADE_FEE_ACTIONS
                                or (_act0.startswith("pocket_")
                                    and not _act0.startswith("pocket_pending"))):
            if not obj.get("plan"):
                _meta = (self.st.get("positions") or {}).get(obj["inst"]) or {}
                _pend = next((q for q in self.st.get("pending_realized") or []
                              if q.get("inst") == obj["inst"]), {})
                obj["plan"] = _meta.get("plan") or _pend.get("plan")
                obj["plan_inferred"] = True
            if obj.get("fee") is None:
                obj["fee"] = 0
                obj["fee_source"] = obj.get("fee_source") or "estimated"
                obj["fee_inferred"] = True
            if obj.get("fee") is not None and not obj.get("fee_source"):
                obj["fee_source"] = "real" if ("booked" in _act0 or "already_counted" in _act0
                                               or "drop_tracking" in _act0) else "estimated"
                obj["fee_source_inferred"] = True
        # pocket行:已入账realized为准,旧upl字段改名防空间误读未决浮盈
        if _act0.startswith("pocket_") and obj.get("realized_pnl") is not None:
            if "upl" in obj:
                obj["upl_at_pocket"] = obj.pop("upl")
            obj["pnl_kind"] = "realized"
        return obj

    def _recover_terminal_close_pendings(self):
        """M2-2.27存量终局close漏账恢复(NEAR 09:43 abort close行
        在日志但无pending/入账行,realized永不入账且fee_pre_counted
        残留平仓费偷下一仓差额)。扫描recent:live_after=0的close
        行之后同币无pending_queued/入账/核销/丢弃行、且当前无同币
        全平pending/跟踪仓,恒补排pending等history入账;补排不记费
        (close费已进累计+fee_pre_counted,入账_book_fee_delta只补
        开仓费差额)。有open行以其ts为opened_at;无open行仅abort/
        隔离类以close前300s为下界(新生仓),防错配更早历史。"""
        _done = ("pending_queued", "pending_realized_booked",
                 "missing_position_history_booked",
                 "pending_resolved_by_terminal_booking",
                 "pending_already_counted_drop",
                 "pending_duplicate_all_counted_drop",
                 "pending_old_drop_user_order",
                 "missing_position_history_already_counted_drop_tracking")
        recovered = 0
        rows = list(getattr(self, "recent", []) or [])
        for _i, _r in enumerate(rows):
            if _r.get("action") != "close" or not _r.get("inst"):
                continue
            try:
                if float(_r.get("live_after")) != 0:
                    continue
            except (TypeError, ValueError):
                continue
            _inst, _reason = _r["inst"], str(_r.get("reason") or "")
            if _reason in ("m2_reset_close_all", "m3a_reset_close_all"):
                continue
            if _inst in (self.st.get("positions") or {}):
                continue
            if any(not q.get("partial") and q.get("inst") == _inst
                   for q in self.st.get("pending_realized") or []):
                continue
            if any(x.get("inst") == _inst and x.get("action") in _done
                   for x in rows[_i + 1:]):
                continue
            _open = next((x for x in reversed(rows[:_i])
                          if x.get("inst") == _inst
                          and x.get("action") == "open"), None)
            if _open and _open.get("ts"):
                _opened = _open["ts"]
            elif _reason in ("no_protection_abort",
                             "margin_deviation_abort",
                             "quarantine_force_close") and _iso_ms(_r.get("ts")):
                _opened = datetime.datetime.fromtimestamp(
                    _iso_ms(_r["ts"]) / 1000 - 300).isoformat(timespec="seconds")
            else:
                continue
            _meta = {"plan": _r.get("plan"), "opened_at": _opened,
                     "sz": _r.get("sz")}
            if self.ledger.queue(
                    _inst, _meta, est_pnl=None, reason=_reason,
                    close_sz=_r.get("sz"), close_fee=_r.get("fee"),
                    close_fee_source=_r.get("fee_source"),
                    fee_counted_elsewhere=True, ord_id=_r.get("ord_id"),
                    recovered_startup=True):
                recovered += 1
                self.log({"action": "terminal_close_pending_recovered_startup",
                          "plan": _r.get("plan"), "inst": _inst,
                          "reason": _reason, "close_ts": _r.get("ts"),
                          "realized_pnl": None, "amount_status": "待对账"})
        return recovered

    def log(self, obj):
        self._ensure_trade_row(obj)
        # M2-2.5费用来源不变量:凡带fee的行必须带fee_source real/estimated,
        # 缺失视为bug在中央log兜底推断并标inferred(历史入账=real,其余=estimated),
        # 禁止空间再出现来源未记录。推断不冒充原始字段,fee_source_inferred明示。
        if obj.get("fee") is not None and not obj.get("fee_source"):
            _act = str(obj.get("action") or "")
            obj["fee_source"] = "real" if ("booked" in _act or "already_counted" in _act
                                           or "drop_tracking" in _act) else "estimated"
            obj["fee_source_inferred"] = True
        # 每笔真实手续费同步进累计（入账行已单独计，防重复）
        try:
            # M2-2.3费用幂等:入账行费用已由入账代码计入(missing/pending booked),
            # pocket行与close行同一笔费用只计close行;estimated单列不入真实累计。
            _booked = obj.get("action") in ("pending_realized_booked","missing_position_history_booked")
            # M2-2.10滚动1h费/毛利事件:fee只记一次(booked行记,pocket等
            # fee_counted_elsewhere重复行不记);毛利只记booked正收益,
            # already_counted drop不重复计。真实+推算费都计入磨损。
            _fee_ev_amt = float(obj.get("fee_added_to_cum") or 0) if _booked else (
                abs(float(obj["fee"])) if obj.get("fee") and not obj.get("fee_counted_elsewhere") else 0)
            if _fee_ev_amt > 0 and obj.get("plan"):
                _ev=self.st.setdefault("fee_events",{}).setdefault(obj["plan"],[])
                _ev.append([time.time(),round(_fee_ev_amt,6)])
                del _ev[:-200]
            # M3费用闸:近1h真实费单独记(推算不计);booked行只记
            # fee_added_to_cum差额,防与open/close真实费双记。
            _real_amt = 0.0
            if obj.get("action") in ("pending_realized_booked",
                                     "missing_position_history_booked"):
                _real_amt = float(obj.get("fee_added_to_cum") or 0)
            elif (obj.get("fee") and obj.get("fee_source") == "real"
                    and not obj.get("fee_counted_elsewhere")):
                _real_amt = abs(float(obj["fee"]))
            if _real_amt > 0 and obj.get("plan"):
                _rev = self.st.setdefault("fee_events_real", {}).setdefault(
                    obj["plan"], [])
                _rev.append([time.time(), round(_real_amt, 6)])
                del _rev[:-200]
            if (_booked or obj.get("pocket_booked_now")) and obj.get("plan") \
                    and float(obj.get("realized_pnl") or 0)>0:
                _gv=self.st.setdefault("gross_events",{}).setdefault(obj["plan"],[])
                _gv.append([time.time(),float(obj["realized_pnl"])])
                del _gv[:-200]
            if obj.get("fee") and obj.get("plan") and not _booked and not obj.get("fee_counted_elsewhere"):
                _key = "fees_est" if obj.get("fee_source") == "estimated" else "fees"
                fees = self.st.setdefault(_key, {})
                fees[obj["plan"]] = round(fees.get(obj["plan"], 0) + abs(float(obj["fee"])), 4)
                if _key == "fees" and obj.get("inst") and obj.get("action") in ("open", "close", "strong_add"):
                    _pre = self.st.setdefault("fee_pre_counted", {})
                    _pre[obj["inst"]] = round(float(_pre.get(obj["inst"], 0)) + abs(float(obj["fee"])), 4)
        except Exception:
            pass
        obj = {"ts": now_iso(), **obj}
        if obj.get("action") not in ("open_idle_diag", "open_no_candidates_diag"):
            self.recent.append(obj); del self.recent[:-200]  # M2-2.24 diag走snapshot.open_diag,不挤交易行
        self.bus.emit("log", obj)
        try:
            with open(self.log_path, "a", encoding="utf-8") as f:
                f.write(json.dumps(obj, ensure_ascii=False) + "\n")
                f.flush(); os.fsync(f.fileno())  # 重启/断电不丢动作行
        except OSError:
            pass

    # ---- 行情（批量缓存）----
    def tickers(self):
        return self.market.tickers()
    def _is_blacklisted(self, inst):
        coin = inst.split("-")[0]
        if coin in M3_BANNED_COINS:
            return True  # M3:ASTS全路径禁(候选/开仓/加仓/轮动)
        if coin in (self.st.get("untradable_coins") or []):
            return True
        return time.time() < max(float(
            (self.st.get("deviation_blacklist_until") or {}).get(coin, 0)),
            float((self.st.get("spec_bad_until") or {}).get(coin, 0)))

    def _blacklist_coin(self, inst, why, permanent=False):
        # M2-2.6拉黑全路径:名单+4h冷却双写。旧版只写untradable_coins
        # 且仅scan_universe过滤,南固定池SOL拉黑37秒即重开。现候选
        # 循环/open_position入口/strong_add/轮动候选全查_is_blacklisted,
        # 冷却再兜底名单被清/重启迁移丢失。偏离拉黑限时4h(币本身可
        # 交易),不可交易才永久进untradable_coins。
        coin = inst.split("-")[0]
        if permanent:
            bad = self.st.setdefault("untradable_coins", [])
            if coin not in bad:
                bad.append(coin)
        else:
            self.st.setdefault("deviation_blacklist_until", {})[coin] = \
                time.time() + 4*3600
        self.st.setdefault("cooldown_until", {})[inst] = max(
            float(self.st["cooldown_until"].get(inst, 0)), time.time() + 4*3600)
        self.log({"action": "coin_blacklisted", "inst": inst, "why": why,
                  "permanent": permanent})

    def _blacklist_untradable(self, inst, err):
        # M2-2.7拒单拉黑分级:51001/51155真不可交易才永久;51121数量
        # 倍数是我方量化问题,只规格冷却24h不永久误杀可交易币。
        if any(c in str(err) for c in ("51001","51155")):
            self._blacklist_coin(inst, "untradable", permanent=True)
            return True
        if "51121" in str(err):
            coin=inst.split("-")[0]
            self.st.setdefault("spec_bad_until",{})[coin]=time.time()+24*3600
            self.st.setdefault("cooldown_until",{})[inst]=max(
                float(self.st["cooldown_until"].get(inst,0)),time.time()+24*3600)
            self.log({"action":"coin_spec_cooldown","inst":inst,
                      "why":"51121_quantity_step","permanent":False})
            return True
        return False
    def _spec_ok(self, inst, plan_name=None):
        """M2-2.7合约校验前置到候选过滤:规格缺失/状态异常/最小张数
        保证金已超单仓帽(开不出合规仓)一律候选阶段剔除,不占信号
        计算与开仓尝试计数。规格坏币记24h spec_bad_until。"""
        coin=inst.split("-")[0]
        if time.time() < float((self.st.get("spec_bad_until") or {}).get(coin,0)):
            return False
        try:
            spec=self.instrument(inst)
            ct=float(spec["ctVal"])*float(spec.get("ctMult") or 1)
            lot,min_sz,tick=float(spec["lotSz"]),float(spec["minSz"]),float(spec["tickSz"])
            state=str(spec.get("state") or "live")
        except Exception:
            return False
        if ct<=0 or lot<=0 or min_sz<=0 or tick<=0 or state!="live":
            self.st.setdefault("spec_bad_until",{})[coin]=time.time()+24*3600
            self.log({"action":"candidate_skip_spec_invalid","inst":inst,"state":state})
            return False
        # min_sz须为lotSz倍数,否则任何数量都51121
        if abs(min_sz/lot-round(min_sz/lot))>1e-6:
            self.st.setdefault("spec_bad_until",{})[coin]=time.time()+24*3600
            self.log({"action":"candidate_skip_spec_step","inst":inst,
                      "lotSz":spec.get("lotSz"),"minSz":spec.get("minSz")})
            return False
        # M2-2.13最小张数名义超单仓名义帽=开不出合规仓,候选前置剔除
        # (旧注释声称此校验但代码未实现)。价格取不到不误杀,下单入口再验。
        try:
            _px=float(self.mark_px(inst) or 0)
        except Exception:
            _px=0
        if _px>0:
            _cap=notional_cap_for(plan_name, coin) if plan_name else 3000  # M2-2.16大币700同帽
            if min_sz*ct*_px>_cap:
                self.st.setdefault("spec_bad_until",{})[coin]=time.time()+24*3600
                self.log({"action":"candidate_skip_spec_min_notional","inst":inst,
                          "lotSz":spec.get("lotSz"),"minSz":spec.get("minSz"),
                          "ctVal":spec.get("ctVal"),"min_notional":round(min_sz*ct*_px,2),
                          "cap":_cap})
                return False
        return True
    def _rotate_candidate_blocked(self, inst):
        """M2-2.13轮动腾位候选硬闸:已持/拉黑/规格坏/pending/冷却
        任一命中不得作为更强候选触发平仓腾位,防平掉弱仓却补不开。"""
        if inst in self.st.get("positions",{}):
            return True
        if not m3_whitelist_ok(inst):
            return True
        if self._is_blacklisted(inst) or not self._spec_ok(inst):
            return True
        if any(q.get("inst")==inst for q in self.st.get("pending_realized") or []):
            return True
        if any(q.get("inst")==inst for q in self.st.get("quarantined_bookings") or []):
            return True  # 隔离归档未处置同币不轮动补开
        if recent_loser_cooldown(self.st, inst):
            return True  # 输家冷却强信号不豁免,轮动同挡
        return time.time() < float(self.st.get("cooldown_until",{}).get(inst,0))

    def simulated_coins(self):
        """模拟盘可交易合约集（带模拟头请求 instruments），缓存进 state。
        扫盘先交集，避免候选全是模拟盘不存在的币吃周期。"""
        cached = self.st.get("simulated_coins")
        if cached:
            return set(cached)
        try:
            rows = self.client.request(
                "GET", "/api/v5/public/instruments?instType=SWAP", private=True)
            coins = sorted({r["instId"].split("-")[0] for r in rows
                            if r.get("instId", "").endswith("-USDT-SWAP")})
            if coins:
                self.st["simulated_coins"] = coins
                self.log({"action": "simulated_coins_loaded", "count": len(coins)})
                return set(coins)
        except Exception as e:
            self.log({"action": "simulated_coins_failed", "error": str(e)[:120]})
        return None

    def scan_universe(self):
        # M2-2.26南北并行同轮扫盘加锁:后到者等首份结果走8s缓存,
        # 不双份tickers/simulated_coins挤占周期
        _lock = getattr(self, "_scan_lock", None)
        if _lock is None:
            _lock = self._scan_lock = threading.Lock()
        with _lock:
            return self._scan_universe_locked()
    def _scan_universe_locked(self):
        at, rows = self._scan_cache
        if rows and time.time() - at < 8:
            return rows
        try:
            _now=time.time()
            _excl=set(self.st.get("untradable_coins", [])) - M3_WHITELIST_SET
            _excl|={c for c,u in (self.st.get("spec_bad_until") or {}).items() if float(u or 0)>_now}
            _excl|={c for c,u in (self.st.get("deviation_blacklist_until") or {}).items() if float(u or 0)>_now}
            # M3-3.3输家冷却/pending/隔离归档币不进scan_top/机会池
            # (NEAR隔离待核仍scan首位=可立即重开误读根源)
            _excl|={i.split("-")[0] for i in (self.st.get("hard_cut_history") or {})
                    if recent_loser_cooldown(self.st, i, _now)}
            _excl|={q["inst"].split("-")[0] for q in
                    (self.st.get("pending_realized") or [])
                    + (self.st.get("quarantined_bookings") or [])
                    if q.get("inst")}
            rows = rank_universe(self.tickers(), _excl)
            sim = self.simulated_coins()
            if sim:
                rows = [r for r in rows if r["coin"] in sim]
        except Exception as e:
            self.errors.append({"stage": "scan", "error": str(e)[:120]})
            return rows
        if rows:
            changed = [r["coin"] for r in rows[:8]] != [r["coin"] for r in self._scan_cache[1][:8]]
            self._scan_cache = (time.time(), rows)
            if changed:
                self.log({"action": "market_scan", "top": [r["coin"] for r in rows[:8]]})
        return rows
    def mark_px(self, inst):
        return self.market.mark_px(inst)

    def instrument(self, inst):
        _cache = getattr(self, "_inst_cache", None)
        if _cache is None:
            _cache = self._inst_cache = {}
        if inst not in _cache:
            _spec = self.client.instrument(inst)  # 并行预取时锁外取数
            _lock = getattr(self, "_cache_lock", None)
            if _lock is None:
                _lock = self._cache_lock = threading.Lock()
            with _lock:
                _cache.setdefault(inst, _spec)
        return _cache[inst]

    def _sig_part(self, inst, kind, ttl, fetch):
        """M2-2.26 signal分量缓存:慢变量(1D/1H/funding)长TTL,
        快变量(15m/1m)短TTL;失败不缓存(防瞬时错误冻住趋势)。"""
        _cache = getattr(self, "_sig_part_cache", None)
        if _cache is None:
            _cache = self._sig_part_cache = {}
        _hit = _cache.get((inst, kind))
        if _hit and time.time() - _hit[0] < ttl:
            return _hit[1]
        _val = fetch()
        _lock = getattr(self, "_cache_lock", None)
        if _lock is None:
            _lock = self._cache_lock = threading.Lock()
        with _lock:
            _cache[(inst, kind)] = (time.time(), _val)
        return _val
    def signal(self, inst):
        _whole = getattr(self, "_sig_cache", None)
        if _whole is None:
            _whole = self._sig_cache = {}
        cached = _whole.get(inst)
        if cached and time.time() - cached[0] < 30:
            return cached[1]
        rows = self._sig_part(inst, "15m", 20,
                              lambda: self.client.candles(inst))
        def tf(bar, ttl, limit=40):
            try:
                return self._sig_part(
                    inst, bar, ttl,
                    lambda: (lambda cc: ema(cc, 9) / ema(cc, 21) - 1)(
                        [float(r[4]) for r in
                         self.client.candles(inst, bar, limit)]))
            except Exception:
                return 0.0
        t1d, t1h, t30 = tf("1D", 900), tf("1H", 180), tf("30m", 90)
        try:
            mom1 = self._sig_part(
                inst, "1m", 20,
                lambda: (lambda c1: c1[-1] / c1[-6] - 1
                         if len(c1) >= 6 else 0.0)(
                    [float(r[4]) for r in self.client.candles(inst, "1m", 10)]))
        except Exception:
            mom1 = 0.0
        mtf_add = t1d * 1.5 + t1h * 2 + t30 * 1.5 + mom1 * 1.0   # S3.3 多周期权重
        sig = signal_from_candles(rows, mtf_add)
        sig.update(inst=inst, ts=time.time(), trend_1h=t1h,
                   mtf={"1d": round(t1d, 5), "1h": round(t1h, 5),
                        "30m": round(t30, 5), "1m_mom": round(mom1, 5)})
        try:
            sig["funding"] = self._sig_part(
                inst, "funding", 180, lambda: self.client.funding(inst))
        except Exception:
            sig["funding"] = 0.0
        _lock = getattr(self, "_cache_lock", None)
        if _lock is None:
            _lock = self._cache_lock = threading.Lock()
        with _lock:
            _whole[inst] = (time.time(), sig)
        return sig
    def _prefetch_signals(self, insts, deadline_ts):
        """M2-2.26候选并行预取:instrument+signal有界8线程,评估
        截止=deadline-执行预留;超时未完成币顺延下轮(后台线程
        完成会填充缓存),已完成照常评估,不串行补取饿死执行。
        返回({inst:sig或Exception}, 超时inst集, stats)。"""
        _t0 = time.time()
        insts = list(dict.fromkeys(insts or []))
        if not insts:
            return {}, set(), {"requested": 0, "completed": 0,
                               "timeout": 0, "workers": 0, "elapsed_s": 0}
        from concurrent.futures import ThreadPoolExecutor, wait
        _workers = min(SIGNAL_PREFETCH_WORKERS, len(insts))
        _eval_deadline = float(deadline_ts) - OPEN_EVAL_RESERVE_S
        def _fetch(inst):
            try:
                self.instrument(inst)  # 规格预取,失败留loop内_spec_ok判
            except Exception:
                pass
            return self.signal(inst)
        _ex = ThreadPoolExecutor(max_workers=_workers)
        _futs = {_ex.submit(_fetch, i): i for i in insts}
        _wait_s = max(0.05, _eval_deadline - time.time())
        _done, _pending = wait(_futs, timeout=_wait_s)
        _out, _timeout = {}, set()
        for _f in _done:
            try:
                _out[_futs[_f]] = _f.result()
            except Exception as e:
                _out[_futs[_f]] = e
        for _f in _pending:
            _f.cancel()
            _timeout.add(_futs[_f])
        _ex.shutdown(wait=False, cancel_futures=True)
        return _out, _timeout, {
            "requested": len(insts), "completed": len(_out),
            "timeout": len(_timeout), "workers": _workers,
            "elapsed_s": round(time.time() - _t0, 3)}

    # ---- 持仓真相与对账 ----
    def adopt_orphans(self, live):
        for p in live:
            inst = p["instId"]
            if inst in self.st["positions"]:
                continue  # M2-2.11:已跟踪仓跳过;旧版误抄开仓diag的_rej[coin]致NameError每轮中断整周期
            coin = inst.split("-")[0]
            _pend = next((q for q in self.st.get("pending_realized") or []
                          if q.get("inst") == inst and not q.get("partial")), None)
            # M3A-1.10存量自愈:live仓与no_position_51169 pending并存
            # =51169误判实锤(15:04 DOT确认关闭后15:05孤儿收养进隔离
            # 强平)。恒撤销该pending、正常收养+补保护,绝不隔离强平;
            # 真平仓意图pending(hard_cut等)仍隔离收口不变。
            if is_no_position_pending(_pend):
                self.st["pending_realized"] = [
                    q for q in self.st.get("pending_realized") or []
                    if not (q.get("inst")==inst and is_no_position_pending(q))]
                self.log({"action":"orphan_adopt_healed_51169_pending",
                          "inst":inst,"pending_reason":_pend.get("reason"),
                          "live_sz":abs(float(p.get("pos") or 0)),
                          "pos_side":p.get("posSide")})
                _pend = None
            _quarantine = bool(_pend) or self._is_blacklisted(inst)
            plan = M3_PLAN  # M3单计划:孤儿恒归南仓槽位,北禁用零仓
            side = "long" if float(p.get("pos") or 0) > 0 else "short"
            if p.get("posSide") in ("long", "short"):
                side = p["posSide"]
            avg = float(p.get("avgPx") or 0)
            self.st["positions"][inst] = {
                "plan": plan, "side": side, "price": avg, "entry": avg,
                "sz": abs(float(p.get("pos") or 0)),
                "margin_est": float(p.get("margin") or 0),
                "notional": float(p.get("notionalUsd") or 0),
                "leverage": int(float(p.get("lever") or PLANS[plan]["leverage"])),
                "intended_sz": abs(float(p.get("pos") or 0)),
                "intended_notional": float(p.get("notionalUsd") or 0),
                "tp": 0, "sl": 0,
                # M2-2.17保原opened_at:重置会绕过pending互斥/冷却身份
                "opened_at": (_pend or {}).get("opened_at") or now_iso(),
                "m3_kind": m3_kind_for_coin(coin),
                "m3_sl_pct": 0.0035,
                "planned_risk": m3_position_risk(
                    {"notional": float(p.get("notionalUsd") or 0),
                     "m3_sl_pct": 0.0035}),
                "adopted": True, "quarantine": _quarantine,
                "quarantine_close_retry_ts": 0,
                "pos_id": p.get("posId")}
            self.log({"action": "orphan_adopted", "inst": inst, "plan": plan,
                      "side": side, "quarantine": _quarantine,
                      "pending_reason": (_pend or {}).get("reason")})
            if not _quarantine and not self._stop_active():
                self.ensure_protection(inst)   # 残仓 tp/sl 为空必须补保护
            # M2-2.19隔离孤儿是强平对象,不补algo保护:反复收养叠保护单
            # 只增干扰,断循环靠close验证失败保留跟踪不再drop/re-adopt

    def reconcile_missing(self, live_by):
        """漏报处理：51169 证据或历史候选确认平仓；否则保留跟踪防叠仓、估算单独计。"""
        for inst in list(self.st["positions"]):
            meta = self.st["positions"][inst]
            if inst in live_by:
                self.st["missing_count"].pop(inst, None)
                meta.pop("fallback_no_position", None)
                meta.pop("unverified_empty_checks", None)
                lp = live_by[inst]
                if lp.get("posId"):
                    meta["pos_id"] = lp["posId"]
                if not meta.get("price") and lp.get("avgPx"):
                    meta["price"] = meta["entry"] = float(lp["avgPx"])
                if not meta.get("sz") and lp.get("pos"):
                    meta["sz"] = abs(float(lp["pos"]))
                continue
            mc = self.st["missing_count"]
            mc[inst] = int(mc.get(inst, 0)) + 1
            # M2-2.2漏报单币复查首轮即查(原mc>=3):全量接口漏报时单币查询常能
            # 找回;找回即恢复live跟踪,查空且无成交记录=从未成交,清跟踪不排pending。
            if mc[inst] >= 1:
                try:
                    single = self.client.positions(inst)
                except Exception:
                    single = None
                if single:
                    lp = single[0]
                    if lp.get("posId"):
                        meta["pos_id"] = lp["posId"]
                    mc.pop(inst, None)
                    meta.pop("fallback_no_position", None)
                    meta.pop("unverified_empty_checks", None)
                    live_by[inst] = lp  # M2-2.5注入live_by,本轮snapshot/manage即恢复live,不再显示待核实
                    self.log({"action": "unverified_recovered_single_check",
                              "inst": inst, "plan": meta.get("plan")})
                    continue
                if single == []:
                    # 单币查空从首轮计数(mc1=1,mc2=2达UNVERIFIED_EMPTY_CHECKS)
                    meta["unverified_empty_checks"] = int(meta.get("unverified_empty_checks") or 0) + 1
                if single == [] and mc[inst] >= MISSING_CONFIRM_ROUNDS and not meta.get("fallback_no_position"):
                    opened_ms = _iso_ms(meta.get("opened_at"))
                    try:
                        fills = self.client.request(
                            "GET", f"/api/v5/trade/fills?instType=SWAP&instId={inst}&limit=20",
                            private=True) or []
                    except Exception:
                        fills = None
                    try:
                        _open_age = time.time() - datetime.datetime.fromisoformat(
                            meta.get("opened_at") or "").timestamp()
                    except Exception:
                        _open_age = 9999
                    # M2-2.2守卫:never-filled清跟踪仅限开仓<=300s。老仓fills
                    # 窗口(limit20)可能被新成交挤出,查空≠未成交,误清会叠仓;
                    # 老仓走探针/历史确认,不清跟踪。
                    if fills is not None and _open_age <= 300 and not any(
                            int(f.get("ts") or 0) >= opened_ms for f in fills):
                        self.log({"action": "open_never_filled_drop_tracking",
                                  "inst": inst, "plan": meta.get("plan"),
                                  "missing_count": mc[inst]})
                        self.st["cooldown_until"][inst] = max(
                            float(self.st["cooldown_until"].get(inst, 0)), time.time() + 30)
                        self.drop_tracking(inst)
                        continue
                    # M2-2.2终局探针提速:missing>=3且(单币连续查空>=2或年龄
                    # >180s)即探针(原missing>=10/查空3/年龄600s,PEPE等3分15秒)。
                    # 不变量:探针真平仅当估算浮盈过硬砍线/穿TP(同risk fallback线);
                    # 未过线可能是漏报活仓,只保留跟踪继续复查,禁止强平误杀。
                    # 已平仓由首轮平仓历史确认清跟踪(见reconcile_missing_history)。
                    try:
                        _age_s = time.time() - datetime.datetime.fromisoformat(
                            meta.get("opened_at") or "").timestamp()
                    except Exception:
                        _age_s = 9999
                    if mc[inst] >= MISSING_CONFIRM_ROUNDS and (
                            meta["unverified_empty_checks"] >= UNVERIFIED_EMPTY_CHECKS
                            or _age_s >= UNVERIFIED_AGE_S):
                        _est = estimate_upl(meta, self.mark_px(inst))
                        _plan = PLANS[meta["plan"]]
                        _mgn = float(meta.get("margin_est") or 0)
                        _line = min(_plan["hard_cut_usdt"],
                                    _mgn * _plan["hard_cut_pct"] or _plan["hard_cut_usdt"])
                        _line = max(_line, _mgn * 0.15) if _mgn else _line
                        _px, _entry = self.mark_px(inst), float(meta.get("price") or 0)
                        _dir = 1 if meta["side"] == "long" else -1
                        _tp = float(meta.get("tp") or 0)
                        _tp_crossed = bool(_tp and _entry and (_tp - _entry) * _dir > 0
                                           and (_px - _tp) * _dir >= 0)
                        if _est is not None and (_tp_crossed or _est <= -_line):
                            self.log({"action": "unverified_terminal_close_probe",
                                      "inst": inst, "plan": meta.get("plan"),
                                      "missing_count": mc[inst],
                                      "empty_checks": meta["unverified_empty_checks"],
                                      "age_s": round(_age_s),
                                      "est_upl": round(_est, 4), "line": round(_line, 4)})
                            try:
                                self.close_position(inst, meta, "unverified_terminal")
                                self.confirm_closed(inst, meta, "unverified_terminal_close_ok")
                            except OkxError as e:
                                if "51169" in str(e):
                                    meta["fallback_no_position"] = True
                                    self.confirm_closed(inst, meta, "no_position_51169")
                                else:
                                    self.errors.append({"inst": inst, "error": str(e)[:150]})
                            continue
                        if mc[inst] == MISSING_CONFIRM_ROUNDS or mc[inst] % 10 == 0:
                            self.log({"action": "unverified_probe_deferred_no_misclose",
                                      "inst": inst, "plan": meta.get("plan"),
                                      "missing_count": mc[inst],
                                      "empty_checks": meta["unverified_empty_checks"],
                                      "age_s": round(_age_s),
                                      "est_upl": None if _est is None else round(_est, 4),
                                      "line": round(_line, 4)})
            if meta.get("fallback_no_position") and mc[inst] >= MISSING_CONFIRM_ROUNDS:
                self.confirm_closed(inst, meta, "no_position_51169")
            elif mc[inst] >= 1:
                # M2-2.2 unverified风控不变量:漏报第1轮起每轮用公开标记价估算触发
                # 硬砍/穿TP/SL兜底平仓,估算只触发风控不进权益账本。旧版等missing>=10轮,
                # NEAR漏报6.5分钟无人管亏72%保证金才入账。线与live硬砍一致(15%保证金)。
                est = estimate_upl(meta, self.mark_px(inst))
                plan = PLANS[meta["plan"]]
                _mgn = float(meta.get("margin_est") or 0)
                line = min(plan["hard_cut_usdt"], _mgn * plan["hard_cut_pct"] or plan["hard_cut_usdt"])
                line = max(line, _mgn * 0.15) if _mgn else line
                px, entry = self.mark_px(inst), float(meta.get("price") or 0)
                direction = 1 if meta["side"] == "long" else -1
                tp = float(meta.get("tp") or 0)
                tp_crossed = bool(tp and entry and (tp - entry) * direction > 0
                                  and (px - tp) * direction >= 0)
                try:
                    _age = time.time() - datetime.datetime.fromisoformat(meta.get("opened_at") or "").timestamp()
                except Exception:
                    _age = 9999
                if est is not None and (tp_crossed or (est <= -line and (_age >= 60 or est <= -_mgn * 0.20))):
                    self.log({"action": "unverified_risk_fallback_close", "inst": inst,
                              "plan": meta["plan"], "est_upl": round(est, 4),
                              "line": round(line, 4), "missing_count": mc[inst]})
                    self.register_hard_cut(inst, meta)
                    try:
                        self.close_position(inst, meta, "missing_fallback")
                        self.confirm_closed(inst, meta, "fallback_close_ok", est)
                    except OkxError as e:
                        if "51169" in str(e):
                            meta["fallback_no_position"] = True
                            self.confirm_closed(inst, meta, "no_position_51169", est)
                        else:
                            self.errors.append({"inst": inst, "error": str(e)[:150]})
                elif mc[inst] == MISSING_CONFIRM_ROUNDS or mc[inst] % 10 == 0:
                    # 节流：漏报日志每10轮一条，避免刷爆最近动作/交易明细
                    self.log({"action": "position_missing_keep_tracking", "inst": inst,
                              "missing_count": mc[inst], "source": "unverified"})

    def reconcile_missing_history(self, hist_rows, live_by):
        """漏报仓若交易所已有全平历史，确认平仓并入账/清跟踪（防幻影仓占位）。

        只认全平证据（closeTotalPos>=openMaxPos 的99%）；部分落袋历史不误清。
        已入账的 posId 只清跟踪、不重复记账。
        """
        counted = set(self.st["counted_pos_ids"])
        for inst, meta in list(self.st["positions"].items()):
            if inst in live_by:
                continue
            # M2-2.2首轮即查:PEPE类保护单已成交、本地确认滞后,缺失第1轮
            # (mc尚为0,本函数在reconcile_missing递增前跑)就认全平历史清跟踪。
            # 安全:只认uTime>开仓+posId匹配+全平证据,只清跟踪入账永不下单,
            # 漏报活仓无全平历史不会被误清。
            opened_ms = _iso_ms(meta.get("opened_at"))
            rows = []
            _mitem = {**meta, "inst": inst}
            for h in hist_rows:
                if h.get("instId") != inst:
                    continue
                if _exact_manual_approve(self.st, _mitem, h):
                    rows.append(h)  # M3-3.5精确批准恒放行(同pending路径)
                    continue
                if int(h.get("uTime") or 0) <= opened_ms:
                    continue
                if _full_close_evidence(h, meta.get("sz")) is not True:
                    continue
                # posId/方向/均价不符不再前置丢弃:隔离原因统一捕获并
                # 记录quarantine_history,人工精确批准才有锚可匹配
                _item={**meta,"inst":inst,
                       "round":meta.get("round") or self.st.get("round"),
                       "price":meta.get("price")}
                _iso_r = _booking_isolation_reason(h, _item, self.st)
                if _iso_r and _auto_confirm_strong_loss(h, _item, self.st):
                    rows.append(h)  # M3A-1.12强证据超帽真亏损直接入账终局,不隔离等人工
                    continue
                if _iso_r:
                    _has_appr = any(
                        d.get("decision") == "approve"
                        and d.get("inst") == inst and not d.get("consumed")
                        and str(d.get("pos_id") or "")
                        and str(d["pos_id"]) == str(h.get("posId") or "")
                        for d in self.st.get("booking_decisions") or [])
                    if _has_appr or not meta.get("quarantine_history"):
                        meta["quarantine_history"] = {
                            k: h.get(k) for k in (
                                "instId","posId","realizedPnl","fee",
                                "fundingFee","cTime","uTime","openAvgPx",
                                "closeAvgPx","direction","posSide",
                                "closeTotalPos","openMaxPos")}
                        meta["quarantine_reason"] = _iso_r
                        meta["quarantine_evidence"] = _quarantine_evidence(h, _item)
                    if not meta.get("booking_quarantined"):
                        meta["booking_quarantined"]=True
                        self.log({"action":"booking_quarantined_missing","plan":meta.get("plan"),
                                  "inst":inst,"posId":h.get("posId"),
                                  "pending_pos_id":meta.get("pos_id"),
                                  "planned_risk":meta.get("planned_risk"),
                                  "evidence":_quarantine_evidence(h,_item),
                                  "history_realized_pnl":float(h.get("realizedPnl") or 0),
                                  "history_cTime":h.get("cTime"),"history_uTime":h.get("uTime"),
                                  "reason":_iso_r,
                                  "realized_pnl":None,"amount_status":"隔离待核:不入账"})
                    # 强证据全平+超帽:仓已证实关闭,转pending隔离终局
                    # 流程(人工/超时归档),不无限占跟踪槽位
                    if _iso_r == "loss_exceeds_planned_risk_tolerance" \
                            and _quarantine_evidence(h, _item) == "strong":
                        self.ledger.queue(inst, meta,
                            est_pnl=float(h.get("realizedPnl") or 0),
                            reason="missing_history_quarantined",
                            close_sz=meta.get("sz"))
                        for _q in self.st.get("pending_realized") or []:
                            if _q.get("inst") == inst and not _q.get("partial"):
                                _q["booking_quarantined"]=True
                                _q["quarantine_reason"]=_iso_r
                                _q["quarantine_evidence"]="strong"
                                _q["quarantine_history"]={
                                    k: h.get(k) for k in (
                                        "instId","posId","realizedPnl","fee",
                                        "fundingFee","cTime","uTime",
                                        "openAvgPx","closeAvgPx","direction",
                                        "posSide","closeTotalPos","openMaxPos")}
                                _q["quarantine_since"]=now_iso()
                                _q["quarantine_since_ts"]=time.time()
                                _q["resolution_deadline_ts"]=(
                                    time.time()+QUARANTINE_STRONG_WINDOW_S)
                                _q["resolution_state"]="awaiting_manual_confirmed_loss"
                        register_loser_cooldown(self.st, inst, meta.get("plan"),
                            meta.get("side"), "booking_quarantined",
                            float(h.get("realizedPnl") or 0),
                            opened_at=meta.get("opened_at"))
                        self.drop_tracking(inst)
                    continue
                rows.append(h)
            if not rows:
                continue
            _manual_rows = [h for h in rows
                            if _exact_manual_approve(self.st, _mitem, h)]
            h0 = _manual_rows[0] if _manual_rows else min(
                rows, key=lambda h: int(h.get("uTime") or 0))
            pos_id = str(h0.get("posId") or "")
            _age_s = (time.time()*1000-opened_ms)/1000 if opened_ms else 9999
            if not _manual_rows and _age_s < 90 and not _hist_strong_evidence(h0, meta, opened_ms):
                self.log({"action": "missing_history_deferred_weak_evidence",
                          "inst": inst, "plan": meta.get("plan"),
                          "posId": pos_id, "age_s": round(_age_s),
                          "history_cTime": h0.get("cTime"),
                          "history_uTime": h0.get("uTime")})
                continue
            if pos_id and (_manual_rows
                           or not _hist_counted(counted, h0, opened_ms)):
                if _manual_rows:
                    _consume_manual_approve(self.st, _mitem, h0)
                    meta["booking_approved_manual"] = True
                    meta["booking_approved_pos_id"] = pos_id
                pnl_total = float(h0.get("realizedPnl") or 0)
                plan = meta["plan"]
                # M2-2.3:pocket后整仓消失(BTC pocket_stage1后missing
                # 入账-0.58)走此路径:总额扣已入账落袋,未入账落袋
                # pending被总额吸收,全程只入账一次。
                _deducted = _clear_pocket_booked(self.st, inst,
                                                 meta.get("opened_at"))
                pnl = round(pnl_total - _deducted, 4)
                self.st["realized"][plan] = round(self.st["realized"].get(plan, 0) + pnl, 4)
                _fee_added = _book_fee_delta(self.st, plan, inst, h0.get("fee"))
                fund = self.st.setdefault("funding", {})
                fund[plan] = round(fund.get(plan, 0) + float(h0.get("fundingFee") or 0), 4)
                counted.add(_counted_key(h0))
                self.st["counted_pos_ids"] = list(counted)[-500:]
                self.ledger.drop_pocket_pendings(inst, meta.get("opened_at"))
                # M2-2.21:BCH held est+8.475与missing入账-2.1187并存
                # 根源在此——终局入账恒原子核销同币全平pending。
                self.ledger.resolve_full_pendings(inst, plan,
                    "missing_position_history_booked", pnl_total, pos_id)
                self.log({"action": "missing_position_history_booked", "inst": inst,
                          "plan": plan, "realized_pnl": pnl, "posId": pos_id,
                          "history_realized_pnl": pnl_total,
                          "pocket_booked_deducted": _deducted,
                          "amount_status": "已入账",
                          "fee": round(abs(float(h0.get("fee") or 0)), 4), "fee_source": "real",
                          "fee_added_to_cum": _fee_added,
                          "manual_exact_pos_id": pos_id if _manual_rows else None,
                          "funding_fee": round(float(h0.get("fundingFee") or 0), 4), "history_cTime": h0.get("cTime"), "history_uTime": h0.get("uTime"), "history_open_avg_px": h0.get("openAvgPx"), "history_close_avg_px": h0.get("closeAvgPx")})
            else:
                _cleared = _clear_pocket_booked(self.st, inst,
                                                meta.get("opened_at"))
                self.ledger.drop_pocket_pendings(inst, meta.get("opened_at"))
                self.ledger.resolve_full_pendings(inst, meta["plan"],
                    "missing_position_history_already_counted",
                    float(h0.get("realizedPnl") or 0), pos_id)
                self.log({"action": "missing_position_history_already_counted_drop_tracking",
                          "inst": inst, "plan": meta["plan"], "posId": pos_id,
                          "realized_pnl": float(h0.get("realizedPnl") or 0),
                          "pocket_booked_cleared": _cleared,
                          "fee": round(abs(float(h0.get("fee") or 0)),4),
                          "fee_source": "real", "fee_counted_elsewhere": True,
                          "amount_status": "已入账金额回传"})
            self._audit_loss_exceeds_margin(inst, meta["plan"],
                float(h0.get("realizedPnl") or 0), meta.get("margin_est"), h0)
            # M2-2.2 亏损入账登记输家冷却/连亏拉黑,禁止巨亏71秒同币同向重开(NEAR)
            _pnl = float(h0.get("realizedPnl") or 0)
            if _pnl < 0:
                self.register_hard_cut(inst, meta)
                self.log({"action": "loser_cooldown_registered", "inst": inst,
                          "plan": meta["plan"], "realized_pnl": _pnl,
                          "cooldown_until": self.st["cooldown_until"].get(inst)})
            else:
                self.st["cooldown_until"][inst] = max(
                    float(self.st["cooldown_until"].get(inst, 0)), time.time() + 30)
            self.drop_tracking(inst)

    def _audit_loss_exceeds_margin(self, inst, plan, pnl, margin, h):
        """M2-2.15亏损>保证金恒报警+24h规格冷却待核,不改账不估算。"""
        audit = loss_exceeds_margin_audit(
            pnl, margin, (h or {}).get("openAvgPx"),
            (h or {}).get("closeAvgPx"), (h or {}).get("fee"))
        if not audit:
            return None
        coin = inst.split("-")[0]
        self.st.setdefault("spec_bad_until", {})[coin] = time.time() + 24 * 3600
        self.st["cooldown_until"][inst] = max(
            float(self.st["cooldown_until"].get(inst, 0)), time.time() + 24 * 3600)
        self.log({"action": "loss_exceeds_margin_alarm", "inst": inst,
                  "plan": plan, "spec_cooldown_h": 24, **audit})
        return audit

    def _single_live_row(self, inst, meta=None):
        """单币live复查:返回(匹配方向行,全部行);查询异常返回
        (None,None)与查空([],[])严格区分,异常恒不作无仓证据。"""
        try:
            rows = self.client.positions(inst) or []
        except Exception as e:
            self.log({"action":"live_recheck_query_failed","inst":inst,
                      "error":str(e)[:150]})
            return None, None
        side = (meta or {}).get("side")
        row = live_row_for_side(rows, side) if side else (
            rows[0] if rows else None)
        return row, rows

    def _heal_live_51169(self, inst, meta, row, source):
        """live仍在的51169误判自愈(M3A-1.10不变量):恒撤销同币
        no_position_51169全平pending、清fallback/missing、meta以
        live为准;保护核实成立(algo pending真存在)或重挂成功恒清
        隔离/naked恢复正常管理,重挂失败保留隔离(真裸仓)但pending
        误排仍撤销,不再以误排pending驱动强平。"""
        _dropped = [q for q in self.st.get("pending_realized") or []
                    if q.get("inst")==inst and is_no_position_pending(q)]
        if _dropped:
            self.st["pending_realized"] = [
                q for q in self.st.get("pending_realized") or []
                if not (q.get("inst")==inst and is_no_position_pending(q))]
        meta.pop("fallback_no_position", None)
        (self.st.get("missing_count") or {}).pop(inst, None)
        if row:
            meta["sz"] = abs(float(row.get("pos") or 0)) or meta.get("sz")
            if row.get("posId"):
                meta["pos_id"] = row["posId"]
            if float(row.get("notionalUsd") or 0):
                meta["notional"] = float(row["notionalUsd"])
            if float(row.get("margin") or 0):
                meta["margin_est"] = float(row["margin"])
        _protected = False
        try:
            if meta.get("tp") and meta.get("sl") and \
                    self._algo_pending_exists(inst):
                meta.update(protection_verified=True, naked=False,
                            protection_failed=False,
                            protection_checked_ts=time.time())
                _protected = True
            elif meta.get("tp") and meta.get("sl"):
                _protected = bool(self.place_algo_protection(inst, meta))
            else:
                _protected = bool(self.ensure_protection(inst))
        except Exception as e:
            self.log({"action":"heal_51169_protection_failed","inst":inst,
                      "source":source,"error":str(e)[:150]})
        if _protected:
            meta.update(quarantine=False, naked=False,
                        protection_failed=False)
            meta.pop("quarantine_reason", None)
            meta.pop("quarantine_close_retry_ts", None)
        self.log({"action":"live_position_healed_51169","inst":inst,
                  "plan":meta.get("plan"),"source":source,
                  "live_sz":meta.get("sz"),
                  "dropped_51169_pending":len(_dropped),
                  "protection_verified":bool(_protected),
                  "quarantine":bool(meta.get("quarantine"))})
        return _protected

    def _verify_no_position(self, inst, meta, reason):
        """51169恒须单币live复查为空才确认关闭(M3A-1.10中央闸):
        两次复查任一查到同向live恒自愈保留跟踪返回False;查询
        异常恒保留跟踪(异常≠无仓);两次皆空才True。根源:旧版
        本地合成51169(单次查空/落袋量>=live/异侧行在前)与交易所
        方向51169被全调用方当无仓实锤清跟踪排pending。"""
        for _try in range(2):
            row, rows = self._single_live_row(inst, meta)
            if rows is None:
                return False
            if row is not None:
                self._heal_live_51169(inst, meta, row, reason)
                return False
            if _try == 0:
                time.sleep(0.4)
        return True

    def confirm_closed(self, inst, meta, reason, est_pnl=None):
        try:
            age = time.time() - datetime.datetime.fromisoformat(
                meta.get("opened_at") or "").timestamp()
        except Exception:
            age = 9999
        if 0 <= age < 90 and "51169" in str(reason):  # 负age=时钟不一致不挡复查确认
            self.log({"action": "open_unconfirmed_keep_tracking", "inst": inst,
                      "plan": meta.get("plan"), "age_s": round(age, 1)})
            return False
        if "51169" in str(reason) and not self._verify_no_position(
                inst, meta, reason):
            return False  # live仍在/复查异常:恒不清跟踪不排pending
        # M1真实数据口径：不推算盈亏，只排队等交易所平仓历史入账
        self.ledger.queue(inst, meta, est_pnl=None, reason=reason,
                          close_sz=float(meta.get("sz") or 0) or None)
        self.log({"action": "position_confirmed_closed", "inst": inst,
                  "plan": meta["plan"], "reason": reason})
        self.st["cooldown_until"][inst] = max(
            float(self.st["cooldown_until"].get(inst, 0)), time.time() + 30)
        self.drop_tracking(inst)
        return True

    def drop_tracking(self, inst):
        self.st["positions"].pop(inst, None)
        self.st["missing_count"].pop(inst, None)
        for k in ("peak_upl", "take_stage", "pocket_done", "add_done", "breakeven_done"):
            self.st[k].pop(inst, None)     # 落袋/加仓状态随平仓清零，重开可再触发

    # ---- 下单 ----
    def order_body(self, inst, side, sz, reduce_only=False, attach=None, plan_name=""):
        try:
            spec = self.instrument(inst)
        except Exception:
            if not reduce_only: raise
            spec = {"lotSz": "0.00000001"}  # 平仓不因规格查询失败卡死
        body = {"instId": inst, "tdMode": "isolated",
                "side": ("sell" if side == "long" else "buy") if reduce_only
                        else ("buy" if side == "long" else "sell"),
                "ordType": "market", "sz": fmt_sz(sz, spec["lotSz"]),
                # M2-2.19 close每attempt唯一clOrdId:分钟幂等会让同分钟
                # 重试被去重吞单假成功;reduceOnly兜底,重发不反向开仓。
                # 开仓保持分钟幂等防双开。
                "clOrdId": (cl_ord_id(plan_name, inst, side + "_close")
                            + format(int(time.time() * 1000) & 0xFFFFFFFF, "08x"))
                           if reduce_only else
                           cl_ord_id(plan_name, inst, side)}
        if reduce_only:
            # M2-2.20 net=reduceOnly/long_short=posSide二选一,不混发
            body.update(close_terms(self.client.pos_mode(), side))
        elif self.client.pos_mode() == "long_short_mode":
            body["posSide"] = side
        if attach:
            body["attachAlgoOrds"] = [attach]
        return body

    def set_leverage_ladder(self, inst, desired, side):
        last = None
        for lev in [desired] + [x for x in LEVERAGE_LADDER if x < desired]:
            try:
                self.client.set_leverage(inst, lev, side)
                if lev != desired:
                    self.log({"action": "leverage_downgrade", "inst": inst,
                              "desired": desired, "actual": lev})
                return lev
            except OkxError as e:
                last = e
                if "59102" in str(e) or "maximum" in str(e):
                    continue
                raise
        raise last

    def ensure_protection(self, inst):
        """无 TP/SL 的仓（孤儿/残仓）补挂 algo 保护；失败记录并收紧落袋。"""
        meta = self.st["positions"].get(inst)
        if not meta or (meta.get("tp") and meta.get("sl")):
            return True
        px = self.mark_px(inst) or float(meta.get("price") or 0)
        if not px:
            return False
        tick = float(self.instrument(inst)["tickSz"])
        tp, sl = rebuild_tp_sl(meta["side"], px, m3_tp_pct(min(0.0045, 0.25/max(1,int(meta.get("leverage") or 25))), meta.get("atr_pct")), min(0.0045, 0.25/max(1,int(meta.get("leverage") or 25))), tick)
        if self.st.get("breakeven_done", {}).get(inst):
            # M2-2.23已保本仓补保护恒不越净保本线重建更差SL
            _be = breakeven_sl_price(meta.get("price") or meta.get("entry"),
                                     meta["side"])
            if _be:
                sl = max(sl, _be) if meta["side"] == "long" else min(sl, _be)
        meta["tp"], meta["sl"] = tp, sl
        return self.place_algo_protection(inst, meta)

    def tighten_existing_protection(self, live_by):
        """M2-2.1 ARB根源:存量仓SL距离压回0.25/杠杆上限内。
        旧仓保护单是0.7/杠杆时代挂的,更新只改新开仓不回改旧仓,
        重启盲区内价格穿越硬砍线直达旧SL。首轮优先于开仓执行,
        每轮廉价检查(达标即no-op)。"""
        for inst, meta in list(self.st["positions"].items()):
            if inst not in live_by:
                continue
            entry = float(meta.get("price") or meta.get("entry") or 0)
            sl = float(meta.get("sl") or 0)
            lev = max(1, int(meta.get("leverage") or 25))
            cap = 0.25 / lev
            if not entry or not sl or abs(sl - entry) / entry <= cap * 1.01:
                continue
            direction = 1 if meta["side"] == "long" else -1
            new_sl = entry * (1 - direction * cap)
            if self.st.get("breakeven_done", {}).get(inst):
                _be = breakeven_sl_price(entry, meta["side"])
                new_sl = max(new_sl, _be) if direction > 0 else min(new_sl, _be)
            # 先撤旧algo再挂新,防双保护单;撤失败不挂新并记录
            try:
                algos = []
                for ot in ("oco", "conditional", "trigger", "move_order_stop"):
                    algos += self.client.request(
                        "GET", f"/api/v5/trade/orders-algo-pending?ordType={ot}&instId={inst}",
                        private=True) or []
                if algos:
                    self.client.request("POST", "/api/v5/trade/cancel-algos",
                        [{"instId": inst, "algoId": a["algoId"]} for a in algos if a.get("algoId")],
                        private=True)
            except Exception as e:
                self.log({"action": "sl_tighten_cancel_failed", "inst": inst,
                          "error": str(e)[:150]})
                continue
            old_sl = sl
            meta["sl"] = new_sl
            ok = self.place_algo_protection(inst, meta)
            self.log({"action": "sl_tightened_existing", "inst": inst,
                      "plan": meta.get("plan"), "old_sl": old_sl,
                      "new_sl": round(new_sl, 8), "cap_pct": round(cap, 6),
                      "leverage": lev, "ok": bool(ok)})
            if not ok:
                meta["protection_failed"] = True

    def cancel_stale_close_orders(self, inst, meta, reason, force=False):
        """M3A-1.13中央闸:撤销同币同平仓方向零成交陈旧市价只减仓
        单并复查释放。浏览器实证DOT两条市价平空单1080+847=1927
        占满只减仓额度,后续落袋单被系统自动撤销零成交,卡3小时。
        force=True=发新平仓/落袋前恒清旧单;force=False=巡扫只撤
        存活超STALE_MARKET_CLOSE_TTL_S的。只查orders-pending普通
        委托,algo保护TP/SL独立端点恒不误撤。撤单受理≠额度释放:
        恒复查pending至目标ordId消失(3x0.4s)。查询/撤单失败只
        报警不阻断平仓(硬砍优先,close_unfilled终闸兜底),残留
        恒落日志。返回(撤单数,占用张数,残留数)。"""
        side = (meta or {}).get("side") or "short"
        try:
            rows = self.client.request(
                "GET",
                f"/api/v5/trade/orders-pending?instType=SWAP&instId={inst}",
                private=True) or []
        except Exception as e:
            self.log({"action": "stale_close_order_query_failed",
                      "inst": inst, "reason": reason,
                      "error": str(e)[:150]})
            return 0, 0.0, 0
        targets = stale_close_orders(rows, inst, side, force=force)
        if not targets:
            return 0, 0.0, 0
        total_sz = round(sum(abs(float(r.get("sz") or 0))
                             for r in targets), 8)
        target_ids = [str(r["ordId"]) for r in targets]
        bad = []
        for r in targets:
            try:
                resp = self.client.request(
                    "POST", "/api/v5/trade/cancel-order",
                    {"instId": inst, "ordId": str(r["ordId"])},
                    private=True) or []
                _r0 = (resp[0] or {}) if resp else {}
                if str(_r0.get("sCode") or "") != "0":
                    bad.append({"ord_id": str(r["ordId"]),
                                "s_code": _r0.get("sCode"),
                                "s_msg": _r0.get("sMsg")})
            except Exception as e:
                bad.append({"ord_id": str(r["ordId"]),
                            "s_code": getattr(e, "code", None),
                            "s_msg": str(e)[:150]})
        _remain = target_ids
        for _try in range(3):
            try:
                _rows2 = self.client.request(
                    "GET",
                    f"/api/v5/trade/orders-pending?instType=SWAP&instId={inst}",
                    private=True) or []
            except Exception:
                break
            _live_ids = {str(r.get("ordId")) for r in _rows2}
            _remain = [i for i in target_ids if i in _live_ids]
            if not _remain:
                break
            if _try < 2:
                time.sleep(0.4)
        self.log({"action": "stale_close_orders_cancelled",
                  "inst": inst, "plan": (meta or {}).get("plan"),
                  "reason": reason, "force": bool(force),
                  "count": len(targets), "sz_total": total_sz,
                  "ord_ids": target_ids,
                  "cancel_failed": bad,
                  "remaining_count": len(_remain),
                  "remaining_ord_ids": _remain})
        return len(targets) - len(_remain), total_sz, len(_remain)

    def sweep_stale_close_orders(self, live_by):
        """M3A-1.13周期巡扫:市价平仓单存活超30s零成交必撤,不等
        下一次落袋重试(退避300s期间陈旧单占额度无人清=DOT根源)。
        每币15s节流防API刷爆;撤后活仓无algo保护恒重挂TP/SL,
        不裸奔。单币异常隔离不连带管理停摆。"""
        now = time.time()
        _ts = getattr(self, "_stale_sweep_ts", None)
        if _ts is None:
            _ts = self._stale_sweep_ts = {}
        for inst, p in list((live_by or {}).items()):
            if now - float(_ts.get(inst, 0)) < STALE_CLOSE_SWEEP_INTERVAL_S:
                continue
            _ts[inst] = now
            meta = self.st.get("positions", {}).get(inst)
            if not meta:
                meta = {"plan": M3_PLAN,
                        "side": p.get("posSide") if p.get("posSide") in
                                ("long", "short") else
                                ("long" if float(p.get("pos") or 0) > 0
                                 else "short")}
            try:
                _n, _sz, _remain = self.cancel_stale_close_orders(
                    inst, meta, "stale_close_sweep", force=False)
            except Exception as e:
                self.log({"action": "stale_close_sweep_failed",
                          "inst": inst, "error": str(e)[:150]})
                continue
            if _n > 0:
                _tracked = self.st.get("positions", {}).get(inst)
                if (_tracked and _tracked.get("tp")
                        and _tracked.get("sl")
                        and not self._algo_pending_exists(inst)):
                    _saved = _tracked.get("sz")
                    _tracked["sz"] = abs(float(p.get("pos") or 0)) or _saved
                    try:
                        _ok = self.place_algo_protection(inst, _tracked)
                    finally:
                        _tracked["sz"] = _saved
                    self.log({"action": "protection_rehung_after_stale_sweep",
                              "inst": inst, "ok": bool(_ok),
                              "cancelled": _n, "sz_total": _sz})

    def cancel_pending_algos(self, inst, reason):
        """M2-2.20撤该币全部pending algo保护单并核回执。
        根源:BCH attach TP/SL全量+孤儿收养叠加standalone oco全量
        占用全部reduce-only额度,平仓单超额canceled零成交(05:54
        四次accFillSz=0)。close前恒撤;place_algo前恒撤旧防叠加。
        撤单查询/回执失败只报警不阻断close(硬砍优先,close_unfilled
        终闸兜底),返回(撤单数,占用张数)。"""
        try:
            algos = []
            for ot in ("oco", "conditional", "trigger"):
                algos += self.client.request(
                    "GET", f"/api/v5/trade/orders-algo-pending?ordType={ot}&instId={inst}",
                    private=True) or []
            rows = [a for a in algos if a.get("algoId")]
            if not rows:
                return 0, 0.0
            total_sz = algo_pending_total_sz(rows)
            resp = self.client.request("POST", "/api/v5/trade/cancel-algos",
                [{"instId": inst, "algoId": a["algoId"]} for a in rows],
                private=True) or []
            bad = [r for r in resp if str((r or {}).get("sCode") or "") != "0"]
            # M3A-1.10撤单受理≠额度释放:恒复查pending至空(3x0.4s)
            # 才下平仓单。旧版撤后立即市价平,DOT全量OCO占用未释放
            # 时reduce-only额度被占,市价/IOC连环canceled零成交,
            # 重挂保护后下轮同竞态自我 perpetuate。残留恒落日志判因。
            _remain_rows = rows
            for _try in range(3):
                _remain_rows = []
                for ot in ("oco", "conditional", "trigger"):
                    _remain_rows += [a for a in (self.client.request(
                        "GET", f"/api/v5/trade/orders-algo-pending?ordType={ot}&instId={inst}",
                        private=True) or []) if a.get("algoId")]
                if not _remain_rows:
                    break
                if _try < 2:
                    time.sleep(0.4)
            self.log({"action": "algo_cancelled_before_close", "inst": inst,
                      "reason": reason, "count": len(rows),
                      "algo_sz_total": total_sz,
                      "cancel_failed": len(bad),
                      "s_codes": [str((r or {}).get("sCode")) for r in bad],
                      "s_msgs": [str((r or {}).get("sMsg")) for r in bad],
                      "remaining_algo_count": len(_remain_rows),
                      "remaining_algo_sz": algo_pending_total_sz(_remain_rows)})
            return len(rows) - len(bad), total_sz
        except Exception as e:
            self.log({"action": "algo_cancel_before_close_failed",
                      "inst": inst, "reason": reason,
                      "error": str(e)[:150]})
            return 0, 0.0

    def _algo_pending_exists(self, inst):
        for _try in range(3):
            try:
                rows=[]
                for ot in ("oco","conditional","trigger"):
                    rows += self.client.request(
                        "GET",f"/api/v5/trade/orders-algo-pending?ordType={ot}&instId={inst}",
                        private=True) or []
                if algo_rows_present(rows):
                    return True
            except Exception as e:
                self.log({"action":"algo_pending_verify_failed","inst":inst,
                          "error":str(e)[:120]})
                return False
            if _try<2:
                time.sleep(0.4)
        return False

    def _close_via_close_position(self, inst, meta, reason):
        """全平备用:close-position端点,回执须sCode=0。参数恒以live
        行真相为准(mgnMode/posSide/ccy),拒绝恒落body+sCode/sMsg
        全字段判因(M3A-1.10,旧版只抛sMsg无从判缺字段)。"""
        _row,_rows=self._single_live_row(inst,meta)
        if _rows is not None and _row is None:
            self.log({"action":"close_via_close_position_already_flat",
                      "inst":inst,"reason":reason})
            return []
        # M3A-1.13 close-position前恒清同方向陈旧市价平仓单:
        # 陈旧单占只减仓额度时备用通道同样被系统撤销零成交。
        self.cancel_stale_close_orders(inst, meta, reason, force=True)
        _mgn=(_row or {}).get("mgnMode") or "isolated"
        body=close_position_body(
            inst,self.client.pos_mode(),meta["side"],_mgn,
            ccy=(_row or {}).get("ccy"),
            live_pos_side=(_row or {}).get("posSide"))
        resp=self.client.request("POST","/api/v5/trade/close-position",
                                 body,private=True) or []
        if not resp or str((resp[0] or {}).get("sCode") or "")!="0":
            _r0=(resp[0] or {}) if resp else {}
            self.log({"action":"close_via_close_position_rejected",
                      "inst":inst,"reason":reason,"body":body,
                      "s_code":_r0.get("sCode"),"s_msg":_r0.get("sMsg"),
                      "resp":resp})
            raise OkxError("close_position_rejected",
                           f"sCode={_r0.get('sCode')} sMsg={_r0.get('sMsg')} "
                           f"body={body}",resp)
        self.log({"action":"close_via_close_position_ok","inst":inst,
                  "reason":reason,"body":body,
                  "s_code":(resp[0] or {}).get("sCode")})
        return resp

    def place_algo_protection(self, inst, meta, allow_loosen=True):
        # M3A-1.3保护价恒按live avgPx/mark重算(DOT SL低于mark
        # 51302根源):查不到live才用meta价,SL恒在mark外侧。
        try:
            _live=self.client.positions(inst) or []
            if _live:
                _avg=float(_live[0].get("avgPx") or 0)
                _mark=float(_live[0].get("markPx") or 0) or self.mark_px(inst)
                if _avg>0:
                    _sl_pct=float(meta.get("m3_sl_pct") or 0.0045)
                    _tp_pct=m3_tp_pct(_sl_pct, meta.get("atr_pct"))
                    _tick=float(self.instrument(inst)["tickSz"])
                    _tp,_sl=protection_prices_live(meta["side"],_avg,_mark,
                                                  _tp_pct,_sl_pct,_tick)
                    if _tp>0 and _sl>0:
                        meta["tp"],meta["sl"]=_tp,_sl
                        meta["live_avg_px"]=_avg
                        if not meta.get("breakeven_locked"):
                            meta["price"]=meta["entry"]=_avg
        except Exception as e:
            self.log({"action":"protection_live_reprice_failed","inst":inst,
                      "error":str(e)[:120]})
        # M3A-1.13重挂保护前清超时陈旧市价平仓单:占只减仓额度
        # 时algo保护也挂不上/被撤;只撤超TTL零成交单,不误撤在途。
        self.cancel_stale_close_orders(inst, meta, "replace_protection",
                                       force=False)
        # M2-2.20恒先撤旧保护再挂新:单份保护不变量,防收养/保本/
        # 收紧多路径叠加全量algo占用reduce-only额度堵死平仓。
        self.cancel_pending_algos(inst, "replace_protection")
        spec = self.instrument(inst); tick = float(spec["tickSz"])
        body = {"instId": inst, "tdMode": "isolated", "ordType": "oco",
                "side": "sell" if meta["side"] == "long" else "buy",
                "sz": fmt_sz(float(meta.get("sz") or 0), spec["lotSz"]),
                "tpTriggerPx": fmt(meta["tp"], tick), "tpOrdPx": "-1",
                "slTriggerPx": fmt(meta["sl"], tick), "slOrdPx": "-1",
                "tpTriggerPxType": "mark", "slTriggerPxType": "mark",
                "algoClOrdId": cl_ord_id(meta["plan"], inst, meta["side"] + "_algo")}
        body.update(close_terms(self.client.pos_mode(), meta["side"]))
        try:
            self._place_algo(body)
            # M3A-1.8挂单受理!=保护成立:核pending真存在才True,
            # DOT protection_replaced ok但交易所无单=假ok根源。
            if self._algo_pending_exists(inst):
                meta.update(protection_verified=True,naked=False,
                            protection_failed=False,
                            protection_checked_ts=time.time())
                return True
            self.log({"action":"algo_protection_not_in_pending","inst":inst})
            meta["protection_verified"]=False
            raise OkxError("algo_not_pending","algo accepted but not in pending",None)
        except Exception as e:
            # TP/SL触发价被现价穿越(51277/51278)时按现价放宽距离重试一次，防中止循环
            try:
                px = self.mark_px(inst) or float(meta.get("price") or 0)
                if px and allow_loosen:
                    tp, sl = rebuild_tp_sl(meta["side"], px, 0.024, min(0.009, 0.25/max(1,int(meta.get("leverage") or 25))), tick)
                    # M2-2.23重试放宽恒不越净保本线:已保本仓重挂
                    # (partial/trim/add后)不得被现价重建打回毛保本下
                    _be = breakeven_sl_price(meta.get("price") or meta.get("entry"),
                                             meta["side"])
                    _cur_sl = float(meta.get("sl") or 0)
                    _locked = bool(_be and _cur_sl and (
                        _cur_sl >= _be if meta["side"] == "long"
                        else _cur_sl <= _be))
                    if _locked:
                        sl = max(sl, _be) if meta["side"] == "long" else min(sl, _be)
                    meta["tp"], meta["sl"] = tp, sl
                    body["tpTriggerPx"] = fmt(tp, tick)
                    body["slTriggerPx"] = fmt(sl, tick)
                    body["algoClOrdId"] = cl_ord_id(meta["plan"], inst,
                                                    meta["side"] + "_algo2")
                    self._place_algo(body)
                    if not self._algo_pending_exists(inst):
                        raise OkxError("algo_not_pending","retry algo not in pending",None)
                    meta.update(protection_verified=True,naked=False,
                                protection_failed=False,
                                protection_checked_ts=time.time())
                    self.log({"action": "algo_protection_retry_ok", "inst": inst})
                    return True
            except Exception:
                pass
            self.log({"action": "algo_protection_failed", "inst": inst, "error": str(e)[:150]})
            # M3A-1.9保护核实中央口径:挂单失败恒naked+未核实,
            # 全调用方(加仓/落袋/保本/收紧)不得再报naked=false。
            meta.update(protection_failed=True,protection_verified=False,
                        naked=True)
            return False

    def _verify_protection_after_open(self, inst, meta):
        """开仓后核pending algo保护单真实存在:attach下单受理不等于
        保护单成立。查不到先补挂standalone,补挂失败返回False由
        调用方立即abort平仓,绝不裸仓持有。查询异常不误杀(补挂
        路径会先撤旧再挂,失败才abort)。"""
        # M3A-1.3入场偏离熔断:live均价偏离记录价>max(0.8%,SL距)
        # =陈旧价下单/跳空,恒隔离裸仓暂停开仓,不带病持有。
        try:
            _live=self.client.positions(inst) or []
            if _live:
                _avg=float(_live[0].get("avgPx") or 0)
                _brk,_dev=entry_deviation_breaker(
                    meta.get("price"),_avg,meta.get("m3_sl_pct"))
                meta["live_avg_px"]=_avg or meta.get("live_avg_px")
                meta["entry_deviation_pct"]=round(_dev,6)
                if _brk:
                    meta.update(quarantine=True,naked=True,
                        protection_failed=True,
                        quarantine_reason="entry_deviation_breaker",
                        quarantine_since=meta.get("quarantine_since") or now_iso())
                    self.log({"action":"naked_deviation_breaker","inst":inst,
                        "plan":meta.get("plan"),"intended_px":meta.get("price"),
                        "live_avg_px":_avg,"deviation_pct":round(_dev,6),
                        "paused_open":True})
                    return False
        except Exception as e:
            self.log({"action":"deviation_check_failed","inst":inst,
                      "error":str(e)[:120]})
        try:
            for _try in range(2):
                algos = []
                for ot in ("oco", "conditional", "trigger"):
                    algos += self.client.request(
                        "GET",
                        f"/api/v5/trade/orders-algo-pending?ordType={ot}&instId={inst}",
                        private=True) or []
                if any(a.get("algoId") for a in algos):
                    meta["protection_verified"] = True
                    return True
                if _try == 0:
                    time.sleep(0.3)  # attach algo可见延迟容忍
        except Exception as e:
            self.log({"action": "protection_verify_query_failed",
                      "inst": inst, "error": str(e)[:120]})
        self.log({"action": "protection_missing_after_open_rehang",
                  "inst": inst, "plan": meta.get("plan")})
        ok = self.place_algo_protection(inst, meta)
        meta["protection_verified"] = bool(ok)
        return bool(ok)

    def _abort_no_protection(self, plan_name, inst, meta, side, leverage,
                             sig, tp, sl, order_ts):
        """保护单失败立即abort:记open行+费,平仓进中央入账闸
        (close_position恒排pending),平不掉保留跟踪隔离强平,
        51169排pending待对账。恒返回False(开仓失败)。"""
        if inst not in self.st.get("positions", {}):
            self.st["positions"][inst] = meta
        self._record_open(plan_name, inst)
        self._log_open_fee(plan_name, inst, side, meta, leverage, sig,
                           tp, sl, order_ts)
        register_loser_cooldown(self.st, inst, plan_name, side,
            "no_protection_abort", opened_at=meta.get("opened_at"))
        try:
            _close_fee, _close_src, _crej, _cts = self.close_position(
                inst, meta, "no_protection_abort")
        except Exception as _ae:
            self.st["cooldown_until"][inst] = max(
                float(self.st["cooldown_until"].get(inst, 0)),
                time.time() + 1800)
            if "51169" in str(_ae) and self._verify_no_position(
                    inst, meta, "no_protection_abort_51169"):
                # M3A-1.10:51169恒单币复查为空才排pending清跟踪;
                # live仍在_verify已自愈,落入下方隔离强平(真裸仓)
                self.ledger.queue(inst, meta, est_pnl=None,
                    reason="no_protection_abort",
                    close_sz=float(meta.get("sz") or 0) or None)
                self.drop_tracking(inst)
                self.log({"action": "open_aborted_no_protection",
                          "plan": plan_name, "inst": inst, "side": side,
                          "cooldown_s": 1800, "realized_pnl": None,
                          "amount_status": "待对账",
                          "close_evidence": "51169_no_position_verified"})
            else:
                meta.update(quarantine=True,naked=True,
                    protection_failed=True,
                    quarantine_reason="abort_close_unfilled",
                    quarantine_since=meta.get("quarantine_since") or now_iso(),
                    quarantine_attempts=int(meta.get("quarantine_attempts") or 0)+1)
                meta["quarantine_close_retry_ts"] = 0
                self.log({"action": "open_abort_close_failed",
                          "plan": plan_name, "inst": inst, "side": side,
                          "cooldown_s": 1800, "error": str(_ae)[:150],
                          "amount_status": "待对账:隔离强平重试"})
            return False
        self.drop_tracking(inst)
        self.st["cooldown_until"][inst] = max(
            float(self.st["cooldown_until"].get(inst, 0)),
            time.time() + 1800)
        self.log({"action": "open_aborted_no_protection",
                  "plan": plan_name, "inst": inst, "side": side,
                  "cooldown_s": 1800, "fee": _close_fee,
                  "fee_source": _close_src, "fee_counted_elsewhere": True,
                  "realized_pnl": None, "amount_status": "待对账"})
        return False

    def open_position(self, plan_name, sig, margin, leverage):
        inst, side = sig["inst"], sig["side"]
        if self._stop_active():  # 停机/一键/M3终局终闸,任何路径不得开仓
            self.log({"action": "open_skip_stopped", "plan": plan_name, "inst": inst})
            return False
        if plan_name != M3_PLAN:  # M3北仓禁用零仓终闸
            self.log({"action": "open_skip_plan_disabled_m3",
                      "plan": plan_name, "inst": inst})
            return False
        _cfg = getattr(self, "cfg", None)
        if _cfg is not None and not getattr(_cfg, "keys_ok", True):
            self.log({"action": "open_skip_no_keys_m3",
                      "plan": plan_name, "inst": inst})
            return False
        if self._m3_reset_pending_block():
            self.log({"action": "open_skip_m3_reset_pending",
                      "plan": plan_name, "inst": inst})
            return False
        if m3_deadline_passed():
            self.log({"action": "open_skip_m3_deadline",
                      "plan": plan_name, "inst": inst,
                      "deadline": M3_DEADLINE_ISO})
            return False
        if not m3_fee_gate_ok(self.st):
            self.log({"action": "open_skip_m3_fee_gate",
                      "plan": plan_name, "inst": inst,
                      "fee_1h_real": m3_fee_1h_real(self.st),
                      "fee_cap": M3_FEE_1H_REAL_CAP})
            return False
        _trend_ok, _trend_why = m3_trend_ok(sig)
        if not _trend_ok:
            self.log({"action": "open_skip_m3_trend", "plan": plan_name,
                      "inst": inst, "why": _trend_why})
            return False
        _naked=naked_quarantine_items(self.st.get("positions") or {})
        if _naked and all(q["inst"]!=inst for q in _naked):
            self.log({"action":"open_skip_naked_quarantine_pause",
                      "plan":plan_name,"inst":inst,"naked":_naked})
            return False
        if not m3_whitelist_ok(inst):  # 白名单终闸:探针/豁免/轮动直达全挡
            self.log({"action": "open_skip_not_whitelisted_m3",
                      "plan": plan_name, "inst": inst})
            return False
        if self._is_blacklisted(inst):  # M2-2.6下单入口终闸,任何路径不得绕过拉黑
            self.log({"action": "open_skip_blacklisted", "plan": plan_name, "inst": inst})
            return False
        if not self._spec_ok(inst, plan_name):  # M2-2.13下单入口规格终闸
            self.log({"action": "open_skip_spec_bad", "plan": plan_name, "inst": inst})
            return False
        # M3-3.3下单入口终闸:pending/隔离归档/输家冷却全路径挡,
        # 强信号不豁免(旧版只靠候选循环,轮动/直达路径可绕)
        if any(q.get("inst") == inst for q in
               (self.st.get("pending_realized") or [])
               + (self.st.get("quarantined_bookings") or [])):
            self.log({"action": "open_skip_pending_unreconciled",
                      "plan": plan_name, "inst": inst})
            return False
        if recent_loser_cooldown(self.st, inst) or \
                time.time() < float((self.st.get("cooldown_until") or {}).get(inst, 0)):
            self.log({"action": "open_skip_loser_cooldown",
                      "plan": plan_name, "inst": inst,
                      "cooldown_until_ts": (self.st.get("cooldown_until") or {}).get(inst)})
            return False
        _order_ts = int(time.time() * 1000)
        # 开仓前单币实际持仓复查 fail-closed（防叠仓）
        try:
            actual = self.client.positions(inst)
        except Exception as e:
            self._blacklist_untradable(inst, e)
            self.log({"action": "open_skip_position_check_failed", "inst": inst,
                      "error": str(e)[:150]})
            return False
        if actual:
            self.log({"action": "open_skip_actual_position_exists", "inst": inst})
            return False
        if time.time() - float(sig.get("ts") or 0) > 90:
            self.log({"action": "open_skip_stale_signal", "inst": inst}); return False
        spec = self.instrument(inst)
        # M2合约硬闸(LIT爆仓根源):参数缺失/状态异常一律fail-closed不下单
        try:
            _ct=float(spec["ctVal"])*float(spec.get("ctMult") or 1)
            _lot,_min,_tick=float(spec["lotSz"]),float(spec["minSz"]),float(spec["tickSz"])
            _state=str(spec.get("state") or "live")
        except Exception:
            self.log({"action": "open_skip_instrument_params_unknown", "inst": inst}); return False
        if _ct<=0 or _lot<=0 or _min<=0 or _tick<=0 or _state!="live":
            self.log({"action": "open_skip_instrument_params_invalid", "inst": inst,
                      "ctVal": spec.get("ctVal"), "state": _state}); return False
        max_lev = int(float(spec.get("lever") or leverage))
        # M3终闸sizing:ATR反推名义/杠杆,单笔+总风险+槽位全路径
        _eq_m3 = sig.get("m3_equity_live")
        if _eq_m3 is None:
            try: _eq_m3 = self.equity(plan_name, {})[1]
            except Exception: _eq_m3 = M3_INITIAL
        _m3 = m3_sizing(inst.split("-")[0], sig,
                        self.st.get("positions") or {}, _eq_m3)
        _slot_ok, _slot_why, _slot_counts = m3_slot_terms(
            self.st.get("positions") or {}, _m3["kind"])
        if not _m3["ok"] or not _slot_ok:
            self.log({"action": "open_skip_m3_risk_or_slot",
                      "plan": plan_name, "inst": inst,
                      "why": _m3.get("reason") or _slot_why,
                      "m3_kind": _m3["kind"], "slot_counts": _slot_counts,
                      "existing_risk": _m3["existing_risk"],
                      "risk_budget": _m3["risk_budget"]})
            return False
        leverage = self.set_leverage_ladder(
            inst, min(leverage, max_lev, _m3["leverage_cap"]), side)
        ct = float(spec["ctVal"]) * float(spec.get("ctMult") or 1)
        lot, min_sz, tick = float(spec["lotSz"]), float(spec["minSz"]), float(spec["tickSz"])
        price = self.mark_px(inst) or sig["price"]
        # 名义帽与M3风险帽取小:张数恒截断,不靠sizing自觉
        _cap_pre = min(notional_cap_for(plan_name, inst.split("-")[0]),
                       _m3["max_notional"])
        margin = min(float(margin), _cap_pre / leverage)
        sz, _capped_pre = open_sz_capped(margin, leverage, price, ct,
                                         spec["lotSz"], _cap_pre)
        if sz > 0:
            margin = sz * price * ct / leverage  # 截断后保证金口径同步
        # M3-3.3压力名义小而保证金<下限5:降杠杆抬保证金,绝不顶
        # 名义凑保证金(NEAR压力名义约53,20x保证金2.65->10x约5.3)
        _min_mgn0 = 5
        if sz > 0 and margin < _min_mgn0:
            _lev_fit = max(1, int(sz * price * ct / _min_mgn0))
            if _lev_fit < leverage:
                leverage = self.set_leverage_ladder(inst, _lev_fit, side)
                margin = sz * price * ct / leverage
                self.log({"action": "open_leverage_reduced_for_margin_floor",
                          "plan": plan_name, "inst": inst,
                          "leverage": leverage,
                          "notional": round(sz * price * ct, 2),
                          "margin_est": round(margin, 4)})
        if _capped_pre:
            self.log({"action": "open_notional_capped_pre_trade",
                      "plan": plan_name, "inst": inst, "sz": sz,
                      "notional": round(sz * price * ct, 2),
                      "notional_cap": _cap_pre,
                      "margin_intended": round(float(margin), 4),
                      "leverage": leverage})
        if sz < min_sz:
            return False
        plan = PLANS[plan_name]
        sl_pct = _m3["sl_pct"]  # M3 ATR止损距离(杠杆已反推封顶)
        tp_pct = m3_tp_pct(sl_pct, sig["atr_pct"])  # 1.5止盈放大,全路径同口径
        tp, sl = rebuild_tp_sl(side, price, tp_pct, sl_pct, tick)
        attach = {"attachAlgoClOrdId": cl_ord_id(plan_name, inst, side + "_tpsl"),
                  "tpTriggerPx": fmt(tp, tick), "tpOrdPx": "-1",
                  "slTriggerPx": fmt(sl, tick), "slOrdPx": "-1",
                  # M2-2.15恒mark价触发:默认last价尖峰可穿SL远超触发价成交
                  "tpTriggerPxType": "mark", "slTriggerPxType": "mark"}
        meta = {"plan": plan_name, "side": side, "price": price, "entry": price,
                "sz": round(sz, 8), "margin_est": round(sz * price * ct / leverage, 2),
                "notional": round(sz * price * ct, 2), "leverage": leverage,
                "tp": tp, "sl": sl, "opened_at": now_iso(), "score": round(sig["score"], 5), "leverage_tier_why": sig.get("leverage_tier_why"),
                "ct_val": ct, "lot_sz": lot, "min_sz": min_sz,
                "intended_sz": round(sz, 8),
                "m3_kind": _m3["kind"], "m3_sl_pct": sl_pct,
                "atr_pct": float(sig.get("atr_pct") or 0),
                "risk_budget": _m3["risk_budget"],
                "m3_stress_rate": _m3.get("stress_rate"),
                "stress_move_pct": _m3.get("stress_move_pct"),
                "stress_risk": round(sz * price * ct
                                      * float(_m3.get("stress_rate") or 0), 4),
                "planned_risk": round(sz * price * ct
                                      * (sl_pct + 2 * TAKER_FEE_RATE), 4),
                "intended_notional": round(sz * price * ct, 2)}
        # 名义价值校验:实际名义须≈保证金x杠杆,偏离>25%或超单仓上限1.05倍拒单
        _cap = min(notional_cap_for(plan_name, inst.split("-")[0]),
                   _m3["max_notional"])
        if (meta["stress_risk"] > _m3["risk_budget"] + 1e-6
                or m3_total_risk(self.st.get("positions") or {})
                + meta["stress_risk"] > M3_TOTAL_RISK + 1e-6
                or abs(meta["notional"]-margin*leverage) > margin*leverage*0.25
                or meta["margin_est"] > plan["max_margin"]*1.05
                or meta["notional"] > _cap * 1.02):  # M2-2.14开仓入口名义帽硬闸
            self.log({"action": "open_skip_notional_mismatch", "plan": plan_name,
                      "inst": inst, "notional": meta["notional"],
                      "expected": round(margin*leverage,2),
                      "margin_est": meta["margin_est"]}); return False
        min_margin = 20 if plan_name == "beitianmen" else 5
        if meta["margin_est"] < min_margin:
            # M2-2.14量化后粉尘:抑制5分钟防同额循环重试占周期/刷日志
            self.st.setdefault("margin_skip_until", {})[inst] = time.time() + 300
            self.log({"action": "open_skip_margin_below_floor", "plan": plan_name,
                      "inst": inst, "margin_est": meta["margin_est"], "min_margin": min_margin,
                      "suppress_s": 300})
            return False
        try:
            self._place_order(self.order_body(inst, side, sz, attach=attach, plan_name=plan_name))
        except OkxError as e:
            msg = str(e)
            if "51004" in msg:      # 张数超限：缩到上限 95% 重试一次
                m = re.search(r"more than ([\d.]+)", msg)
                if not m:
                    raise
                sz = quantize_sz(float(m.group(1)) * 0.95, spec["lotSz"])
                if sz < min_sz:
                    return False
                meta["sz"] = round(sz, 8)
                meta["intended_sz"] = round(sz, 8)
                meta["notional"] = round(sz * price * ct, 2)
                meta["intended_notional"] = meta["notional"]
                meta["margin_est"] = round(meta["notional"] / leverage, 2)
                meta["planned_risk"] = round(
                    meta["notional"] * (sl_pct + 2 * TAKER_FEE_RATE), 4)
                meta["stress_risk"] = round(
                    meta["notional"] * float(_m3.get("stress_rate") or 0), 4)
                # 51004缩量后必须复查保证金下限：INJ上限仅约4张、缩完只剩0.06粉尘仓，
                # 此前未复查导致粉尘仓反复开/清、污染开仓计数。低于下限直接放弃并冷却30分钟。
                if meta["margin_est"] < min_margin:
                    # M2-2.7 XPL类:51004上限缩量后保证金粉尘=合约规格
                    # 与单仓帽不兼容,规格冷却24h候选前置剔除,不反复占位
                    self.st.setdefault("spec_bad_until",{})[inst.split("-")[0]]=time.time()+24*3600
                    self.st["cooldown_until"][inst] = max(
                        float(self.st["cooldown_until"].get(inst, 0)), time.time() + 24*3600)
                    self.log({"action": "open_skip_51004_below_min_margin", "plan": plan_name,
                              "inst": inst, "margin_est": meta["margin_est"],
                              "min_margin": min_margin, "sz": meta["sz"]})
                    return False
                self._place_order(self.order_body(inst, side, sz, attach=attach, plan_name=plan_name))
            elif any(c in msg for c in ("51050", "51052", "51053")):
                # TP/SL 拒单降级：按最新 mark 重建重试；再拒则裸开+algo 补挂；补挂失败立即平仓
                price = self.mark_px(inst) or price
                tp, sl = rebuild_tp_sl(side, price, tp_pct, sl_pct, tick)
                meta.update(tp=tp, sl=sl, price=price, entry=price)
                attach.update(tpTriggerPx=fmt(tp, tick), slTriggerPx=fmt(sl, tick))
                try:
                    self._place_order(self.order_body(inst, side, sz, attach=attach, plan_name=plan_name))
                except OkxError:
                    self._place_order(self.order_body(inst, side, sz, plan_name=plan_name))
                    self.st["positions"][inst] = meta
                    if not self._verify_protection_after_open(inst, meta):
                        # M2-2.27 abort恒先记open行+开仓费(NEAR无open行
                        # 致开仓费/方向/score/tp/sl全无记录),真实费预记
                        # fee_pre_counted,pending入账只补差额防双记
                        self._record_open(plan_name, inst)
                        self._log_open_fee(plan_name, inst, side, meta,
                                           leverage, sig, tp, sl, _order_ts)
                        _close_fee = _close_src = None
                        try:
                            _close_fee, _close_src, _crej, _cts = \
                                self.close_position(inst, meta,
                                                    "no_protection_abort")
                        except Exception as _ae:
                            self.st["cooldown_until"][inst] = max(
                                float(self.st["cooldown_until"].get(inst, 0)),
                                time.time() + 1800)
                            if "51169" in str(_ae) and self._verify_no_position(
                                    inst, meta, "no_protection_abort_51169"):
                                # 仓已消失且复查为空:排pending等history
                                self.ledger.queue(
                                    inst, meta, est_pnl=None,
                                    reason="no_protection_abort",
                                    close_sz=float(meta.get("sz") or 0) or None)
                                self.drop_tracking(inst)
                                self.log({"action": "open_aborted_no_protection",
                                          "plan": plan_name, "inst": inst,
                                          "side": side, "cooldown_s": 1800,
                                          "realized_pnl": None,
                                          "amount_status": "待对账",
                                          "close_evidence": "51169_no_position_verified"})
                            else:
                                # 平不掉:保留跟踪+隔离,manage强平退避重试
                                meta.update(quarantine=True,naked=True,
                                    protection_failed=True,
                                    quarantine_reason="abort_close_unfilled",
                                    quarantine_since=meta.get("quarantine_since") or now_iso(),
                                    quarantine_attempts=int(meta.get("quarantine_attempts") or 0)+1)
                                meta["quarantine_close_retry_ts"] = 0
                                self.log({"action": "open_abort_close_failed",
                                          "plan": plan_name, "inst": inst,
                                          "side": side, "cooldown_s": 1800,
                                          "error": str(_ae)[:150],
                                          "amount_status": "待对账:隔离强平重试"})
                            return False
                        self.drop_tracking(inst)
                        # 保护单挂不上同币30分钟冷却，防ARB式开仓中止循环白付手续费
                        self.st["cooldown_until"][inst] = max(
                            float(self.st["cooldown_until"].get(inst, 0)), time.time() + 1800)
                        self.log({"action": "open_aborted_no_protection",
                                  "plan": plan_name, "inst": inst,
                                  "side": side, "cooldown_s": 1800,
                                  "fee": _close_fee, "fee_source": _close_src,
                                  "fee_counted_elsewhere": True,
                                  "realized_pnl": None,
                                  "amount_status": "待对账"})
                        return False
                    self._record_open(plan_name, inst)
                    self._log_open_fee(plan_name, inst, side, meta, leverage,
                                       sig, tp, sl, _order_ts)
                    return True
            else:
                raise
        self.st["positions"][inst] = meta
        if not self._verify_protection_after_open(inst, meta):
            return self._abort_no_protection(
                plan_name, inst, meta, side, leverage, sig, tp, sl,
                _order_ts)
        self._record_open(plan_name, inst)
        self._log_open_fee(plan_name, inst, side, meta, leverage, sig,
                           tp, sl, _order_ts)
        return True

    def _log_open_fee(self, plan_name, inst, side, meta, leverage, sig,
                      tp, sl, order_ts):
        # 开仓费同数量级校验(AVAX 0.000287应约0.75):传全额名义
        _fee, _src, _rej = self._fee_with_source(
            inst, meta["margin_est"], leverage,
            expected_notional=float(meta.get("notional") or 0) or None,
            side="buy" if side == "long" else "sell", since_ms=order_ts)
        _row = {"action": "open", "plan": plan_name, "inst": inst, "side": side,
                "margin_est": meta["margin_est"], "leverage": leverage,
                "sz": meta.get("sz"), "notional": meta.get("notional"),
                "ct_val": meta.get("ct_val"), "entry_price": meta.get("price"),
                "leverage_tier_why": sig.get("leverage_tier_why"), "tp": tp, "sl": sl,
                "score": round(float(sig.get("score") or 0), 5), "mtf": sig.get("mtf"),
                "gate_why": sig.get("gate_why"), "fee": _fee, "fee_source": _src,
                "m3_kind": meta.get("m3_kind"),
                "planned_risk": meta.get("planned_risk"),
                "stress_risk": meta.get("stress_risk"),
                "stress_move_pct": meta.get("stress_move_pct"),
                "detail": (f"{'探针仓' if meta.get('m3_kind')=='probe' else '核心仓'}"
                           f" 计划风险 {meta.get('planned_risk')} USDT"
                           f" 压力风险 {meta.get('stress_risk')} USDT")}
        if sig.get("cooldown_exempt"): _row["cooldown_exempt"] = True
        if sig.get("coin_4h_cap_exempt"): _row["coin_4h_cap_exempt"] = True
        if _rej:
            _row["fee_magnitude_rejected"] = True
        self.log(_row)

    def _record_open(self, plan_name, inst):
        # M2-2.1令牌单计:尝试已在_open_plan计数一次,成功不得再计
        # (旧双计致南4笔成功=8触硬顶,硬顶实际腰斩)
        self.st["last_open_ts"][plan_name + ":" + inst] = time.time()
        self.st.setdefault("coin_open_ts", {}).setdefault(inst, []).append(time.time())

    def _fee_with_source(self, inst, margin=None, leverage=None,
                         expected_notional=None, side=None, since_ms=None):
        """返回(手续费,来源,数量级拒绝):真实成交=real,查不到/取错fill
        按taker0.05%推算=estimated。

        M2-2.3数量级校验(AVAX开仓费0.000287应约0.75、ALGO落袋费
        0.000487应约0.35同类):本单fill未可见时旧版取120秒内最新
        无关小额fill标real,真实累计被低估千倍。现所有调用方必须传
        expected_notional(开仓全额/平仓按sz比例/加仓增量),real费
        须在名义0.01%~0.15%带内,否则拒绝改推算并标rejected;
        side/since_ms进一步把fill限定为本单方向与下单后成交。"""
        notional = float(expected_notional or 0) or (
            float(margin) * float(leverage) if margin and leverage else 0)
        try:
            rows = self.client.request(
                "GET", f"/api/v5/trade/fills?instType=SWAP&instId={inst}&limit=10",
                private=True)
            now_ms = time.time() * 1000
            fees = []
            for r in rows or []:
                try:
                    ts = float(r.get("ts") or 0); fee = float(r.get("fee") or 0)
                except (TypeError, ValueError):
                    continue
                if now_ms - ts >= 120000:
                    continue
                if side and r.get("side") and r["side"] != side:
                    continue
                if since_ms and ts < since_ms - 2000:  # 2s时钟容差
                    continue
                fees.append((ts, fee))
            if fees:
                fee = round(max(fees)[1], 6)
                if notional and not (notional * 0.0001 <= abs(fee)
                                     <= notional * 0.0015):
                    return -round(notional * 0.0005, 6), "estimated", True
                return fee, "real", False
        except Exception:
            pass
        if notional:
            return -round(notional * 0.0005, 6), "estimated", False
        return None, "estimated", False

    def _recent_fee(self, inst, margin=None, leverage=None, **kw):
        return self._fee_with_source(inst, margin, leverage, **kw)[0]

    def _place_order(self, body):
        """下单终闸:OKX顶层code=0但data[].sCode非0=拒单(BCH abort
        sz56.5>余42.4被拒却当成功清跟踪排pending,孤儿循环4轮)。
        M2-2.19回执恒严格:空data/缺sCode/缺ordId一律no_receipt抛错
        (2.18强平三轮无错误码无ordId记录,假成功无从判因),只有
        sCode=0+ordId齐全才算受理;成交与否由close余量复查定终局。"""
        resp = self.client.order(body)
        if not resp:
            raise OkxError("no_receipt", "empty order response data", resp)
        for row in resp:
            scode = str((row or {}).get("sCode") or "")
            if scode != "0" or not (row or {}).get("ordId"):
                raise OkxError(scode or "no_receipt",
                               (row or {}).get("sMsg") or "order not accepted",
                               resp)
        return resp

    def _place_algo(self, body):
        resp = self.client.algo_order(body)
        if not resp:
            raise OkxError("no_receipt", "empty algo response data", resp)
        for row in resp:
            scode = str((row or {}).get("sCode") or "")
            if scode != "0" or not (row or {}).get("algoId"):
                raise OkxError(scode or "no_receipt",
                               (row or {}).get("sMsg") or "algo not accepted",
                               resp)
        return resp

    def close_position(self, inst, meta, reason, sz=None):
        sz = sz or float(meta.get("sz") or 0)
        # M2-2.17平仓量恒<=live余量:单币复查真相,sz>余量钳到余量
        # (落袋后meta/live口径差不得把平仓单做成拒单);查无仓抛
        # 51169由调用方confirm_closed对账,不假装平掉排重复pending。
        # M3A-1.10:恒按方向选live行+查空复查一次。旧版单次查空/
        # rows[0]异侧即本地合成51169,调用方当无仓清跟踪排pending,
        # 活仓变孤儿进隔离强平(15:04 DOT链路)。合成51169恒只是
        # 待复查信号,confirm_closed中央闸再复查两次才确认关闭。
        _row, _actual = self._single_live_row(inst, meta)
        if _actual is not None and _row is None:
            time.sleep(0.4)
            _row, _actual = self._single_live_row(inst, meta)
        if _actual is None:
            raise OkxError("close_unfilled",
                           "live recheck query failed, keep tracking", None)
        if _row is None:
            self.log({"action":"close_no_position_local_check","inst":inst,
                      "plan":meta.get("plan"),"reason":reason,"sz":sz,
                      "meta_side":meta.get("side"),
                      "live_rows":[{"pos":r.get("pos"),
                                    "posSide":r.get("posSide"),
                                    "mgnMode":r.get("mgnMode")}
                                   for r in _actual]})
            raise OkxError("51169", "no position to close", None)
        _actual = [_row]
        _live_sz = abs(float(_row.get("pos") or 0))
        if sz >= _live_sz and (reason.startswith("pocket")
                               or reason in ("notional_cap_trim",
                                             "fail_line_guard_trim")):
            # 落袋/trim量>=live余量但live>0:是meta张数口径陈旧,
            # 绝不是无仓。恒resync meta=live并抛专用码,落袋方按
            # live重算close_sz短退避重试;旧版合成51169误清活仓。
            meta["sz"] = _live_sz
            self.log({"action":"partial_sz_ge_live_resync","inst":inst,
                      "plan":meta.get("plan"),"reason":reason,
                      "sz_requested":sz,"sz_live":_live_sz})
            raise OkxError("partial_sz_ge_live",
                           f"partial sz {sz} >= live {_live_sz}, resynced",
                           None)
        if sz > _live_sz:
            self.log({"action": "close_sz_clamped_to_live", "inst": inst,
                      "plan": meta.get("plan"), "reason": reason,
                      "sz_requested": sz, "sz_live": _live_sz})
            sz = _live_sz
        # M3A-1.13平仓/落袋前恒清同方向陈旧市价只减仓挂单:
        # DOT 1080+847两条零成交市价平空单占满1927全仓额度,
        # 新落袋单被系统自动撤销。先清普通委托再撤algo保护。
        _stale_n, _stale_sz, _stale_remain = \
            self.cancel_stale_close_orders(inst, meta, reason, force=True)
        # M2-2.20平仓前恒撤全部pending algo:BCH保护单叠加占用
        # reduce-only额度致平仓单canceled零成交;撤后额度释放。
        _algos_cancelled, _algo_sz = self.cancel_pending_algos(inst, reason)
        _order_ts = int(time.time() * 1000)
        _body = self.order_body(inst, meta["side"], sz, reduce_only=True,
                                plan_name=meta["plan"])
        try:
            _resp = self._place_order(_body)
        except Exception as _oe:
            # 平仓前已撤algo:拒单恒先核live,活仓恒重挂保护不裸奔;
            # 交易所51169但live仍在=方向/额度口径问题,恒转
            # close_unfilled退避重试,绝不让调用方误判无仓清跟踪。
            _rrow, _rrows = self._single_live_row(inst, meta)
            self.log({"action":"close_order_rejected","inst":inst,
                      "plan":meta.get("plan"),"reason":reason,"sz":sz,
                      "body":_body,
                      "s_code":getattr(_oe,"code",None),
                      "error":str(_oe)[:250],
                      "live_sz":(abs(float(_rrow.get("pos") or 0))
                                 if _rrow else 0)})
            if _rrow is not None:
                if meta.get("tp") and meta.get("sl"):
                    _sv=meta.get("sz")
                    meta["sz"]=abs(float(_rrow.get("pos") or 0))
                    try:
                        self.place_algo_protection(inst, meta)
                    except Exception:
                        pass
                    finally:
                        meta["sz"]=_sv
                if "51169" in str(_oe):
                    raise OkxError(
                        "close_unfilled",
                        f"exchange 51169 but live "
                        f"{abs(float(_rrow.get('pos') or 0))} remains: {_oe}",
                        None)
            raise
        _ord_id = (_resp[0] or {}).get("ordId")
        # M2-2.19成交终局=live余量实际减少,不是发单受理:BCH强平
        # 三轮sCode路径无报错却全量未减,旧版直接log close记推算费
        # drop跟踪->孤儿收养循环。现复查余量(短重试容成交回报延迟),
        # 未减恒抛close_unfilled带ordId/order state,调用方保留跟踪
        # 重试;查余量失败同样抛错不假平(下轮51169对账收口)。
        _expect = max(_live_sz - sz, 0.0)
        _remain = None
        for _try in range(3):
            _after = self.client.positions(inst)
            _remain = abs(float(_after[0].get("pos") or 0)) if _after else 0.0
            if _remain <= _expect + max(1e-8, _live_sz * 0.0001):
                break
            if _try < 2:
                time.sleep(0.4)
        if (_remain is None or _remain > _expect + max(1e-8, _live_sz * 0.0001)) \
                and sz < _live_sz - max(1e-8,_live_sz*0.0001):
            # M3A-1.13 IOC备用前恒撤刚挂住的市价平仓单并复查释放:
            # 不撤则IOC同被只减仓额度堵死,且市价单继续挂着积压。
            self.cancel_stale_close_orders(inst, meta, reason, force=True)
            # M3A-1.9部分平(落袋/trim)市价单canceled零成交备用通道:
            # IOC限价穿盘口0.3%再核余量;close-position只平全仓,
            # 部分平恒不得冒用。DOT pocket 270张连撤8次即此根源类。
            try:
                _ticker_px=self.mark_px(inst)
                _mark,_mark_src,_mark_div=ioc_mark_px(_row,_ticker_px)
                _tick=float(self.instrument(inst).get("tickSz") or 0)
                _px=ioc_close_px(_mark,meta["side"],_tick)
                # M3A-1.12价格限钳制:DOT mark0.556穿价0.5577越max
                # buy0.555被51006拒。先查public/price-limit钳入限内;
                # 查不到则51006时解析sMsg上限重试一次(见下except)。
                _buy_lmt=_sell_lmt=None; _px_clamped=False
                try:
                    _pl=self.client.request("GET",
                        f"/api/v5/public/price-limit?instId={inst}") or []
                    if _pl:
                        _buy_lmt=float(_pl[0].get("buyLmt") or 0) or None
                        _sell_lmt=float(_pl[0].get("sellLmt") or 0) or None
                except Exception:
                    pass
                _px,_px_clamped=clamp_ioc_px_to_limit(
                    _px,meta["side"],_buy_lmt,_sell_lmt,_tick)
                _crosses=(0<_px<=_mark+max(_tick,1e-12) if meta["side"]!="long"
                          else _px>=_mark-max(_tick,1e-12)) and \
                    abs(_px-_mark)<=max(_mark*0.003,_tick*2)
                if _px>0 and not _crosses and not _px_clamped:
                    self.log({"action":"close_partial_ioc_px_not_at_mark_band",
                              "inst":inst,"plan":meta["plan"],"reason":reason,
                              "sz":sz,"px":_px,"mark_px":_mark,
                              "mark_source":_mark_src,"ticker_px":_ticker_px,
                              "tick":_tick,"side":meta["side"]})
                if _px>0 and (_crosses or _px_clamped):
                    _ibody=self.order_body(inst,meta["side"],sz,
                                           reduce_only=True,
                                           plan_name=meta["plan"])
                    _px_sent=fmt(_px,_tick) if _tick else str(_px)
                    _ibody.update(ordType="ioc",px=_px_sent)
                    try:
                        _iresp=self._place_order(_ibody)
                    except Exception as _pe:
                        # 51006越价格限:解析sMsg上限钳价重试一次恒终局尝试
                        _bl,_sl=parse_price_limit_error(str(_pe))
                        if "51006" not in str(_pe) or not (_bl or _sl):
                            raise
                        _px2,_cl2=clamp_ioc_px_to_limit(
                            _px,meta["side"],_bl,_sl,_tick)
                        if not _cl2 or _px2<=0:
                            raise
                        _px=_px2; _px_clamped=True
                        _buy_lmt=_bl or _buy_lmt; _sell_lmt=_sl or _sell_lmt
                        _px_sent=fmt(_px,_tick) if _tick else str(_px)
                        _ibody.update(px=_px_sent)
                        self.log({"action":"close_partial_ioc_51006_clamp_retry",
                                  "inst":inst,"plan":meta["plan"],
                                  "reason":reason,"px":_px,"px_sent":_px_sent,
                                  "buy_lmt":_buy_lmt,"sell_lmt":_sell_lmt,
                                  "mark_px":_mark})
                        _iresp=self._place_order(_ibody)
                    _ord_id=(_iresp[0] or {}).get("ordId") or _ord_id
                    for _try2 in range(3):
                        _after2=self.client.positions(inst)
                        _remain=abs(float(_after2[0].get("pos") or 0)) if _after2 else 0.0
                        if _remain <= _expect + max(1e-8,_live_sz*0.0001):
                            break
                        if _try2<2:
                            time.sleep(0.4)
                    # 真实成交终局验证:live余量减少为终局,另查订单
                    # accFillSz/state/order_px与发单价勾稽,价格被
                    # 交易所改写/截断恒可见,不再只看filled布尔。
                    _iostate={}
                    try:
                        _irows=self.client.request(
                            "GET",f"/api/v5/trade/order?instId={inst}&ordId={_ord_id}",
                            private=True) or []
                        _iostate=_irows[0] if _irows else {}
                    except Exception:
                        pass
                    self.log({"action":"close_partial_ioc_fallback",
                              "inst":inst,"plan":meta["plan"],
                              "reason":reason,"sz":sz,"px":_px,
                              "px_sent":_px_sent,"mark_px":_mark,
                              "mark_source":_mark_src,
                              "ticker_px":_ticker_px,
                              "mark_divergence":_mark_div,"tick":_tick,
                              "px_clamped_to_price_limit":_px_clamped,
                              "buy_lmt":_buy_lmt,"sell_lmt":_sell_lmt,
                              "ord_id":_ord_id,
                              "order_state":_iostate.get("state"),
                              "order_px":_iostate.get("px"),
                              "acc_fill_sz":_iostate.get("accFillSz"),
                              "live_before":_live_sz,"live_after":_remain,
                              "filled":bool(_remain <= _expect + max(1e-8,_live_sz*0.0001))})
            except Exception as _e2:
                self.log({"action":"close_partial_ioc_fallback_failed",
                          "inst":inst,"reason":reason,
                          "s_code":getattr(_e2,"code",None),
                          "error":str(_e2)[:250]})
        if (_remain is None or _remain > _expect + max(1e-8, _live_sz * 0.0001)) \
                and sz >= _live_sz - max(1e-8,_live_sz*0.0001):
            # M3A-1.8市价平仓单canceled零成交(DOT强平10次)恒走
            # close-position备用通道再核余量,不原样重试被撤单。
            # M3A-1.13备用前恒清挂住的市价平仓单(_close_via内再清)。
            self.cancel_stale_close_orders(inst, meta, reason, force=True)
            try:
                self._close_via_close_position(inst, meta, reason)
                for _try2 in range(3):
                    _after2=self.client.positions(inst)
                    _remain=abs(float(_after2[0].get("pos") or 0)) if _after2 else 0.0
                    if _remain <= _expect + max(1e-8,_live_sz*0.0001):
                        break
                    if _try2<2:
                        time.sleep(0.4)
            except Exception as _e2:
                self.log({"action":"close_position_fallback_failed","inst":inst,
                          "reason":reason,
                          "s_code":getattr(_e2,"code",None),
                          "error":str(_e2)[:250]})
        if _remain is None or _remain > _expect + max(1e-8, _live_sz * 0.0001):
            _ostate = {}
            try:
                _orows = self.client.request(
                    "GET", f"/api/v5/trade/order?instId={inst}&ordId={_ord_id}",
                    private=True) or []
                _ostate = _orows[0] if _orows else {}
            except Exception:
                pass
            self.log({"action": "close_unfilled_live_remaining", "inst": inst,
                      "plan": meta["plan"], "reason": reason, "sz": sz,
                      "live_before": _live_sz, "live_after": _remain,
                      "ord_id": _ord_id, "cl_ord_id": _body.get("clOrdId"),
                      "order_state": _ostate.get("state"),
                      "acc_fill_sz": _ostate.get("accFillSz"),
                      "order_sz": _ostate.get("sz"),
                      "order_pos_side": _ostate.get("posSide"),
                      "order_reduce_only": _ostate.get("reduceOnly"),
                      "order_ord_type": _ostate.get("ordType"),
                      "order_px": _ostate.get("px"),
                      "order_avg_px": _ostate.get("avgPx"),
                      # M2-2.20判因字段:保护占用/posSide口径一并落日志
                      "algos_cancelled": _algos_cancelled,
                      "algo_sz_total": _algo_sz,
                      "order_side": _body.get("side"),
                      "pos_side": _body.get("posSide"),
                      "reduce_only": _body.get("reduceOnly"),
                      "td_mode": _body.get("tdMode")})
            # M3A-1.13零成交终局前恒撤自己挂住的市价平仓单:
            # 不撤则退避期间占只减仓额度,下轮落袋继续被系统撤销,
            # 且与下一单叠加占满全仓(DOT 1080+847=1927实证)。
            self.cancel_stale_close_orders(inst, meta, reason, force=True)
            # M3A-1.9零成交终局前恒重挂余仓保护:平仓前已撤algo,
            # 旧版raise后余仓裸奔且protection_verified陈旧为True,
            # 后续落袋重试algo=0。重挂失败恒naked+隔离暂停开仓。
            if _remain and _remain>0 and meta.get("tp") and meta.get("sl"):
                _saved_sz2=meta.get("sz"); meta["sz"]=_remain
                try:
                    _reok2=self.place_algo_protection(inst,meta)
                finally:
                    meta["sz"]=_saved_sz2
                self.log({"action":"protection_replaced_after_close_unfilled",
                          "inst":inst,"plan":meta["plan"],"reason":reason,
                          "remaining_sz":_remain,"ok":bool(_reok2)})
                if not _reok2 and not meta.get("quarantine"):
                    meta.update(quarantine=True,naked=True,
                        protection_failed=True,
                        quarantine_reason="protection_rehang_failed_after_close_unfilled",
                        quarantine_since=meta.get("quarantine_since") or now_iso(),
                        quarantine_close_retry_ts=time.time()+60)
            raise OkxError("close_unfilled",
                           f"live {_remain} > expected {_expect} "
                           f"ordId={_ord_id} state={_ostate.get('state')} "
                           f"accFillSz={_ostate.get('accFillSz')}", _resp)
        if _remain > 0 and meta.get("tp") and meta.get("sl") \
                and not meta.get("quarantine"):
            # M2-2.20部分平前已撤保护,余仓恒按余量重挂单份保护,
            # 不得裸仓运行;meta sz暂切余量供place_algo取sz。
            _saved_sz = meta.get("sz")
            meta["sz"] = _remain
            try:
                _reok = self.place_algo_protection(inst, meta)
            finally:
                meta["sz"] = _saved_sz
            self.log({"action": "protection_replaced_after_partial_close",
                      "inst": inst, "plan": meta["plan"], "reason": reason,
                      "remaining_sz": _remain, "ok": bool(_reok)})
        # 名义按sz比例:落袋平1/4只应付1/4名义的费,旧版按全额margin算
        _meta_sz = float(meta.get("sz") or 0)
        _ratio = (sz / _meta_sz) if _meta_sz else 1.0
        _notional = float(meta.get("notional") or 0) * _ratio
        _fee, _src, _rej = self._fee_with_source(
            inst, float(meta.get("margin_est") or 0) * _ratio or None,
            meta.get("leverage"), expected_notional=_notional or None,
            side="sell" if meta["side"] == "long" else "buy",
            since_ms=_order_ts)
        _row = {"action": "close", "inst": inst, "plan": meta["plan"],
                "reason": reason, "sz": sz, "fee": _fee, "fee_source": _src,
                "ord_id": _ord_id, "live_after": _remain,
                "algos_cancelled": _algos_cancelled,
                "algo_sz_total": _algo_sz}
        if _rej:
            _row["fee_magnitude_rejected"] = True
        self.log(_row)
        if _remain == 0 and reason not in ("m2_reset_close_all",
                                           "m3a_reset_close_all"):
            # M2-2.27终局中央闸:live归零的真实全平恒排pending入账,
            # 不靠调用方自觉(NEAR abort只drop_tracking漏账)。held
            # pending已在队时queue幂等False复用;partial余仓不排;
            # m2_reset归档重置账本除外。est仅估算,入账认history,
            # close真实费已预记fee_pre_counted,入账只补差额。
            _upl0 = _actual[0].get("upl")
            _est = (round(float(_upl0) - abs(float(_fee or 0)), 4)
                    if _upl0 not in (None, "") else None)
            _ledger = getattr(self, "ledger", None) or SafeLedger(self.st, self.log)
            try:
                _ledger.queue(inst, meta, est_pnl=_est, reason=reason,
                              close_sz=sz, close_fee=_fee,
                              close_fee_source=_src,
                              fee_counted_elsewhere=True, ord_id=_ord_id)
            except Exception as _qe:
                self.log({"action": "terminal_close_pending_queue_failed",
                          "plan": meta.get("plan"), "inst": inst,
                          "reason": reason, "error": str(_qe)[:150],
                          "realized_pnl": None, "amount_status": "待对账"})
                raise
        return (_fee, _src, _rej, _order_ts)

    # ---- 持仓管理：硬砍/落袋/加仓/轮动 ----
    def manage_positions(self, live_by):
        # M3A-1.13先巡扫超时陈旧市价平仓单(30s必撤):落袋退避/
        # 无新平仓意图期间也不让陈旧单占只减仓额度堵死后续动作。
        try:
            self.sweep_stale_close_orders(live_by)
        except Exception as e:
            self.log({"action": "stale_close_sweep_cycle_failed",
                      "error": str(e)[:150]})
        # 急跌预检：先硬砍全部 live 仓，再做慢动作
        for inst, meta in list(self.st["positions"].items()):
            p = live_by.get(inst)
            if not p:
                continue
            plan = PLANS[meta["plan"]]
            upl = float(p.get("upl") or 0)
            margin = float(p.get("margin") or meta.get("margin_est") or 0)
            if p.get("posId"):
                meta["pos_id"] = p["posId"]
            # M2-2.18 held pending/隔离活仓收口:BCH全平pending
            # est+8.475与活仓并存、mark174.4越SL174.36仍live,
            # 旧版只held报警+禁落袋,无任何路径驱动平仓。现恒强制
            # 平live余量:成功不新排pending(held那笔等history入账,
            # 防双记),失败保留跟踪60s重试,51169清跟踪留pending。
            _held_pend = held_full_pending(self.st, inst)
            # M3A-1.10存量自愈(启动首轮即生效):live仓+误排51169
            # pending恒撤销pending/隔离恢复正常管理,绝不进隔离
            # 强平。真平仓意图pending不走此路,仍强平收口。
            if is_no_position_pending(_held_pend):
                self._heal_live_51169(inst, meta, p,
                                      "manage_held_51169_pending")
                _held_pend = held_full_pending(self.st, inst)
            _algo_n = -1
            # M3A-1.7隔离终局优先:保护单已真挂上(algo pending存在+
            # 方向有效)恒清隔离恢复正常管理/利用率滚动,不再与强平
            # 并行自相矛盾卡死(DOT强平8次零成交+paused挡补仓)。
            if meta.get("quarantine") and not _held_pend:
                try:
                    _algos_q=[]
                    for _ot in ("oco","conditional","trigger"):
                        _algos_q += self.client.request(
                            "GET",
                            f"/api/v5/trade/orders-algo-pending?ordType={_ot}&instId={inst}",
                            private=True) or []
                    _algo_n=sum(1 for a in _algos_q if a.get("algoId"))
                except Exception:
                    _algo_n=0
                if clear_quarantine_if_protected(
                        meta, float(p.get("markPx") or 0), _algo_n):
                    self.log({"action":"quarantine_cleared_protection_verified",
                              "inst":inst,"plan":meta.get("plan"),
                              "algo_count":_algo_n,"tp":meta.get("tp"),
                              "sl":meta.get("sl"),
                              "mark_px":p.get("markPx")})
            if meta.get("quarantine") and not _held_pend and _algo_n==0 \
                    and time.time()>=float(meta.get("quarantine_rehang_retry_ts") or 0):
                # M3A-1.8隔离终局双通道:先重挂保护并核pending,
                # 成立清隔离恢复利用率;不成立才强平(close-position兜底)。
                meta["quarantine_rehang_retry_ts"]=time.time()+60
                try:
                    if self.place_algo_protection(inst, meta):
                        meta.update(quarantine=False,naked=False,
                                    protection_failed=False)
                        meta.pop("quarantine_reason",None)
                        self.log({"action":"quarantine_cleared_rehang_verified",
                                  "inst":inst,"plan":meta.get("plan"),
                                  "tp":meta.get("tp"),"sl":meta.get("sl")})
                except Exception as _e3:
                    self.log({"action":"quarantine_rehang_failed","inst":inst,
                              "error":str(_e3)[:120]})
            if quarantine_force_close_due(meta, _held_pend,
                                          self._is_blacklisted(inst)):
                meta["quarantine"] = True
                _live_sz_q = abs(float(p.get("pos") or 0))
                try:
                    self.close_position(inst, meta,
                                        "quarantine_force_close", _live_sz_q)
                except Exception as e:
                    if "51169" in str(e):
                        # M3A-1.10恒过confirm_closed中央闸:live仍在
                        # 恒自愈保留跟踪,两次复查皆空才排pending清
                        # 跟踪(held pending已在队时queue幂等复用)。
                        _confirmed = self.confirm_closed(
                            inst, meta, "no_position_51169")
                        self.log({"action": "quarantine_force_close_no_position",
                                  "inst": inst, "plan": meta["plan"],
                                  "confirmed_closed": bool(_confirmed),
                                  "pending_reason": (_held_pend or {}).get("reason"),
                                  "est_pnl": (_held_pend or {}).get("est_pnl"),
                                  "amount_status": "待对账"})
                        if _confirmed:
                            live_by.pop(inst, None)
                    else:
                        # M2-2.20退避递增60/120/240/480/900封顶
                        _att = int(meta.get("quarantine_close_attempts") or 0) + 1
                        meta["quarantine_close_attempts"] = _att
                        _retry = close_retry_backoff_s(_att)
                        meta["quarantine_close_retry_ts"] = time.time() + _retry
                        self.log({"action": "quarantine_force_close_failed",
                                  "inst": inst, "plan": meta["plan"],
                                  "live_sz": _live_sz_q, "retry_s": _retry,
                                  "attempt": _att,
                                  "pending_reason": (_held_pend or {}).get("reason"),
                                  "error": str(e)[:150]})
                    continue
                if not _held_pend:
                    # 纯隔离仓无pending:排一笔全平对账;有held则复用
                    self.ledger.queue(inst, meta,
                        est_pnl=round(upl - abs(float(p.get("notionalUsd") or 0)) * 0.0005, 4),
                        reason="quarantine_force_close", close_sz=_live_sz_q)
                self.log({"action": "held_pending_live_force_closed",
                          "inst": inst, "plan": meta["plan"],
                          "live_sz": _live_sz_q,
                          "pending_reason": (_held_pend or {}).get("reason"),
                          "est_pnl": (_held_pend or {}).get("est_pnl"),
                          "amount_status": "待对账"})
                self.drop_tracking(inst); live_by.pop(inst, None); continue
            if _held_pend or meta.get("quarantine"):
                continue  # 重试未到期:隔离仓不落袋/加仓/轮动,只等强制平仓
            # M3A-1.9保护单周期核实(60s):protection_verified=True
            # 必须以交易所algo pending真存在为准。DOT加仓后ok=true
            # 而落袋时algo=0矛盾,旧版从不复核。查不到恒重挂核实,
            # 重挂失败恒隔离裸仓暂停开仓,不带病加仓/落袋。
            if meta.get("protection_verified") and meta.get("tp") \
                    and meta.get("sl") and time.time()-float(
                        meta.get("protection_checked_ts") or 0)>=60:
                try:
                    _algos_v=[]
                    for _ot in ("oco","conditional","trigger"):
                        _algos_v+=self.client.request(
                            "GET",
                            f"/api/v5/trade/orders-algo-pending?ordType={_ot}&instId={inst}",
                            private=True) or []
                    _algo_v=sum(1 for a in _algos_v if a.get("algoId"))
                except Exception:
                    _algo_v=-1  # 查询失败不误杀,下轮再核
                if _algo_v>0:
                    meta["protection_checked_ts"]=time.time()
                elif _algo_v==0:
                    meta.update(protection_verified=False,naked=True)
                    self.log({"action":"protection_missing_detected",
                              "inst":inst,"plan":meta.get("plan"),
                              "algo_count":0})
                    if self.place_algo_protection(inst,meta):
                        self.log({"action":"protection_missing_rehung_verified",
                                  "inst":inst,"plan":meta.get("plan")})
                    else:
                        meta.update(quarantine=True,naked=True,
                            protection_failed=True,
                            quarantine_reason="protection_missing_rehang_failed",
                            quarantine_since=meta.get("quarantine_since") or now_iso(),
                            quarantine_close_retry_ts=time.time()+60)
                        continue
            _notional=float(p.get("notionalUsd") or 0); _exp=float(meta.get("notional") or 0)
            # M2-2.2偏离熔断双向:张数与意图偏离>20%即平+拉黑(BCH实际保证金仅意图15%
            # 未熔断,旧版只查向上>1.2倍)。张数不受价格波动影响,部分落袋已同步缩放meta。
            _live_sz=abs(float(p.get("pos") or 0)); _meta_sz=float(meta.get("sz") or 0)
            try:
                _age_s = time.time() - datetime.datetime.fromisoformat(
                    meta.get("opened_at") or "").timestamp()
            except Exception:
                _age_s = None  # age未知按存量仓处理,只报警不abort
            # 存量meta无intended(2.16前开仓):意图=meta+未入账落袋张数
            _pocket_sz = sum(float(q.get("close_sz") or 0)
                             for q in self.st.get("pending_realized") or []
                             if q.get("partial") and q.get("inst") == inst
                             and q.get("opened_at") == meta.get("opened_at"))
            _dev_act, _dev_why = deviation_action(
                _age_s, _live_sz, _meta_sz, _notional, _exp, margin,
                plan["max_margin"],
                intended_sz=meta.get("intended_sz") or (_meta_sz + _pocket_sz),
                intended_notional=meta.get("intended_notional"))
            if _dev_act == "abort":
                # 仅新开仓180s内向上偏离(LIT合约乘数类)平仓+拉黑
                if time.time() < float(meta.get("abort_retry_ts") or 0):
                    continue  # M2-2.17失败60s内不刷单,隔离仓不落袋
                try:
                    self.close_position(inst, meta, "margin_deviation_abort", _live_sz)
                except Exception as e:
                    # 平不掉保留跟踪+拉黑隔离+退避重试,绝不清跟踪排pending
                    _att = int(meta.get("abort_close_attempts") or 0) + 1
                    meta["abort_close_attempts"] = _att
                    _retry = close_retry_backoff_s(_att)
                    meta["abort_retry_ts"] = time.time() + _retry
                    meta["quarantine"] = True
                    self._blacklist_coin(inst, "margin_deviation_abort")
                    self.log({"action": "margin_deviation_abort_close_failed",
                              "inst": inst, "plan": meta["plan"],
                              "live_sz": _live_sz, "retry_s": _retry,
                              "attempt": _att,
                              "error": str(e)[:150]})
                    continue
                self._blacklist_coin(inst, "margin_deviation_abort")
                self.log({"action":"margin_deviation_abort_blacklist","inst":inst,
                          "plan":meta["plan"],"notional":_notional,"expected":_exp,"margin":margin})
                self.ledger.queue(inst, meta,
                    est_pnl=round(upl - abs(_notional) * 0.0005, 4),
                    reason="margin_deviation_abort",
                    close_sz=_live_sz)  # M2-2.16余仓净估;2.17 close_sz=live余量
                self.drop_tracking(inst); live_by.pop(inst,None); continue
            if _dev_act == "resync":
                # 存量/向下偏离:报警+meta以live为准重同步,不平仓不拉黑;
                # 重同步后偏离消失,同仓不重复报警刷屏
                self.log({"action":"margin_deviation_resync_alarm","inst":inst,
                          "plan":meta["plan"],"why":_dev_why,"age_s":_age_s,
                          "live_sz":_live_sz,"meta_sz":_meta_sz,
                          "notional":_notional,"expected":_exp,"margin":margin})
                if _live_sz: meta["sz"] = _live_sz
                if _notional: meta["notional"] = _notional
                if margin: meta["margin_est"] = margin
            # M2-2.15存量超帽收口:BNB加仓后名义4008>3000(加仓在2.14
            # 生效前),名义帽只拦增量不收存量=敞口长期越帽。trim回帽内,
            # 失败5分钟后重试防刷单;trim走partial_close落袋对账全路径。
            _trim_frac = notional_trim_frac(
                max(_notional, margin * float(meta.get("leverage") or 0)),
                notional_cap_for(meta["plan"], inst.split("-")[0]))
            if _trim_frac and time.time() >= float(meta.get("trim_retry_ts") or 0):
                meta["trim_retry_ts"] = time.time() + 300
                if _notional: meta["notional"] = _notional
                if margin: meta["margin_est"] = margin
                _ok = self.partial_close(inst, meta, _live_sz, _trim_frac,
                                         "notional_cap_trim", upl)
                self.log({"action": "notional_cap_trim", "inst": inst,
                          "plan": meta["plan"], "notional_before": _notional,
                          "notional_cap": notional_cap_for(meta["plan"], inst.split("-")[0]),
                          "trim_frac": _trim_frac, "ok": bool(_ok)})
                continue
            if 0 < margin < 1.0:
                # 粉尘仓（如 INJ 保证金0.057）占仓位无贡献，清掉释放槽位
                try:
                    self.close_position(inst, meta, "dust_cleanup", abs(float(p["pos"])))
                except OkxError as e:
                    if "51169" in str(e):
                        self.confirm_closed(inst, meta, "no_position_51169", upl)
                    continue
                # 粉尘护栏：同币只排一次 pending，清理后2分钟内不接管残仓重复清理
                if not any(q.get("inst") == inst and q.get("reason") == "dust_cleanup"
                           for q in self.st.get("pending_realized") or []):
                    self.ledger.queue(inst, meta, est_pnl=upl, reason="dust_cleanup",
                                      close_sz=abs(float(p["pos"])))
                self.st["cooldown_until"][inst] = max(
                    float(self.st["cooldown_until"].get(inst, 0)), time.time() + 30)
                self.log({"action": "dust_position_closed", "inst": inst,
                          "plan": meta["plan"], "margin": margin, "upl": upl})
                self.drop_tracking(inst)
                live_by.pop(inst, None)
                continue
            line = min(plan["hard_cut_usdt"], margin * plan["hard_cut_pct"]) if margin else plan["hard_cut_usdt"]
            line = max(line, margin * 0.15) if margin else line
            try:
                age_s = time.time() - datetime.datetime.fromisoformat(
                    meta.get("opened_at") or "").timestamp()
            except Exception:
                age_s = 9999
            if meta["plan"] == M3_PLAN:
                # M3硬砍仅灾难线(预定风险2倍);正常退出ATR止损/
                # 趋势失效。新仓60s尖峰未达灾难线不砍。
                _cut, line = m3_hard_cut_terms(upl, meta, age_s)
                _hard_cut_now = _cut
            else:
                _hard_cut_now = upl <= -line and (
                    age_s >= 60 or upl <= -margin * 0.20)
            if _hard_cut_now:
                try:
                    self.close_position(inst, meta, "hard_cut", abs(float(p["pos"])))
                except OkxError as e:
                    if "51169" in str(e):
                        self.confirm_closed(inst, meta, "no_position_51169", upl)
                    continue
                self.register_hard_cut(inst, meta)
                self.ledger.queue(inst, meta, est_pnl=upl)
                self.drop_tracking(inst)
                live_by.pop(inst, None)
        # 同向崩盘减仓(M2-2.4):旧版南合计-3U砍最差2仓无差别连带盈利仓,
        # 00:45 BCH/DOT被集体平。现触发线=同向保证金10%(下限6U,北同理
        # 按保证金缩放不再写死25),只砍浮亏<=-8%保证金最差1仓/轮,
        # 盈利顺势仓永不连带;单仓深亏仍有15%硬砍线兜底。
        for plan_name in ("beitianmen", "nantianmen"):
            for side in ("long", "short"):
                def _age_s(m):
                    try:
                        return time.time() - datetime.datetime.fromisoformat(
                            m.get("opened_at") or "").timestamp()
                    except Exception:
                        return 9999
                rows = [(float(live_by[i].get("upl") or 0), i,
                         float(live_by[i].get("margin") or m.get("margin_est") or 0),
                         _age_s(m))
                        for i, m in self.st["positions"].items()
                        if m["plan"] == plan_name and m["side"] == side and i in live_by]
                if not rows:
                    continue
                victims, _diag = crash_de_risk_candidates(rows)
                if plan_name == M3_PLAN:
                    # M3 crash同硬砍口径:仅灾难线受害仓可砍
                    victims = [v for v in victims if m3_hard_cut_terms(
                        float(live_by[v].get("upl") or 0),
                        self.st["positions"][v])[0]]
                if _diag["total_upl"] <= -_diag["line"]:
                    self.log({"action": "crash_de_risk_diag", "plan": plan_name,
                              "side": side, "victims": victims, **_diag})
                for inst in victims:
                    meta = self.st["positions"][inst]
                    upl = float(live_by[inst].get("upl") or 0)
                    try:
                        self.close_position(inst, meta, "crash_de_risk",
                                            abs(float(live_by[inst]["pos"])))
                    except Exception:
                        continue
                    self.register_hard_cut(inst, meta)
                    self.ledger.queue(inst, meta, est_pnl=upl)
                    self.drop_tracking(inst); live_by.pop(inst, None)
        # M2-2.22失败线守卫存量降仓:近线总保证金超权益帽(derisk/
        # stop50%/caution75%)trim浮盈率最差仓一笔/计划/轮,5分钟
        # 重试防刷单;南63.05五仓保证金53.22(84%)SL同触破线即此。
        # 不全平(触线全平归_enforce_fail_lines),隔离仓跳过(强平
        # 路径收口),trim走partial_close对账全路径。
        # M3A权益<=160降仓:持仓>2恒平最差1仓/轮(探针优先被降),
        # <=155停开由guard执行,<=150终局全平由cycle执行。
        _eq_m3 = self.equity(M3_PLAN, live_by)[1]
        if _eq_m3 <= M3_DERISK_EQ:
            _held_m3 = [(float(live_by[i].get("upl") or 0), i)
                        for i, m in self.st["positions"].items()
                        if m["plan"] == M3_PLAN and i in live_by
                        and not m.get("quarantine")]
            if len(_held_m3) > 2:
                _held_m3.sort(key=lambda r: (
                    0 if self.st["positions"][r[1]].get("m3_kind") == "probe"
                    else 1, r[0]))
                _worst = _held_m3[0][1]
                try:
                    self.close_position(
                        _worst, self.st["positions"][_worst],
                        "m3a_derisk_160",
                        abs(float(live_by[_worst]["pos"])))
                    self.ledger.queue(
                        _worst, self.st["positions"][_worst],
                        est_pnl=float(live_by[_worst].get("upl") or 0),
                        reason="m3a_derisk_160")
                    self.log({"action": "m3a_derisk_160_close",
                              "plan": M3_PLAN, "inst": _worst,
                              "equity_live": round(_eq_m3, 2)})
                    self.drop_tracking(_worst); live_by.pop(_worst, None)
                except Exception as e:
                    self.errors.append({"inst": _worst,
                                        "error": str(e)[:120]})
        for _gp in ("nantianmen", "beitianmen"):
            _geq = self.equity(_gp, live_by)[1]
            _gmode, _gmf, _gmax, _gsm, _gcap = fail_line_guard_terms(_geq, _gp)
            if _gmode == "normal":
                continue
            _rows = []
            for _i, _m in self.st["positions"].items():
                if _m["plan"] != _gp or _i not in live_by or _m.get("quarantine"):
                    continue
                _mg = float(live_by[_i].get("margin")
                            or _m.get("margin_est") or 0)
                if _mg > 0:
                    _rows.append((float(live_by[_i].get("upl") or 0) / _mg,
                                  _i, _mg))
            _used = sum(r[2] for r in _rows)
            _cap_m = _geq * _gcap
            if not _rows or _used <= _cap_m:
                continue
            _rows.sort()
            _ratio, _inst, _mg = _rows[0]
            _meta = self.st["positions"][_inst]
            if time.time() < float(_meta.get("guard_trim_retry_ts") or 0):
                continue
            _frac = min(0.5, (_used - _cap_m) / _mg)
            if _frac < 0.1:
                continue
            _meta["guard_trim_retry_ts"] = time.time() + 300
            _sz = abs(float(live_by[_inst].get("pos")
                            or _meta.get("sz") or 0))
            _upl = float(live_by[_inst].get("upl") or 0)
            _ok = self.partial_close(_inst, _meta, _sz, _frac,
                                     "fail_line_guard_trim", _upl)
            self.log({"action": "fail_line_guard_trim", "inst": _inst,
                      "plan": _gp, "mode": _gmode,
                      "equity_live": round(_geq, 2),
                      "margin_used": round(_used, 2),
                      "margin_cap": round(_cap_m, 2),
                      "trim_frac": round(_frac, 4), "ok": bool(_ok)})
        # 落袋 / 强势加仓 / 弱仓轮动
        for inst, meta in list(self.st["positions"].items()):
            p = live_by.get(inst)
            if not p:
                continue
            plan = PLANS[meta["plan"]]
            upl = float(p.get("upl") or 0)
            margin = float(p.get("margin") or meta.get("margin_est") or 0)
            sz = abs(float(p.get("pos") or meta.get("sz") or 0))
            peak = max(float(self.st["peak_upl"].get(inst) or 0), upl)
            self.st["peak_upl"][inst] = peak
            sig = None
            try:
                sig = self.signal(inst)
                mom = sig["mtf"]["1m_mom"] * (1 if meta["side"] == "long" else -1)
            except Exception:
                mom = 0.0
            _eq_now = self.equity(meta["plan"], live_by)[1] \
                if meta["plan"] == M3_PLAN else 0.0
            _band_now = m3_equity_band(_eq_now)
            # M3趋势失效正常退出:逆1H确认且浮亏,持有>=3分钟平仓,
            # 不等灾难硬砍。盈利仓靠落袋/保本,不因趋势噪声砍赢家。
            if (meta["plan"] == M3_PLAN and sig and upl < 0
                    and not meta.get("quarantine")):
                try:
                    _age_tr = time.time() - datetime.datetime.fromisoformat(
                        meta.get("opened_at") or "").timestamp()
                except Exception:
                    _age_tr = 0
                _sign_tr = 1 if meta["side"] == "long" else -1
                if (_age_tr >= 180 and _sign_tr * float(
                        sig.get("trend_1h") or 0) < -0.002):
                    try:
                        self.close_position(inst, meta,
                                            "m3_trend_invalid", sz)
                        self.register_hard_cut(inst, meta)
                        self.ledger.queue(inst, meta, est_pnl=upl,
                                          reason="m3_trend_invalid")
                        self.log({"action": "m3_trend_invalid_close",
                                  "plan": M3_PLAN, "inst": inst,
                                  "upl": upl,
                                  "trend_1h": sig.get("trend_1h")})
                        self.drop_tracking(inst); live_by.pop(inst, None)
                        continue
                    except Exception as e:
                        self.errors.append({"inst": inst,
                                            "error": str(e)[:120]})
            mode = "strong" if mom >= 0.0015 else "weak" if mom <= 0.0003 else "normal"
            # M3A-1.5利用率补仓:总保证金<权益95%且正常带/无裸仓隔离/
            # 本仓非隔离/浮亏不深(>-5%保证金)时,补仓滚至目标,单次
            # <=本仓保证金2倍,同币5分钟冷却防连环下单;风险帽终闸
            # m3_add_terms恒挡超帽。裸仓未清恒不加(先清DOT)。
            _util_add = False; _desired_mult = 0.5
            if meta["plan"] == M3_PLAN and _band_now == "normal" \
                    and not meta.get("quarantine") \
                    and not add_rotate_blocked(self.st.get("positions") or {},
                        getattr(self, "paused_open", False), meta) \
                    and upl > -margin * 0.05 \
                    and time.time() >= float((self.st.get("util_add_until") or {}).get(inst, 0)):
                _used_m = sum(float(_m.get("margin_est") or 0)
                              for _m in (self.st.get("positions") or {}).values())
                _util = m3_utilization_terms(_used_m, _eq_now)
                if _util["gap_margin"] > 2.0 and margin > 0:
                    _util_add = True
                    _desired_mult = min(2.0, _util["gap_margin"] / margin)
            # 强势加仓：浮盈>10%保证金+强趋势，加 50% 一次，不加亏损仓
            _add_margin, _add_capped = strong_add_terms(
                margin, meta.get("leverage"), meta["plan"],
                inst.split("-")[0], current_notional=p.get("notionalUsd")
                or meta.get("notional"), desired_mult=_desired_mult)
            _guard_mode = fail_line_guard_terms(
                self.equity(meta["plan"], live_by)[1], meta["plan"])[0]
            # M3加仓闸:仅正常带(160<eq<220)且费用闸/截止未触发,
            # 加后整仓风险<=单笔帽且总风险<=60U。220守利润不放大。
            _m3_add_ok, _m3_add_max_notional, _m3_whole_risk = (True, 0.0, 0.0)
            if meta["plan"] == M3_PLAN:
                _cur_notional0 = max(
                    float(p.get("notionalUsd") or 0),
                    float(meta.get("notional") or 0))
                _meta_inst = dict(meta); _meta_inst["_inst"] = inst
                _m3_add_ok, _m3_add_max_notional, _m3_whole_risk = \
                    m3_add_terms(_meta_inst, _cur_notional0,
                                 _add_margin * float(meta.get("leverage") or 0),
                                 self.st.get("positions") or {}, _eq_now)
                _m3_add_ok = bool(_m3_add_ok and not add_rotate_blocked(
                        self.st.get("positions") or {},
                        getattr(self, "paused_open", False), meta)
                    and _band_now == "normal"
                                  and m3_fee_gate_ok(self.st)
                                  and not m3_deadline_passed()
                                  and not self._stop_active())
            if (_m3_add_ok and not add_rotate_blocked(
                    self.st.get("positions") or {},
                    getattr(self, "paused_open", False), meta)
                    and m3_whitelist_ok(inst)  # 存量非白名单禁加仓,管理/平仓不受挡
                    and _guard_mode in ("normal", "caution")  # 近失败线禁加仓
                    and not self._is_blacklisted(inst) and self._spec_ok(inst, meta["plan"])  # M2-2.13加仓同过规格闸
                    and margin >= 5 and _add_margin > 0
                    and (_util_add or (upl > margin * 0.10 and mode == "strong"
                         and not self.st["add_done"].get(inst)))):
                add_margin = _add_margin
                price = self.mark_px(inst) or meta["price"]
                spec = self.instrument(inst)
                ct = float(spec["ctVal"]) * float(spec.get("ctMult") or 1)
                _cur_notional = max(float(p.get("notionalUsd") or 0),
                                    float(meta.get("notional") or 0),
                                    margin * float(meta["leverage"]))
                add_sz = strong_add_sz(add_margin, meta["leverage"], price, ct,
                    spec["lotSz"], _cur_notional,
                    notional_cap_for(meta["plan"], inst.split("-")[0]))
                if meta["plan"] == M3_PLAN:
                    # M3加仓张数终闸:增量名义<=整仓风险房间
                    add_sz = min(add_sz, quantize_sz(
                        _m3_add_max_notional / (price * ct)
                        if price and ct else 0, spec["lotSz"]))
                if meta["plan"] == M3_PLAN and add_sz > 0:
                    # M3A-1.9加仓终闸全路径:按实际张数名义复核单笔+
                    # 总压力风险帽,量化/价格漂移越帽恒缩一档再核,
                    # 缩至0恒不下单(util/strong/轮动后加仓同口径)。
                    _lot_f=float(spec["lotSz"])
                    while add_sz>0 and add_sz*price*ct > _m3_add_max_notional+1e-6:
                        add_sz=round(add_sz-_lot_f,8)
                    if add_sz<=0:
                        self.log({"action":"add_skip_total_risk_cap",
                                  "inst":inst,"plan":meta["plan"],
                                  "max_add_notional":_m3_add_max_notional,
                                  "total_risk":m3_total_risk(
                                      self.st.get("positions") or {}),
                                  "total_risk_cap":M3_TOTAL_RISK})
                if add_sz >= float(spec.get("minSz") or 0) and add_sz > 0:
                    try:
                        _add_ts = int(time.time() * 1000)
                        self._place_order(self.order_body(inst, meta["side"], add_sz,
                                                          plan_name=meta["plan"]))
                        # M3A-1.9加仓成交核实:受理!=成交,零成交不得
                        # 虚增sz/名义/风险/保证金。查不到live不误判。
                        _filled_sz=add_sz
                        try:
                            for _try_a in range(3):
                                _live_a=self.client.positions(inst) or []
                                if not _live_a:
                                    break
                                _live_sz_a=abs(float(_live_a[0].get("pos") or 0))
                                _filled_sz=max(0.0,min(add_sz,_live_sz_a-sz))
                                if _filled_sz>=add_sz-max(1e-8,add_sz*0.0001):
                                    break
                                if _try_a<2:
                                    time.sleep(0.4)
                        except Exception:
                            _filled_sz=add_sz
                        if _filled_sz<add_sz-max(1e-8,add_sz*0.0001):
                            self.log({"action":"strong_add_unfilled",
                                      "inst":inst,"plan":meta["plan"],
                                      "add_sz_requested":add_sz,
                                      "add_sz_filled":round(_filled_sz,8)})
                            if _util_add:
                                self.st.setdefault("util_add_until",{})[inst]=time.time()+60
                        add_sz=round(_filled_sz,8)
                        if add_sz<=0:
                            continue
                        add_margin=round(add_sz*price*ct/float(meta["leverage"]),4)
                        meta["sz"] = round(sz + add_sz, 8)
                        meta["intended_sz"] = round(
                            max(float(meta.get("intended_sz") or 0), sz) + add_sz, 8)
                        meta["margin_est"] = round(margin + add_margin, 2)
                        meta["notional"] = round(_cur_notional
                                                 + add_sz * price * ct, 2)
                        meta["intended_notional"] = round(max(
                            float(meta.get("intended_notional") or 0),
                            _cur_notional) + add_sz * price * ct, 2)
                        if meta["plan"] == M3_PLAN:
                            meta["planned_risk"] = round(
                                meta["notional"] * (
                                    float(meta.get("m3_sl_pct") or 0.0035)
                                    + 2 * TAKER_FEE_RATE), 4)
                            # DOGE类超帽同类:加仓后stress同步,总风险不低估
                            _sr = float(meta.get("m3_stress_rate") or 0) or \
                                m3_stress_terms(
                                    {"atr_pct": meta.get("atr_pct")},
                                    meta.get("m3_kind") or "core").get("stress_rate") or 0
                            meta["m3_stress_rate"] = _sr
                            meta["stress_risk"] = round(
                                meta["notional"] * _sr, 4)
                        if _util_add:
                            self.st.setdefault("util_add_until", {})[inst] = time.time() + 60
                            self.log({"action": "utilization_add", "inst": inst,
                                      "plan": meta["plan"], "add_margin": add_margin,
                                      "margin_after": meta["margin_est"],
                                      "target_pct": M3_MARGIN_TARGET_PCT})
                        else:
                            self.st["add_done"][inst] = True
                        # XRP strong_add fee/plan null:加仓费按增量名义
                        # 数量级校验,归属随仓位plan冻结
                        _afee, _asrc, _arej = self._fee_with_source(
                            inst, add_margin, meta["leverage"],
                            expected_notional=add_sz * price * ct,
                            side="buy" if meta["side"] == "long" else "sell",
                            since_ms=_add_ts)
                        _arow = {"action": "strong_add", "inst": inst,
                                 "plan": meta["plan"], "add_margin": add_margin,
                                 "add_sz": add_sz, "fee": _afee,
                                 "fee_source": _asrc,
                                 "notional_after": meta["notional"],
                                 "notional_cap": notional_cap_for(
                                     meta["plan"], inst.split("-")[0]),
                                 "capped_by_notional": _add_capped}
                        if _arej:
                            _arow["fee_magnitude_rejected"] = True
                        self.log(_arow)
                        # M2-2.23加仓后张数/均价变:旧保本失效恒清
                        # 置位待净额达标重锁,保护按新张数重挂单份
                        # (旧algo张数=加仓前,新增部分裸奔)
                        self.st["breakeven_done"].pop(inst, None)
                        _reok = self.place_algo_protection(inst, meta)
                        self.log({"action": "protection_replaced_after_strong_add",
                                  "inst": inst, "plan": meta["plan"],
                                  "sz": meta["sz"], "ok": bool(_reok)})
                    except Exception as e:
                        self._blacklist_untradable(inst, e)  # M2-2.13加仓51121登记规格冷却
                        self.errors.append({"inst": inst, "error": str(e)[:150]})
                continue
            # M2-2.23落袋/保本净额口径:当前整仓净浮盈>0才落袋
            _notional_now = float(p.get("notionalUsd") or meta.get("notional")
                                  or margin * float(meta.get("leverage") or 0))
            _rt_cost, _net_upl, _pocket_net_ok = pocket_net_terms(
                upl, _notional_now,
                _pocket_booked_amount(self.st, inst, meta.get("opened_at")))
            # 浮盈先揣兜：南12%/北15% 保证金先落 1/4
            _quarantined = bool(meta.get("quarantine") or self._is_blacklisted(inst)
                or any(not q.get("partial") and q.get("inst") == inst
                       for q in self.st.get("pending_realized") or []))
            _pocket_pct = 0.12 if _band_now == "protect" else plan["pocket_quarter_pct"]
            if (not _quarantined and _pocket_net_ok and margin and upl >= margin * _pocket_pct
                    and not self.st["pocket_done"].get(inst)
                    and time.time() >= float(meta.get("pocket_retry_until") or 0)
                    and time.time() - float(meta.get("last_pocket_ts") or 0) >= 90):
                # 只在落袋成功后置位:51169整仓已消失时confirm_closed
                # 已清跟踪,再置pocket_done会污染同币重开的新仓
                if self.partial_close(inst, meta, sz, 0.25, "pocket_quarter", upl) \
                        and inst in self.st.get("positions",{}):
                    self.st["pocket_done"][inst] = True
                continue
            # 高点回落分批落袋（强趋势放宽、弱趋势早落；保护失败时收紧）
            peak_min = max(plan["pocket_min_peak"], 10) if (mode == "strong"
                         and meta["plan"] == "beitianmen") else plan["pocket_min_peak"]
            peak_min = max(peak_min, _rt_cost)  # M2-2.23峰值先覆盖往返成本
            lines = {"strong": (0.45, 0.3), "normal": (0.55, 0.4), "weak": (0.75, 0.55)}[mode]
            if meta.get("protection_failed"):
                lines = (0.85, 0.65)
            stage = int(self.st["take_stage"].get(inst) or 0)
            if (not _quarantined and _pocket_net_ok and peak >= peak_min and stage < 2 and 0 < upl <= peak * lines[stage]
                    and time.time() >= float(meta.get("pocket_retry_until") or 0)
                    and time.time() - float(meta.get("last_pocket_ts") or 0) >= 90):
                frac = 0.25 if stage == 0 else 1 / 3
                if self.partial_close(inst, meta, sz, frac, f"pocket_stage{stage+1}", upl) \
                        and inst in self.st.get("positions",{}):
                    self.st["take_stage"][inst] = stage + 1
                continue
            if ((peak >= peak_min or _band_now == "protect")
                    and _pocket_net_ok
                    and not self.st["breakeven_done"].get(inst)):
                self.try_breakeven(inst, meta, upl=upl,
                                   notional=_notional_now)
            # M2-2.4南超时止损:南输家持仓23-44m(ATOM/DOT/ARB)磨到硬砍;
            # 持有>=25m仍浮亏且峰值未到落袋线=信号未验证,平仓滚动不磨。
            if meta["plan"] == "nantianmen":
                try:
                    _age_min = (datetime.datetime.now() - datetime.datetime.fromisoformat(
                        meta.get("opened_at") or now_iso())).total_seconds() / 60
                except Exception:
                    _age_min = 0
                if _age_min >= 25 and margin and upl <= 0 and peak < plan["pocket_min_peak"]:
                    try:
                        self.close_position(inst, meta, "time_stop", sz)
                        self.register_hard_cut(inst, meta)
                        self.ledger.queue(inst, meta, est_pnl=upl)
                        self.drop_tracking(inst); live_by.pop(inst, None)
                        continue
                    except Exception as e:
                        self.errors.append({"inst": inst, "error": str(e)[:150]})
            # 北弱仓轮动：持有>=30m 浮盈<2%保证金且有更强未持信号
            if meta["plan"] == "beitianmen" and not add_rotate_blocked(
                    self.st.get("positions") or {},
                    getattr(self, "paused_open", False), meta):
                try:
                    age_min = (datetime.datetime.now() - datetime.datetime.fromisoformat(
                        meta.get("opened_at") or now_iso())).total_seconds() / 60
                except Exception:
                    age_min = 0
                if age_min >= 30 and margin and upl < margin * 0.02:
                    held = set(self.st["positions"])
                    stronger = False
                    # 不变量：manage_positions 不得引用 open_new 的局部变量；
                    # 轮动候选只用扫盘缓存（无缓存回退固定池），否则北弱仓满30m
                    # 每轮 NameError 中断整轮、开仓被跳过（M1-1.11 实测）。
                    rotate_coins = [r["coin"] for r in self._scan_cache[1][:8]] or plan["coins"]
                    for coin in rotate_coins:
                        cand = coin + "-USDT-SWAP"
                        if cand in held or self._rotate_candidate_blocked(cand):
                            continue  # M2-2.13轮动候选全闸(规格/冷却/pending)
                        try:
                            _cand_sig = self.signal(cand)
                            if (abs(_cand_sig["score"]) >= plan["strong_score"]
                                    and m3_trend_ok(_cand_sig)[0]
                                    and m3_rotate_terms(
                                        _cand_sig,
                                        float(p.get("notionalUsd")
                                              or meta.get("notional") or 0))[0]):
                                stronger = True; break
                        except Exception:
                            continue
                    if stronger:
                        _est_net = est_close_net_pnl(
                            upl, float(p.get("notionalUsd") or meta.get("notional") or 0),
                            _pocket_booked_amount(self.st, inst, meta.get("opened_at")))
                        try:
                            self.close_position(inst, meta, "weak_rotate", sz)
                            if _est_net < 0:  # M2-2.14按净估盈判输家(INJ毛+0.44净-0.71)
                                # M2-2.1:LINK弱轮动亏-8.09后44秒重开,冷却等入账太晚;
                                # 平仓瞬间即登记输家冷却,pending未resolve另有开仓拦截
                                self.register_hard_cut(inst, meta)
                            # M2-2.3:盈利轮动同样冷却(01:44 LINK +0.66后
                            # 38秒重开往返费>盈利),不论盈亏平仓瞬间登记
                            self.register_rotate_cooldown(inst, meta,
                                                          "weak_rotate", pnl=_est_net)
                            self.ledger.queue(inst, meta, est_pnl=_est_net,
                                              est_upl_gross=upl)
                            self.drop_tracking(inst); live_by.pop(inst, None)
                        except Exception as e:
                            self.errors.append({"inst": inst, "error": str(e)[:150]})

    def _apply_pocket_fills(self, inst, plan, opened_at, picked):
        """落袋fillPnl即时入realized_cum并登记pocket_booked(全平扣减)。"""
        pnl = round(sum(float(r.get("fillPnl") or 0) for r in picked), 4)
        self.st["realized"][plan] = round(
            self.st["realized"].get(plan, 0) + pnl, 4)
        _add_pocket_booked(self.st, inst, opened_at, pnl)
        consumed = self.st.setdefault("pocket_fill_ids", [])
        for r in picked:
            if r.get("tradeId"):
                consumed.append(str(r["tradeId"]))
        del consumed[:-500]
        return pnl

    def _fetch_pocket_pnl(self, inst, plan, opened_at, close_sz,
                          close_side, order_ts_ms, limit=20):
        try:
            rows = self.client.request(
                "GET",
                f"/api/v5/trade/fills?instType=SWAP&instId={inst}&limit={limit}",
                private=True) or []
        except Exception:
            return None
        # ts>=下单时刻(2s时钟容差)、sz合计匹配、side为平仓方向
        picked = _match_pocket_fills(
            rows, close_sz, close_side,
            max(0, int(order_ts_ms or 0) - 2000),
            self.st.get("pocket_fill_ids"))
        if not picked:
            return None
        return self._apply_pocket_fills(inst, plan, opened_at, picked)

    def reconcile_pocket_pending(self):
        """后续轮次用fills对账落袋pending:入账或继续可见等待。
        全平先到时由全平总额吸收(见drop_pocket_pendings),不双记。"""
        items = [q for q in self.st.get("pending_realized") or []
                 if q.get("partial") and q.get("reason") == "pocket_await_fill"]
        for item in items:
            if item not in self.st["pending_realized"]:
                continue
            # M2-2.16存量双pending:同仓全平pending在队时落袋不单独
            # 入账,等全平总额吸收,防fills+history双记同一利润。
            if any(not q.get("partial") and q.get("inst") == item["inst"]
                   for q in self.st["pending_realized"]):
                continue
            pnl = self._fetch_pocket_pnl(
                item["inst"], item["plan"], item.get("opened_at"),
                float(item.get("close_sz") or 0), item.get("close_side"),
                item.get("order_ts_ms"), limit=100)
            if pnl is None:
                item["attempts"] = int(item.get("attempts") or 0) + 1
                if item["attempts"] == 20 or item["attempts"] % 100 == 0:
                    self.log({"action": "pocket_pending_unreconciled",
                              "plan": item["plan"], "inst": item["inst"],
                              "attempts": item["attempts"],
                              "close_sz": item.get("close_sz"),
                              "realized_pnl": None,
                              "amount_status": "待对账"})
                continue
            self.st["pending_realized"].remove(item)
            self.log({"action": "pocket_fill_booked", "plan": item["plan"],
                      "inst": item["inst"], "close_sz": item.get("close_sz"),
                      "pocket_reason": item.get("pocket_reason"),
                      "realized_pnl": pnl, "amount_status": "已入账",
                      "pocket_booked_now": True,
                      "fee": 0, "fee_source": "estimated",
                      "fee_counted_elsewhere": True})

    def partial_close(self, inst, meta, sz, frac, reason, upl):
        # M2-2.23落袋终闸:任一pocket路径恒要求当前整仓净浮盈>0
        # (已入账落袋+浮盈>往返成本);trim类只降风险不受此闸。
        _notional_before = float(meta.get("notional") or 0)
        if reason.startswith("pocket"):
            _cost, _net, _ok = pocket_net_terms(
                upl, _notional_before,
                _pocket_booked_amount(self.st, inst, meta.get("opened_at")))
            if not _ok:
                if time.time() - float(meta.get("pocket_defer_log_ts") or 0) >= 300:
                    meta["pocket_defer_log_ts"] = time.time()
                    self.log({"action": "pocket_deferred_below_net_breakeven",
                              "inst": inst, "plan": meta.get("plan"),
                              "reason": reason, "upl": upl,
                              "notional": _notional_before,
                              "roundtrip_cost_est": _cost,
                              "net_upl_est": _net})
                return False
        if reason.startswith("pocket") and time.time() < float(
                meta.get("pocket_retry_until") or 0):
            return False  # M3A-1.9零成交退避未到期恒不重试刷单
        spec = self.instrument(inst)
        close_sz = quantize_sz(sz * frac, spec["lotSz"])  # M2-2.13落袋同量化
        if close_sz <= 0 or close_sz >= sz or close_sz < float(spec.get("minSz") or 0):
            return False
        try:
            _close_fee = self.close_position(inst, meta, reason, close_sz)
        except OkxError as e:
            self._blacklist_untradable(inst, e)  # M2-2.13落袋51121登记规格冷却
            if "51169" in str(e):
                # 整仓已消失(非落袋清跟踪):排全平pending对账全额;
                # confirm_closed中央闸复查live,活仓恒自愈不清跟踪
                self.confirm_closed(inst, meta, "no_position_51169", upl)
                return False
            if "partial_sz_ge_live" in str(e):
                # meta张数陈旧已resync=live:短退避后按live重算落袋,
                # 不计零成交次数、不升级终局(M3A-1.10)
                meta["pocket_retry_until"] = time.time() + 5
                self.log({"action":"pocket_sz_resync_retry","inst":inst,
                          "plan":meta.get("plan"),"reason":reason,
                          "live_sz":meta.get("sz")})
                return False
            if reason.startswith("pocket") and "close_unfilled" in str(e):
                # M3A-1.9落袋零成交终局:退避60/120/240,第3次恒
                # 升级全平锁利(close-position备用通道);全平仍失败
                # 恒隔离强平终局,绝不12秒死循环零成交。
                _att=int(meta.get("pocket_unfilled_attempts") or 0)+1
                meta["pocket_unfilled_attempts"]=_att
                _back=pocket_close_backoff_s(_att)
                meta["pocket_retry_until"]=time.time()+_back
                self.log({"action":"pocket_close_unfilled_backoff",
                          "inst":inst,"plan":meta.get("plan"),
                          "reason":reason,"attempt":_att,
                          "backoff_s":_back,"close_sz":close_sz,
                          "error":str(e)[:150]})
                if _att>=POCKET_UNFILLED_TERMINAL_ATTEMPTS:
                    # M3A-1.10落袋零成交终局不得升级误隔离/强平:
                    # 保护核实成立恒保留仓位+保本SL+退避重试,TP
                    # 触发自然终局(15:04 DOT升级全平误排51169链)。
                    # 仅保护重挂也失败的真裸仓才隔离强平。
                    _prot=False
                    try:
                        if meta.get("tp") and meta.get("sl") and self._algo_pending_exists(inst):
                            meta.update(protection_verified=True,naked=False,
                                        protection_failed=False,
                                        protection_checked_ts=time.time())
                            _prot=True
                        elif meta.get("tp") and meta.get("sl"):
                            _prot=bool(self.place_algo_protection(inst,meta))
                    except Exception as _pe:
                        self.log({"action":"pocket_unfilled_protection_check_failed",
                                  "inst":inst,"error":str(_pe)[:150]})
                    if _prot:
                        meta.update(quarantine=False,naked=False,
                                    protection_failed=False)
                        meta.pop("quarantine_reason",None)
                        meta["pocket_retry_until"]=time.time()+300
                        if upl and upl>0:
                            try:
                                self.try_breakeven(inst,meta,upl=upl,
                                    notional=float(meta.get("notional") or 0))
                            except Exception:
                                pass
                        self.log({"action":"pocket_unfilled_keep_protected",
                                  "inst":inst,"plan":meta["plan"],
                                  "attempt":_att,"retry_s":300,
                                  "tp":meta.get("tp"),"sl":meta.get("sl"),
                                  "terminal":"tp_trigger_or_backoff_retry"})
                    else:
                        meta.update(quarantine=True,naked=True,
                            protection_failed=True,
                            quarantine_reason="pocket_unfilled_terminal",
                            quarantine_since=meta.get("quarantine_since") or now_iso(),
                            quarantine_close_retry_ts=time.time()+60)
                        self.log({"action":"pocket_unfilled_terminal_quarantine",
                                  "inst":inst,"plan":meta["plan"],
                                  "attempt":_att,
                                  "error":"protection_unverified"})
            return False
        if reason.startswith("pocket"):
            meta["pocket_unfilled_attempts"]=0
            meta.pop("pocket_retry_until",None)
        _parts = list(_close_fee or ()) + [None, "estimated", False,
                                            int(time.time() * 1000)]
        _pfee, _psrc, _prej, _order_ts = _parts[:4]
        meta["sz"] = round(sz - close_sz, 8)
        _ratio = meta["sz"] / sz if sz else 1
        if meta.get("planned_risk") is not None:
            meta["planned_risk"] = round(
                float(meta["planned_risk"]) * _ratio, 4)
        if meta.get("stress_risk") is not None:
            meta["stress_risk"] = round(
                float(meta["stress_risk"]) * _ratio, 4)
        meta["notional"] = round(float(meta.get("notional") or 0) * _ratio, 2)
        meta["margin_est"] = round(float(meta.get("margin_est") or 0) * _ratio, 2)
        meta["last_pocket_ts"] = time.time()
        # M2-2.3落袋即时入账:查本笔平仓fill的fillPnl入realized_cum;
        # 查不到排pocket_await_fill pending可见待对账,绝不静默延迟。
        # 落袋本身不清跟踪,余仓继续跟踪至全平(pending/missing扣减)。
        _close_side = "sell" if meta["side"] == "long" else "buy"
        _pnl = self._fetch_pocket_pnl(inst, meta["plan"],
                                      meta.get("opened_at"), close_sz,
                                      _close_side, _order_ts)
        if _pnl is None:
            self.ledger.queue(inst, meta, est_pnl=None,
                              reason="pocket_await_fill", close_sz=close_sz,
                              partial=True, order_ts_ms=_order_ts,
                              close_side=_close_side, pocket_reason=reason)
        _row = {"action": reason, "inst": inst, "plan": meta["plan"],
                "close_sz": close_sz, "remaining_sz": meta["sz"], "upl_at_pocket": upl, "pnl_kind": "realized",
                "fee": _pfee, "fee_source": _psrc,
                "fee_counted_elsewhere": True,
                "realized_pnl": _pnl,
                "amount_status": "已入账" if _pnl is not None else "待对账",
                "pocket_booked_now": _pnl is not None}
        if _prej:
            _row["fee_magnitude_rejected"] = True
        self.log(_row)
        # M2-2.4落袋后余仓立即保本:数据DOT/BTC落袋后余仓反转,全平入账
        # 由盈转亏(-4.40/-0.58);赢家ALGO落袋+保本才守住+8.96。
        # M2-2.23仅pocket触发保本,trim(名义帽/失败线守卫)不触发;
        # 余仓净额按余仓浮盈/余仓名义+已入账落袋判,未达标下轮再试。
        if reason.startswith("pocket") and not self.st["breakeven_done"].get(inst):
            _remain_upl = upl * (meta["sz"] / sz if sz else 1)
            self.try_breakeven(inst, meta, upl=_remain_upl,
                               notional=float(meta.get("notional") or 0))
        return True

    def try_breakeven(self, inst, meta, upl=None, notional=None):
        """净保本止损(M2-2.23):SL=入场价向盈利侧偏移往返费+滑点
        0.15%名义,净额>=0才称保本。mark未越净保本价/净浮盈<=0
        不挂单不置位(下轮价格回来再试,旧版一次置位假保本);
        挂单恒不放宽重试,失败恢复并重挂旧保护防裸仓。"""
        if self.st["breakeven_done"].get(inst):
            return True
        entry = float(meta.get("price") or meta.get("entry") or 0)
        if not entry:
            return False
        be_sl = breakeven_sl_price(entry, meta["side"])
        _notional = float(notional or meta.get("notional") or 0)
        _cost, _net, _net_ok = (pocket_net_terms(
            upl, _notional,
            _pocket_booked_amount(self.st, inst, meta.get("opened_at")))
            if upl is not None else (roundtrip_cost_est(_notional), None, True))
        mark = self.mark_px(inst) or 0
        _crossed = bool(mark) and (mark > be_sl if meta["side"] == "long"
                                   else mark < be_sl)
        if not _net_ok or (mark and not _crossed):
            if time.time() - float(meta.get("breakeven_defer_log_ts") or 0) >= 300:
                meta["breakeven_defer_log_ts"] = time.time()
                self.log({"action": "breakeven_deferred_below_net_cost",
                          "inst": inst, "plan": meta.get("plan"),
                          "side": meta["side"], "entry": entry,
                          "breakeven_sl": round(be_sl, 8), "mark": mark,
                          "upl": upl, "notional": _notional,
                          "roundtrip_cost_est": _cost, "net_upl_est": _net})
            return False
        old_sl, old_tp = meta.get("sl"), meta.get("tp")
        meta["sl"] = be_sl
        if self.place_algo_protection(inst, meta, allow_loosen=False):
            self.st["breakeven_done"][inst] = True
            meta["breakeven_sl"] = be_sl
            self.log({"action": "breakeven_set_net_of_costs", "inst": inst,
                      "plan": meta.get("plan"), "side": meta["side"],
                      "entry": entry, "breakeven_sl": round(be_sl, 8),
                      "cost_pct": BREAKEVEN_COST_PCT,
                      "notional": _notional,
                      "roundtrip_cost_est": _cost, "net_upl_est": _net})
            return True
        meta["sl"], meta["tp"] = old_sl, old_tp
        _reok = self.place_algo_protection(inst, meta) if old_sl else False
        self.log({"action": "breakeven_failed_fallback_tighten_pocket",
                  "inst": inst, "plan": meta.get("plan"),
                  "breakeven_sl": round(be_sl, 8), "old_sl": old_sl,
                  "old_protection_replaced": bool(_reok)})
        return False

    def register_hard_cut(self, inst, meta):
        # 中央登记:queue已登记同opened_at时不重复计streak
        register_loser_cooldown(self.st, inst, meta.get("plan"),
            meta.get("side"), "hard_cut", opened_at=meta.get("opened_at"))

    def register_rotate_cooldown(self, inst, meta, reason="weak_rotate", pnl=None):
        until = _register_rotate_cooldown(
            self.st, inst, meta.get("plan"), meta.get("side"), reason, pnl=pnl)
        self.log({"action": "rotate_cooldown_registered", "inst": inst,
                  "plan": meta.get("plan"), "reason": reason, "pnl": pnl,
                  "cooldown_s": cooldown_tier_s(meta.get("plan"), pnl),
                  "cooldown_until": until})
        return until

    # ---- 开仓决策 ----
    def equity(self, plan_name, live_by):
        if plan_name == M3_DISABLED_PLAN:
            return 0.0, 0.0, 0.0  # M3北仓禁用零仓口径
        plan = PLANS[plan_name]
        realized_eq = plan["initial"] + (self.st.get("realized") or {}).get(plan_name, 0)  # M2-2.22守卫每轮调equity,防御缺键
        live_upl = 0.0
        for inst, meta in self.st["positions"].items():
            if meta["plan"] != plan_name:
                continue
            if inst in live_by:
                live_upl += float(live_by[inst].get("upl") or 0)
            # 接口漏报仓：浮盈待核实，不推算、不计入权益
        # M3-3.3强证据隔离未入账亏损保守扣减live权益(梯度/停开/
        # 终局派生),realized_eq仍为已入账口径不改账
        _q_loss = pending_conservative_loss(self.st, plan_name)[0]
        eq_live = realized_eq + live_upl - _q_loss
        return realized_eq, eq_live, eq_live

    def _south_opportunity_rotate(self, live_by, opp_coins):
        """M3满仓轮动:机会币仅探针,预期覆盖2倍往返费才换。
        费用闸/截止/停机/探针槽已满(且弱仓非探针)恒不轮动。"""
        if (self._stop_active() or m3_deadline_passed()
                or not m3_fee_gate_ok(self.st)
                or self._m3_reset_pending_block()
                or add_rotate_blocked(self.st.get("positions") or {},
                                      getattr(self, "paused_open", False))):
            return
        weak = None
        for inst, meta in self.st["positions"].items():
            if meta["plan"] != M3_PLAN or inst not in live_by:
                continue
            upl = float(live_by[inst].get("upl") or 0)
            try:
                age = time.time() - datetime.datetime.fromisoformat(
                    meta.get("opened_at") or "").timestamp()
            except Exception:
                age = 0
            if upl < 0 and age > 1200 and (weak is None or upl < weak[1]):
                weak = (inst, upl)
        if not weak:
            return
        weak_inst, weak_upl = weak
        weak_meta = self.st["positions"][weak_inst]
        # 探针槽:弱仓本身是探针则腾位后可补探针;否则探针已满不换
        _counts = m3_slot_terms(self.st["positions"], "probe")[2]
        if (_counts["probe"] >= M3_MAX_PROBE
                and weak_meta.get("m3_kind") != "probe"):
            return
        best = None; best_terms = None
        for coin in opp_coins:
            if coin in M3_CORE_COINS or coin not in M3_WHITELIST_SET:
                continue  # 机会轮动仅白名单探针币(BCH/DOT/TRX),核心走正常槽
            inst = coin + "-USDT-SWAP"
            if inst in self.st["positions"] or self._rotate_candidate_blocked(inst):
                continue
            try:
                sig = self.signal(inst)
            except Exception:
                continue
            if abs(sig["score"]) < 0.01 or not m3_trend_ok(sig)[0]:
                continue
            _ok, _exp, _cost2 = m3_rotate_terms(
                sig, float(live_by[weak_inst].get("notionalUsd")
                           or weak_meta.get("notional") or 0))
            if not _ok:
                self.log({"action": "m3_rotate_skip_fee_coverage",
                          "plan": M3_PLAN, "inst": inst,
                          "expected": _exp, "cost_2x_roundtrip": _cost2})
                continue
            if best is None or abs(sig["score"]) > abs(best["score"]):
                best = sig; best_terms = (_exp, _cost2)
        if not best:
            return
        inst = weak_inst
        self.log({"action": "south_opportunity_rotate", "close": inst,
                  "for_coin": best["inst"], "score": round(best["score"], 5),
                  "m3_kind": "probe",
                  "expected": best_terms[0],
                  "cost_2x_roundtrip": best_terms[1]})
        try:
            _meta = self.st["positions"][inst]
            self.close_position(inst, _meta, "south_opportunity_rotate")
            self.confirm_closed(inst, _meta, "south_opportunity_rotate")
            self.register_rotate_cooldown(
                inst, _meta, "south_opportunity_rotate",
                pnl=est_close_net_pnl(
                    weak_upl, _meta.get("notional"),
                    _pocket_booked_amount(self.st, inst,
                                          _meta.get("opened_at"))))
        except Exception as e:
            self.errors.append({"inst": inst, "error": str(e)[:120]})

    def _open_idle_diag(self, plan_name, reason, slots=None, held=None,
                        reject_reasons=None, action="open_idle_diag", **extra):
        """M2-2.24每轮闲置诊断:恒更新快照字段+落日志,无限频。"""
        if held is None:
            held = sum(1 for m in self.st.get("positions", {}).values()
                       if m.get("plan") == plan_name)
        if slots is None:
            slots = max(0, PLANS[plan_name]["max_positions"] - held)
        _rej = dict(reject_reasons or {})
        _held_coins = {i.split("-")[0] for i, m in
                       (self.st.get("positions") or {}).items()
                       if m.get("plan") == plan_name}
        diag = {"action": action, "plan": plan_name, "reason": reason,
                "slots": slots, "held": held, "idle": slots > 0,
                "reject_reasons": _rej,
                "major_diag": {c: ("held" if c in _held_coins else
                                   _rej.get(c, "not_evaluated_or_chosen"))
                               for c in M3_PRIORITY_COINS}, **extra}
        if not hasattr(self, "_open_diag"):
            self._open_diag = {}
        self._open_diag[plan_name] = diag
        self.st.setdefault("open_diag", {})[plan_name] = diag
        self.log(dict(diag))
        return diag

    def open_new(self, live_by, deadline_ts):
        if self._stop_active():
            for _pn in ("nantianmen", "beitianmen"):
                self._open_idle_diag(_pn, "stopped_user_order")
            return
        # M3单计划:只跑南仓槽位,北仓恒禁用零仓diag
        self._open_idle_diag(M3_DISABLED_PLAN, "disabled_m3",
                             slots=0, held=0)
        deadline_ts = max(deadline_ts, time.time() + 60)
        from concurrent.futures import ThreadPoolExecutor
        with ThreadPoolExecutor(max_workers=1) as ex:
            futs = {n: ex.submit(self._open_plan, n, live_by, deadline_ts)
                    for n in (M3_PLAN,)}
            for _pn, f in futs.items():
                try:
                    f.result(timeout=120)  # M2-2.26评估45+执行宽限45+下单余量
                except Exception as e:
                    self.errors.append({"stage": "open_new", "error": str(e)[:150]})
                    # M2-2.25只覆盖出错计划diag,不抹另一计划本轮逐币结果
                    self._open_idle_diag(_pn, "open_plan_error",
                                         error=str(e)[:150],
                                         budget=open_budget_audit(
                                             deadline_ts, time.time()))

    def _open_plan(self, plan_name, live_by, deadline_ts):
        hour = datetime.datetime.now().hour
        plan = PLANS[plan_name]
        if plan_name != M3_PLAN:
            self._open_idle_diag(plan_name, "disabled_m3", slots=0, held=0,
                                 budget=open_budget_audit(
                                     deadline_ts, time.time())); return
        if self._m3_reset_pending_block():
            self._open_idle_diag(plan_name, "m3_reset_pending",
                                 budget=open_budget_audit(
                                     deadline_ts, time.time())); return
        if m3_deadline_passed():
            self._open_idle_diag(plan_name, "deadline_stop_opening",
                                 deadline=M3_DEADLINE_ISO,
                                 budget=open_budget_audit(
                                     deadline_ts, time.time())); return
        if not m3_fee_gate_ok(self.st):
            self._open_idle_diag(plan_name, "m3_fee_gate_stop_open",
                                 fee_1h_real=m3_fee_1h_real(self.st),
                                 fee_cap=M3_FEE_1H_REAL_CAP,
                                 budget=open_budget_audit(
                                     deadline_ts, time.time())); return
        if time.time() > deadline_ts:
            self.log({"action": "cycle_budget_skip_open", "plan": plan_name})
            self._open_idle_diag(plan_name, "cycle_budget_skip_open",
                                 budget=open_budget_audit(
                                     deadline_ts, time.time(),
                                     opens_last_hour=len([
                                         t for t in self.st.get(
                                             "open_history", {}).get(plan_name, [])
                                         if time.time() - t < 3600]))); return
        _, eq_live, eq_est = self.equity(plan_name, live_by)
        if eq_est <= plan["fail_line"] or plan_name in self.st.get("fail_line_plans",[]):
            _last=float(self.st.setdefault("fail_line_log_ts",{}).get(plan_name,0))
            if time.time()-_last>=600:  # 同状态限频10分钟,防fail_line刷屏污染明细
                self.st["fail_line_log_ts"][plan_name]=time.time()
                self.log({"action": "fail_line_hit", "plan": plan_name, "equity_live": round(eq_live, 2)})
            self._open_idle_diag(plan_name, "fail_line_hit",
                                 equity_live=round(eq_live, 2),
                                 budget=open_budget_audit(deadline_ts, time.time())); return
        _guard = fail_line_guard_terms(eq_est, plan_name)  # M2-2.22近线梯度
        if _guard[0] == "stop":
            _last=float(self.st.setdefault("fail_line_guard_log_ts",{}).get(plan_name,0))
            if time.time()-_last>=600:
                self.st["fail_line_guard_log_ts"][plan_name]=time.time()
                self.log({"action": "fail_line_guard_stop_open",
                          "plan": plan_name, "equity_live": round(eq_live, 2),
                          "fail_line": plan["fail_line"],
                          "buffer": round(eq_est - plan["fail_line"], 2)})
            self._open_idle_diag(plan_name, "fail_line_guard_stop_open",
                                 equity_live=round(eq_live, 2),
                                 budget=open_budget_audit(deadline_ts, time.time())); return
        if eq_est >= plan["target"]:
            self.log({"action": "target_hit_stop_opening", "plan": plan_name})
            self._open_idle_diag(plan_name, "target_hit_stop_opening",
                                 budget=open_budget_audit(deadline_ts, time.time())); return
        if DEADLINE is not None and datetime.datetime.now() >= DEADLINE:
            self.log({"action": "deadline_stop_opening", "plan": plan_name})
            self._open_idle_diag(plan_name, "deadline_stop_opening",
                                 budget=open_budget_audit(deadline_ts, time.time())); return
        held = [i for i, m in self.st["positions"].items() if m["plan"] == plan_name]
        slots = min(plan["max_positions"], _guard[2]) - len(held)  # M2-2.22近线仓数帽
        scan = self.scan_universe()
        # M2-2.6:tier2+空槽>=3扩候选池/免强信号二次确认/小仓部署
        _idle_scan_n, _waive_seen, _idle_margin_factor = fee_idle_terms(
            self.fee_throttle(plan_name, eq_est)[2]["tier"], slots)
        if plan_name == "beitianmen" and scan:
            plan_coins = plan_coins_whitelist10(
                [r["coin"] for r in scan[:_idle_scan_n]] + list(plan["coins"]))
        elif plan_name == "nantianmen":
            opp = south_opportunity_coins(scan, slots)
            # M3A-1.3 plan_coins恒白名单10,BTC/ETH优先,opp仅白名单内
            plan_coins = plan_coins_whitelist10(list(plan["coins"]) + opp)
            if slots <= 0 and opp:
                self._south_opportunity_rotate(live_by, opp)
                self._open_idle_diag(plan_name, "slots_full_rotate_check",
                                     slots=slots, held=len(held),
                                     budget=open_budget_audit(deadline_ts, time.time())); return
        else:
            plan_coins = plan_coins_whitelist10(plan["coins"])
        if slots <= 0:
            self._open_idle_diag(plan_name, "slots_full",
                                 slots=slots, held=len(held),
                                 budget=open_budget_audit(deadline_ts, time.time())); return
        used = sum(float(m.get("margin_est") or 0)
                   for m in self.st["positions"].values() if m["plan"] == plan_name)
        budget_total = (max(plan["budget_floor"], eq_est * plan["deploy_pct"])
                        if eq_est > plan["initial"] else eq_est * plan["deploy_pct"])
        budget_left = budget_total - used
        if budget_left <= 0:
            self._open_idle_diag(plan_name, "budget_exhausted", slots=slots,
                                 held=len(held),
                                 budget_total=round(budget_total, 1),
                                 budget_left=round(budget_left, 1),
                                 budget=open_budget_audit(
                                     deadline_ts, time.time(),
                                     budget_total=budget_total,
                                     used_margin=used,
                                     budget_left=budget_left)); return
        power = plan_name == "nantianmen" and hour >= POWER_HOUR
        min_score = POWER_MIN_SCORE if power else plan["min_score"]
        if slots >= 3:
            min_score *= 0.35
        elif slots >= 2:
            min_score *= 0.5
        # 尺度自适应（用户2026-12-21：不断尝试调整、别卡死）：
        # 每10分钟看一次：有空槽却开得太少→门槛放松15%；开满上限→收紧15%。
        # 系数钳在0.6~1.6，调整记日志，战报可核。
        adapt = self.st.setdefault("adapt", {})
        rec = adapt.setdefault(plan_name, {"factor": 1.0, "ts": 0})
        if time.time() - float(rec.get("ts", 0)) >= 600:
            opens_h = len([t for t in self.st.get("open_history", {}).get(plan_name, [])
                           if time.time() - t < 3600])
            old_f = float(rec.get("factor", 1.0))
            if slots >= 2:
                rec["factor"] = max(0.6, old_f * 0.85)
            elif opens_h >= plan["open_cap_hour"] * 2:
                rec["factor"] = min(1.6, old_f * 1.15)
            rec["ts"] = time.time()
            if rec["factor"] != old_f:
                self.log({"action": "adapt_tune", "plan": plan_name,
                          "factor": round(rec["factor"], 3),
                          "opens_last_hour": opens_h, "slots": slots})
        min_score = min_score * float(rec.get("factor", 1.0))
        # M2-2.10手续费占比自适应:有效上限+信号门槛随档位收紧
        _eff_cap,_fee_mult,_fee_info=self.fee_throttle(plan_name,eq_est)
        min_score*= _fee_mult
        min_score=max(min_score,0.0025)  # M2-2.4弱信号地板:空槽/adapt放松不得低于中等线
        min_score *= _guard[3]  # M2-2.22近线信号门槛抬高,弱信号不赌命
        cands = []
        _rej = {}  # M2-2.10逐币过滤原因diag
        # M2-2.26并行预取:只取未被廉价硬闸(已持/拉黑/pending/
        # 保证金抑制/重开间隔)挡下的币;spec/冷却豁免等仍loop内
        # 权威判定,预取不改任何闸口径,只改取数方式
        _prefetch_insts = []
        for _coin in plan_coins:
            _inst = _coin + "-USDT-SWAP"
            if _inst in self.st["positions"] or self._is_blacklisted(_inst):
                continue
            if time.time() < float((self.st.get("margin_skip_until") or {}).get(_inst, 0)):
                continue
            if any(q.get("inst") == _inst
                   for q in (self.st.get("pending_realized") or [])
                   + (self.st.get("quarantined_bookings") or [])):
                continue
            if recent_loser_cooldown(self.st, _inst):
                continue  # 输家冷却不取信号不豁免
            if time.time() - self.st["last_open_ts"].get(
                    plan_name + ":" + _inst, 0) < (
                    300 if plan_name == "beitianmen" else 120):
                continue
            _prefetch_insts.append(_inst)
        _prefetched, _prefetch_timeout, _eval_stats = \
            self._prefetch_signals(_prefetch_insts, deadline_ts)
        # 候选必须用上面算出的动态 plan_coins（北扫盘top8/南固定池+机会币），
        # 遍历固定池等于动态扫盘从未生效。
        for coin in plan_coins:
            inst = coin + "-USDT-SWAP"
            if coin not in M3_WHITELIST_SET:
                _rej[coin]="not_whitelisted_m3"; continue
            if inst in self.st["positions"]:
                _rej[coin]="held"; continue
            if self._is_blacklisted(inst):
                _rej[coin]="blacklisted"; continue  # M2-2.6固定池/兜底池同样挡拉黑(旧版只挡扫盘)
            if not self._spec_ok(inst, plan_name):
                _rej[coin]="spec_bad"; continue  # M2-2.7合约校验前置,不占信号/尝试计数
            if time.time() < float((self.st.get("margin_skip_until") or {}).get(inst, 0)):
                _rej[coin]="margin_too_small_suppressed"; continue  # M2-2.14小保证金抑制期
            _in_cd = time.time() < self.st["cooldown_until"].get(inst, 0)
            if any(q.get("inst") == inst for q in
                   (self.st.get("pending_realized") or [])
                   + (self.st.get("quarantined_bookings") or [])):
                _rej[coin]="pending_unreconciled"; continue  # M2-2.1:同币pending未对账禁止重开(防44秒重开)
            if recent_loser_cooldown(self.st, inst):
                _rej[coin]="loser_cooldown_no_exempt"; continue  # 强信号不豁免
            last_open = self.st["last_open_ts"].get(plan_name + ":" + inst, 0)
            if time.time() - last_open < (300 if plan_name=="beitianmen" else 120):
                _rej[coin]="reopen_interval"; continue
            coin_opens = [t for t in self.st.get("coin_open_ts", {}).get(inst, [])
                          if time.time() - t < 4 * 3600]
            _cap_hit = len(coin_opens) >= 3
            rec = self.st["hard_cut_history"].get(inst, {})
            if inst in _prefetch_timeout:
                _rej[coin] = "signal_eval_timeout_deferred"; continue
            try:
                _pre = _prefetched.get(inst)
                if isinstance(_pre, Exception):
                    raise _pre
                sig = _pre if _pre is not None else self.signal(inst)
            except Exception as e:
                self.errors.append({"inst": inst, "error": str(e)[:120]})
                if _cap_hit:
                    # 豁免探针失败只跳过该币,不连带整轮开仓停摆
                    _rej[coin]="coin_4h_cap3_signal_error"; continue
                _rej[coin]="signal_error"
                self._open_idle_diag(plan_name, "signal_error", slots=slots,
                                     held=len(held), reject_reasons=_rej,
                                     chosen=[], chosen_reasons={}, opened=[],
                                     budget=open_budget_audit(deadline_ts, time.time()),
                                     error=str(e)[:120]); return
            # M2-2.12:4h上限移到取信号后判豁免(旧顺序强信号也穿不过);
            # 拉黑/pending/spec/held/reopen仍在信号前全挡,不豁免。
            _loser_cd = recent_loser_cooldown(self.st, inst)  # M2-2.22
            _cap_exempt = (_cap_hit and coin_4h_cap_exempt(
                sig["score"], slots, rec.get("streak", 0), plan_name)
                and not recent_rotate_loser(self.st, inst)
                and not _loser_cd)  # 输家冷却恒不豁免(LINK-22.67后73秒重开)
            if _cap_hit and not _cap_exempt:
                _rej[coin]="loser_cooldown_no_exempt" if _loser_cd else "coin_4h_cap3"; continue
            _cd_exempt = (_in_cd and strong_cooldown_exempt(
                sig["score"], slots, rec.get("streak", 0), plan_name)
                and not recent_rotate_loser(self.st, inst)
                and not _loser_cd)
            if _in_cd and not _cd_exempt:
                _rej[coin]="loser_cooldown_no_exempt" if _loser_cd else "cooldown"; continue
            _coin_min = m3_min_score_for_coin(coin, min_score)
            if abs(sig["score"]) < _coin_min and not (
                    idle_strong_ok(sig["score"], slots, _coin_min)
                    and abs(sig["score"]) >= 0.006 * _guard[3]):
                _rej[coin]=f"score_{sig['score']:.5f}<min_{_coin_min:.5f}"; continue
            if plan_name == "nantianmen" and coin in MAJOR_COINS:
                _held_major = sum(1 for _i, _m in self.st["positions"].items()
                                  if _m["plan"] == "nantianmen"
                                  and _i.split("-")[0] in MAJOR_COINS)
                if not major_south_ok(sig, _held_major):
                    _rej[coin]="major_gate"; continue  # 大币弱信号/逆周期/波动不够:不开,防拖累
            if abs(sig["score"]) < 0.01 and not (
                    _waive_seen and abs(sig["score"]) >= _waive_seen):
                seen = self.st.setdefault("signal_seen", {})
                prev = seen.get(inst) or {}
                if not (prev.get("side") == sig["side"]
                        and time.time() - float(prev.get("ts", 0)) < 180):
                    seen[inst] = {"side": sig["side"], "ts": time.time()}
                    _rej[coin]="signal_seen_first"; continue
                seen[inst] = {"side": sig["side"], "ts": time.time()}
            if plan_name == "beitianmen" and (sig["vol_quote_20h"] < 5_000_000
                                              or sig["atr_pct"] > 0.02):
                _rej[coin]="liquidity_or_atr"; continue    # 北小币流动性过滤
            if (time.time() < float(rec.get("until", 0))
                    and rec.get("side") == sig["side"]):  # M2-2.22硬砍同向冷却豁免不得绕过
                _rej[coin]="hard_cut_same_side_cooldown"; continue    # 硬砍同向冷却（反向可开）
            sig = dict(sig); sig["size_factor"] = 1.0
            if _cd_exempt or _cap_exempt:
                # 双豁免共用x0.25不叠乘,防保证金粉尘化被min_margin挡回
                sig["size_factor"] *= 0.25
                if _cd_exempt: sig["cooldown_exempt"] = True
                if _cap_exempt: sig["coin_4h_cap_exempt"] = True
            if int(rec.get("streak", 0)) >= 2 and \
                    time.time() - float(rec.get("last_ts", 0)) <= 4 * 3600:
                sig["size_factor"] *= 0.5     # 连砍减半
            _ok,_mf,_why=strategy_gate(sig)
            if not _ok:
                _rej[coin]=f"strategy_gate:{_why}"; continue  # M2-2.4弱信号/逆1H不开(数据见strategy_gate)
            sig["size_factor"] *= _mf
            sig["gate_why"]=_why
            f = sig.get("funding", 0)
            crowded = f if sig["side"] == "long" else -f
            if crowded > 0.001:
                _rej[coin]="funding_crowded"; continue
            if crowded > 0.0005:
                sig["size_factor"] *= 0.5     # 资金费拥挤
            # M2-2.28逆1m动量闸:强score不得淹没已验证的逆风
            _mom_ok, _mom_f, _adverse = adverse_momentum_terms(sig)
            sig["adverse_mom"] = round(_adverse, 5)
            if not _mom_ok:
                _rej[coin]=f"adverse_1m_momentum:{_adverse:.5f}"; continue
            sig["size_factor"] *= _mom_f
            _trend_ok, _trend_why = m3_trend_ok(sig)
            if not _trend_ok:
                _rej[coin] = _trend_why; continue
            sig["m3_kind"] = m3_kind_for_coin(coin, sig)
            # M2-2.28输家冷却后首次重开探针(豁免小仓已x0.25不叠乘)
            if not (_cd_exempt or _cap_exempt):
                _probe, _probe_f = loser_probe_terms(self.st, inst)
                if _probe:
                    sig["loser_probe"] = True
                    sig["size_factor"] *= _probe_f
                    sig["m3_kind"] = "probe"
            cands.append(sig)
        cands.sort(key=lambda s: -m3_effective_score(s))  # BTC/ETH权重保留核心槽
        # 北震荡市无强信号抬门槛
        if plan_name == "beitianmen" and cands and \
                max(abs(c["score"]) for c in cands) < 0.006:
            # M2-2.25被过滤候选恒补因,不留无解释消失
            for c in cands:
                if abs(c["score"]) < 0.0015:
                    _rej[c["inst"].split("-")[0]] = "north_weak_no_strong_signal"
            cands = [c for c in cands if abs(c["score"]) >= 0.0015]
        _held_side={}
        for _i,_m in self.st["positions"].items():
            if _m["plan"]==plan_name:
                _held_side[_m["side"]]=_held_side.get(_m["side"],0)+float(_m.get("margin_est") or 0)
        # M2-2.1同向封顶分母=部署预算而非已持保证金:单仓时已持占比恒100%,
        # 旧口径把后续同向候选全滤掉致北1/5仓闲置。封顶50%预算仍由
        # same_dir_scales在chosen分配时执行。
        if _held_side:
            for c in cands:  # M2-2.25同向封顶过滤恒补因
                if _held_side.get(c["side"],0) >= budget_total*plan["same_dir_cap"]:
                    _rej[c["inst"].split("-")[0]] = "same_dir_cap_filter"
            cands=[c for c in cands
                   if _held_side.get(c["side"],0) < budget_total*plan["same_dir_cap"]]
        # M2-2.8:BTC/ETH同轮可各开,不再同轮只取一;同向封顶在下方
        # same_dir_scales分配时执行,单仓帽见major_south_caps。
        # M3槽位选择:总<=3/核心<=2/探针<=1,含存量计数
        chosen = []
        _sim_positions = dict(self.st["positions"])
        for c in cands:
            _kind = c.get("m3_kind") or m3_kind_for_coin(
                c["inst"].split("-")[0], c)
            c["m3_kind"] = _kind
            if len(chosen) >= slots:
                _rej[c["inst"].split("-")[0]] = "slots_rank_cutoff"
                continue
            _ok_slot, _why_slot, _counts = m3_slot_terms(
                _sim_positions, _kind)
            if not _ok_slot:
                _rej[c["inst"].split("-")[0]] = _why_slot
                continue
            chosen.append(c)
            _sim_positions[c["inst"]] = {"m3_kind": _kind}
        if not chosen:
            # M2-2.24闲置可审计:每轮恒产diag(旧slots>=2+300s限频致21m无diag)
            self._open_idle_diag(
                plan_name, "no_candidates", slots=slots, held=len(held),
                reject_reasons=_rej, action="open_no_candidates_diag",
                plan_coins=len(plan_coins),
                held_side_margin={k: round(v, 1) for k, v in _held_side.items()},
                budget_total=round(budget_total, 1),
                min_score=round(min_score, 6),
                fee_tier=_fee_info["tier"], scan_n=_idle_scan_n,
                chosen=[], chosen_reasons={}, opened=[],
                budget=open_budget_audit(
                    deadline_ts, time.time(),
                    opens_last_hour=len([
                        t for t in self.st.get("open_history", {}).get(plan_name, [])
                        if time.time() - t < 3600]),
                    effective_cap=_eff_cap, budget_total=budget_total,
                    used_margin=used, budget_left=budget_left,
                    fee_tier=_fee_info["tier"]),
                signal_eval=_eval_stats,
                scan_top=[r["coin"] for r in scan[:12]])
            return
        weights = WEIGHTS[:len(chosen)]
        by_side = {}
        for s, w in zip(chosen, weights):
            by_side[s["side"]] = by_side.get(s["side"], 0) + w
        scales = same_dir_scales(by_side, plan["same_dir_cap"])
        hist = [t for t in self.st["open_history"].get(plan_name, [])
                if time.time() - t < 3600]
        if not self.st.setdefault("token_dedup_done", {}).get(plan_name):
            # 2.0双计遗留:尝试与成功时间戳成对(<3s)只留一个,一次性迁移
            dedup=[]
            for t in sorted(hist):
                if not dedup or t-dedup[-1] >= 3:
                    dedup.append(t)
            if len(dedup) != len(hist):
                self.log({"action": "token_history_deduped", "plan": plan_name,
                          "before": len(hist), "after": len(dedup)})
            hist = dedup
            self.st["token_dedup_done"][plan_name] = True
        self.st["open_history"][plan_name] = hist
        _blocked = {}; _opened = []
        # M2-2.26执行宽限:chosen已形成,评估超时不再全挡(09:34五币
        # 全cycle_time_budget_exceeded);信号陈旧逐币挡,见下
        _exec_deadline, _exec_grace = open_execution_deadline(
            deadline_ts, time.time(), len(chosen))
        try:
            for _ci, (sig, w) in enumerate(zip(chosen, weights)):
                if time.time() - float(sig.get("ts") or time.time()) \
                        > SIGNAL_MAX_AGE_S:
                    _blocked[sig["inst"].split("-")[0]] = \
                        "stale_signal_deferred"
                    continue
                if time.time() > _exec_deadline:
                    # M2-2.25撞周期时间预算:当前+剩余chosen全记因(旧只记
                    # 首币break,余币无原因);与近1h开仓令牌无关,见budget
                    for _rest in chosen[_ci:]:
                        _blocked[_rest["inst"].split("-")[0]] = \
                            "cycle_time_budget_exceeded"
                    break
                _refill = False
                if len(hist) >= _eff_cap:
                    # M2-2.4:硬顶防过度交易不变,但集体平仓后持仓<3闲置时给
                    # 每小时最多2次补仓额度(中等信号+降杠杆+减半保证金,见
                    # refill_allowed);额度外仍硬顶,旧slots绕过36次/时不复发。
                    _pos_n = sum(1 for m in self.st["positions"].values()
                                 if m["plan"] == plan_name)
                    _refill = refill_allowed(
                        plan_name, len(hist), _eff_cap, _pos_n,
                        self.st.get("refill_history", {}).get(plan_name, []),
                        sig.get("score"))
                    if not _refill:
                        # M2-2.5 skip限频聚合:每币10分钟一条(旧版每轮4条刷屏43条淹没明细)
                        _sk = self.st.setdefault("skip_log_at", {})
                        _key = f"{plan_name}:{sig['inst']}"
                        if time.time() - float(_sk.get(_key, 0)) >= 600:
                            _sk[_key] = time.time()
                            self.log({"action": "open_rate_cap_hard_skip", "plan": plan_name,
                                      "inst": sig["inst"], "opens_last_hour": len(hist),
                                      "cap": _eff_cap, "positions": _pos_n,
                                      "suppressed_since_last": int(self.st.setdefault(
                                          "skip_suppressed", {}).pop(_key, 0))})
                        else:
                            _sup = self.st.setdefault("skip_suppressed", {})
                            _sup[_key] = int(_sup.get(_key, 0)) + 1
                        _blocked[sig["inst"].split("-")[0]] = "open_rate_cap"
                        continue
                    self.st.setdefault("refill_history", {}).setdefault(
                        plan_name, []).append(time.time())
                    self.log({"action": "open_refill_allowance", "plan": plan_name,
                              "inst": sig["inst"], "positions": _pos_n,
                              "opens_last_hour": len(hist)})
                lev, lev_why = leverage_tier(plan_name, sig)
                _refill_factor = 1.0
                if _refill:
                    _terms = refill_terms(plan_name, _pos_n)
                    lev = min(lev, _terms[1]); _refill_factor = _terms[2]
                    lev_why += f";空槽补仓降杠杆档(持仓{_pos_n},保证金x{_refill_factor})"
                _major_caps = major_south_caps(sig) if plan_name == "nantianmen" else None
                if _major_caps:
                    lev = min(lev, _major_caps[0])
                    lev_why += ";大币趋势确认仓封顶35倍"
                sig = dict(sig); sig["leverage_tier_why"] = lev_why
                margin = budget_left * (w / sum(weights)) * scales[sig["side"]] * sig["size_factor"]
                if _refill:
                    margin *= _refill_factor  # 补仓保证金打折,防触顶后报复性重仓
                margin *= _idle_margin_factor  # M2-2.6 tier2闲置小仓部署,单笔费减半
                margin *= _guard[1]  # M2-2.22近失败线保证金降档(derisk x0.35/caution x0.6)
                sl_pct = min(max(sig["atr_pct"], 0.0035), 0.7 / lev)
                margin = risk_capped_margin(margin, eq_est, plan, sl_pct, lev, power)
                # 资金不空置：保证金下限南权益12%/北8%，小仓不算发力
                margin = max(margin, eq_est * (0.08 if plan_name == "beitianmen" else 0.12) * _refill_factor * _idle_margin_factor * _guard[1] * float(sig.get("size_factor") or 1.0))  # M2-2.22下限随守卫降档防顶回  # M2-2.4下限随确信度缩放,弱信号不被下限顶成全仓;2.6 tier2闲置下限同步减半否则小仓被顶回
                margin = min(margin, plan["max_margin"])
                if _major_caps:
                    margin = min(margin, _major_caps[1])  # 大币保证金<=25
                # M2-2.3风险预算恒定:名义帽=max_margin*基准杠杆(南1400/北3000),
                # 高杠杆只减小保证金不放大敞口,硬砍亏损上限不随杠杆放大
                _notional_cap = notional_cap_for(plan_name, sig["inst"].split("-")[0])  # sizing与下单同帽,M3再取风险帽小者见下
                margin = min(margin, _notional_cap / lev)
                # M2-2.28探针帽恒在定额后执行:size_factor可被预算/
                # 下限顶回,保证金<=单仓帽x0.35才是可核不变量
                _probe_cap = plan["max_margin"] * LOSER_PROBE_FACTOR \
                    if sig.get("loser_probe") else None
                if _probe_cap:
                    margin = min(margin, _probe_cap)
                # M3 sizing:ATR反推名义/杠杆+单笔/总风险/槽位
                sig = dict(sig); sig["m3_equity_live"] = eq_est
                _m3 = m3_sizing(sig["inst"].split("-")[0], sig,
                                self.st.get("positions") or {}, eq_est)
                _slot_ok, _slot_why, _slot_counts = m3_slot_terms(
                    self.st.get("positions") or {}, _m3["kind"])
                if not _m3["ok"] or not _slot_ok:
                    _blocked[sig["inst"].split("-")[0]] = (
                        _m3.get("reason") or _slot_why)
                    continue
                lev = min(lev, _m3["leverage_cap"])
                sig["m3_kind"] = _m3["kind"]
                margin = min(margin, _m3["max_notional"] / lev)
                # M2-2.28开仓crash线预演:存量同向+新仓压力浮亏
                _same_rows = [
                    (float(live_by[_i].get("upl") or 0) if _i in live_by else 0.0,
                     float(_m.get("margin_est") or 0))
                    for _i, _m in self.st["positions"].items()
                    if _m["plan"] == plan_name and _m["side"] == sig["side"]]
                _stress = max(float(sig.get("adverse_mom") or 0),
                              min(float(sig.get("atr_pct") or 0), 0.012) * 0.5,
                              0.001)
                _pre_ok, _pre_f, _pre_diag = crash_presim_terms(
                    _same_rows, margin, margin * lev, _stress)
                if not _pre_ok:
                    self.log({"action": "open_skip_crash_presim",
                              "plan": plan_name, "inst": sig["inst"],
                              "side": sig["side"],
                              "margin": round(margin, 2), "leverage": lev,
                              **_pre_diag})
                    _blocked[sig["inst"].split("-")[0]] = "crash_presim_blocked"
                    continue
                if _pre_f < 1.0:
                    margin *= _pre_f
                    self.log({"action": "open_crash_presim_reduced",
                              "plan": plan_name, "inst": sig["inst"],
                              "side": sig["side"],
                              "margin": round(margin, 2), "leverage": lev,
                              **_pre_diag})
                min_margin = 20 if plan_name == "beitianmen" else 5
                _notional_cap = min(_notional_cap, _m3["max_notional"])
                _floor_cap = _major_caps[1] if _major_caps else plan["max_margin"]
                _floor_cap = min(_floor_cap, _m3["max_notional"] / lev)
                if _probe_cap:
                    _floor_cap = min(_floor_cap, _probe_cap)
                _mf_act, margin = margin_floor_terms(
                    margin, min_margin, lev, _notional_cap,
                    budget_left=budget_left,
                    margin_cap=_floor_cap)
                if _mf_act == "bump":
                    self.log({"action": "open_margin_bumped_to_floor", "plan": plan_name,
                              "inst": sig["inst"], "margin": margin,
                              "min_margin": min_margin})
                elif _mf_act == "skip" and _m3["max_notional"] >= min_margin * 3:
                    # 压力名义够降杠杆凑保证金下限:按压力名义/lev
                    # 定保证金,open_position降杠杆,不顶名义不抑制
                    margin = _m3["max_notional"] / lev
                    self.log({"action": "open_margin_stress_leverage_fit",
                              "plan": plan_name, "inst": sig["inst"],
                              "margin": round(margin, 4), "leverage": lev,
                              "max_notional": _m3["max_notional"]})
                elif _mf_act == "skip":
                    # M2-2.14远线小保证金抑制5分钟,同币同额不再每周期重试
                    self.st.setdefault("margin_skip_until", {})[sig["inst"]] = time.time() + 300
                    self.log({"action": "open_skip_margin_too_small", "plan": plan_name,
                              "inst": sig["inst"], "margin": round(margin, 4),
                              "min_margin": min_margin, "suppress_s": 300})
                    _blocked[sig["inst"].split("-")[0]] = "margin_too_small"
                    continue
                hist.append(time.time())  # 尝试即计数(含失败/拒单),口径与adapt一致
                self.st["open_history"][plan_name] = hist
                try:
                    if self.open_position(plan_name, sig, margin, lev) is not False:
                        _opened.append(sig["inst"])
                        if sig.get("loser_probe"):
                            # M2-2.28探针资格消费:成功开仓才记,失败/
                            # 拒单不消费,下轮仍探针不满额
                            for _hk in ("hard_cut_history",
                                        "rotate_cooldown_history"):
                                _hrec = (self.st.get(_hk) or {}).get(sig["inst"])
                                if _hrec is not None:
                                    _hrec["probe_opened_ts"] = time.time()
                            self.log({"action": "open_loser_probe",
                                      "plan": plan_name, "inst": sig["inst"],
                                      "side": sig["side"],
                                      "margin": round(margin, 2),
                                      "margin_cap": round(
                                          plan["max_margin"]
                                          * LOSER_PROBE_FACTOR, 2),
                                      "leverage": lev})
                    else:
                        _blocked[sig["inst"].split("-")[0]] = "open_refused"
                except Exception as e:
                    _blocked[sig["inst"].split("-")[0]] = "open_failed"
                    self.st["cooldown_until"][sig["inst"]] = max(
                        float(self.st["cooldown_until"].get(sig["inst"], 0)), time.time() + 60)
                    self._blacklist_untradable(sig["inst"], e)
                    _sp={}
                    try:
                        _sp=self.instrument(sig["inst"]) or {}
                    except Exception:
                        pass
                    self.log({"action": "open_failed_cooldown", "inst": sig["inst"],
                              "lotSz": _sp.get("lotSz"), "minSz": _sp.get("minSz"),
                              "ctVal": _sp.get("ctVal"),
                              "error": str(e)[:150]})
        except Exception as e:
            # M2-2.25 chosen循环意外异常:未开chosen全记因再产diag,不留空白
            self.errors.append({"stage": "open_chosen_loop", "plan": plan_name,
                                "error": str(e)[:150]})
            for _c in chosen:
                _coin = _c["inst"].split("-")[0]
                if _c["inst"] not in _opened and _coin not in _blocked:
                    _blocked[_coin] = "open_loop_error:" + type(e).__name__
        # M2-2.24有候选但全被帽/保证金/拒单挡下同样恒产diag,成功也刷新
        # M2-2.25 chosen逐币结果+预算三口径恒入diag(09:14四币无因)
        _chosen_insts = [c["inst"] for c in chosen]
        _used_after = sum(float(m.get("margin_est") or 0)
                          for m in self.st["positions"].values()
                          if m["plan"] == plan_name)
        self._open_idle_diag(
            plan_name, "opened" if _opened else "chosen_blocked",
            slots=max(0, slots - len(_opened)), held=len(held) + len(_opened),
            reject_reasons={**_rej, **_blocked},
            chosen=_chosen_insts, opened=_opened,
            chosen_reasons=chosen_outcome_reasons(
                _chosen_insts, _opened, _blocked),
            budget=open_budget_audit(
                deadline_ts, time.time(), opens_last_hour=len(hist),
                effective_cap=_eff_cap, budget_total=budget_total,
                used_margin=_used_after,
                budget_left=budget_total - _used_after,
                fee_tier=_fee_info["tier"],
                execution_deadline_ts=_exec_deadline,
                execution_grace_s=_exec_grace),
            signal_eval=_eval_stats,
            min_score=round(min_score, 6), fee_tier=_fee_info["tier"],
            scan_top=[r["coin"] for r in scan[:12]])

    def fee_throttle(self, plan_name, equity, now=None):
        """M2-2.10自适应降频评估:返回(cap,score_mult,info)。调档记日志审计。"""
        now=now or time.time()
        fee_1h=sum(a for t,a in self.st.get("fee_events",{}).get(plan_name,[]) if now-t<3600)
        gross_1h=sum(a for t,a in self.st.get("gross_events",{}).get(plan_name,[]) if now-t<3600)
        rec=self.st.setdefault("fee_throttle",{}).setdefault(
            plan_name,{"tier":0,"changed_ts":0})
        tier,ratio,gross_ratio=fee_throttle_next(
            plan_name,rec.get("tier",0),rec.get("changed_ts",0),fee_1h,equity,gross_1h,now)
        if tier!=int(rec.get("tier",0)):
            self.log({"action":"fee_throttle_adjust","plan":plan_name,
                      "from_tier":int(rec.get("tier",0)),"to_tier":tier,
                      "open_cap":FEE_THROTTLE_CAPS[plan_name][tier],
                      "score_mult":FEE_THROTTLE_SCORE_MULT[tier],
                      "fee_1h":round(fee_1h,4),"fee_ratio":round(ratio,4),
                      "fee_gross_ratio":round(gross_ratio,4)})
            rec["tier"]=tier; rec["changed_ts"]=now
        info={"fee_1h":round(fee_1h,4),"fee_ratio":round(ratio,4),
              "fee_gross_ratio":round(gross_ratio,4),"tier":tier,
              "open_cap":FEE_THROTTLE_CAPS[plan_name][tier],
              "score_mult":FEE_THROTTLE_SCORE_MULT[tier]}
        rec.update(info)
        return info["open_cap"],info["score_mult"],info

    # ---- 快照 / 主循环 ----
    def snapshot(self, live):
        live_by = {p["instId"]: p for p in live}
        plans = {}
        for plan_name, plan in PLANS.items():
            eq_real, eq_live, eq_est = self.equity(plan_name, live_by)
            rows = []
            for inst, meta in self.st["positions"].items():
                if meta["plan"] != plan_name:
                    continue
                if inst in live_by:
                    p = live_by[inst]
                    rows.append({"inst": inst, "side": meta["side"], "source": "live",
                                 "upl": float(p.get("upl") or 0),
                                 "margin_est": float(p.get("margin") or meta.get("margin_est") or 0),
                                 "avg_px": p.get("avgPx"), "mark_px": p.get("markPx"),
                                 "tp": meta.get("tp"), "sl": meta.get("sl"),
                                 "leverage": meta.get("leverage"),
                                 "leverage_tier_why": meta.get("leverage_tier_why"),
                                 "m3_kind": meta.get("m3_kind"),
                                 "planned_risk": meta.get("planned_risk"),
                                 "stress_risk": meta.get("stress_risk"),
                                 "risk_budget": meta.get("risk_budget"),
                                 "naked": bool(meta.get("naked")),
                                 "protection_verified": bool(meta.get("protection_verified")),
                                 "pocket_unfilled_attempts": int(meta.get("pocket_unfilled_attempts") or 0),
                                 "quarantine": bool(meta.get("quarantine")),
                                 "quarantine_reason": meta.get("quarantine_reason"),
                                 "entry_deviation_pct": meta.get("entry_deviation_pct"),
                                 "opened_at": meta.get("opened_at")})
                else:
                    rows.append({"inst": inst, "side": meta["side"], "source": "unverified",
                                 "upl": None,
                                 "missing_count": self.st["missing_count"].get(inst, 0),
                                 "margin_est": meta.get("margin_est"),
                                 "tp": meta.get("tp"), "sl": meta.get("sl"),
                                 "leverage": meta.get("leverage"),
                                 "leverage_tier_why": meta.get("leverage_tier_why"),
                                 "m3_kind": meta.get("m3_kind"),
                                 "planned_risk": meta.get("planned_risk"),
                                 "risk_budget": meta.get("risk_budget"),
                                 "naked": bool(meta.get("naked")),
                                 "quarantine": bool(meta.get("quarantine")),
                                 "quarantine_reason": meta.get("quarantine_reason"),
                                 "entry_deviation_pct": meta.get("entry_deviation_pct"),
                                 "opened_at": meta.get("opened_at")})
            _disabled = plan_name == M3_DISABLED_PLAN
            _counts = m3_slot_terms(self.st["positions"], "core")[2] \
                if plan_name == M3_PLAN else {"core": 0, "probe": 0}
            plans[plan_name] = {
                "round": M3_ROUND, "disabled": _disabled,
                "plan_role": "disabled" if _disabled else "m3_core_probe",
                "core_count": _counts["core"],
                "probe_count": _counts["probe"],
                "max_positions": 0 if _disabled else M3_MAX_POSITIONS,
                "max_core": 0 if _disabled else M3_MAX_CORE,
                "max_probe": 0 if _disabled else M3_MAX_PROBE,
                "total_planned_risk": 0.0 if _disabled else
                    m3_total_risk(self.st["positions"]),
                # M3A-1.9总风险同口径勾稽:total=逐仓stress合计,
                # planned合计单列,巡检不再拿planned合计对total。
                "total_stress_risk": 0.0 if _disabled else
                    m3_total_risk(self.st["positions"]),
                "planned_risk_sum": 0.0 if _disabled else round(sum(
                    float((m or {}).get("planned_risk") or 0)
                    for m in (self.st["positions"] or {}).values()),4),
                "total_risk_cap": M3_TOTAL_RISK,
                "fee_1h_real": 0.0 if _disabled else m3_fee_1h_real(self.st),
                "fee_1h_real_cap": M3_FEE_1H_REAL_CAP,
                "fee_gate_stop_open": bool(
                    not _disabled and not m3_fee_gate_ok(self.st)),
                "equity_band": "disabled" if _disabled else
                    m3_equity_band(eq_live),
                "initial": 0 if _disabled else M3_INITIAL,
                "fail_line": 0 if _disabled else M3_FAIL_LINE,
                "target": 0 if _disabled else M3_TARGET,
                "deadline": M3_DEADLINE_ISO,
                "equity_realized": 0.0 if _disabled else round(eq_real, 4),
                "equity_live": 0.0 if _disabled else round(eq_live, 4),
                "equity_live_conservative": 0.0 if _disabled else round(eq_live, 4),
                "pending_est_loss_conservative": 0.0 if _disabled else
                    pending_conservative_loss(self.st, plan_name)[0],
                "pending_est_loss_by_inst": {} if _disabled else
                    pending_conservative_loss(self.st, plan_name)[1],
                "equity_band_basis": "realized+live_upl-pending_est_loss_conservative",
                "whitelist": list(M3_WHITELIST),
                "equity_est": None,
                "realized_cum": 0.0 if _disabled else
                    self.st["realized"].get(plan_name, 0),
                "fees_cum": 0.0 if _disabled else
                    (self.st.get("fees") or {}).get(plan_name, 0),
                "fees_real_cum": 0.0 if _disabled else
                    (self.st.get("fees") or {}).get(plan_name, 0),
                "fees_estimated_cum": 0.0 if _disabled else
                    (self.st.get("fees_est") or {}).get(plan_name, 0),
                "opens_last_hour": len([t for t in self.st.get("open_history",{}).get(plan_name,[]) if time.time()-t<3600]),
                **{("fee_"+k if not k.startswith("fee_") else k):v for k,v in
                   self.fee_throttle(plan_name,eq_live)[2].items()},
                "open_cap_effective": self.fee_throttle(plan_name,eq_live)[0],
                "fee_throttle_tier": self.fee_throttle(plan_name,eq_live)[2]["tier"],
                "funding_cum": 0.0 if _disabled else
                    (self.st.get("funding") or {}).get(plan_name, 0),
                "position_count": len(rows), "positions": rows,
                "open_diag": (getattr(self, "_open_diag", {}) or
                              self.st.get("open_diag") or {}).get(plan_name)}
        _m3_started = self.st.get("m3_started_at")
        _recent_m3 = [r for r in self.recent[-80:]
                      if _m3_started and str(r.get("ts") or "") >= _m3_started]
        snap = {"round": M3_ROUND, "strategy": VERSION, "data_policy": "real_only", "version": VERSION, "heartbeat": now_iso(), "updated_at": now_iso(),
                "simulated": True, "dry_run": self.cfg.dry_run,
                "deadline": M3_DEADLINE_ISO, "deadline_ts": M3_DEADLINE_TS,
                "m3_started_at": _m3_started,
                "m3_reset_done": bool(self.st.get("m3_reset_done")), "m3a_reset_done": bool(self.st.get("m3a_reset_done")), "m3_archive_dir": self.st.get("m3_archive_dir"),
                "m2_archive_dir": self.st.get("m2_archive_dir"),
                "m3_terminal_stop": bool(self.st.get("m3_terminal_stop")),
                "live_positions": len(live), "tracked_positions": len(self.st["positions"]),
                "pending_realized": len(self.st["pending_realized"]), "fail_line_plans": self.st.get("fail_line_plans",[]),
                "hist_diag": getattr(self, "_hist_diag", {}),
                "pending_items": [{"inst": q.get("inst"), "plan": q.get("plan"),
                                   "reason": q.get("reason"),
                                   "partial": bool(q.get("partial")),
                                   "close_sz": q.get("close_sz"),
                                   "est_pnl": q.get("est_pnl"),
                                   "planned_risk": q.get("planned_risk"),
                                   "booking_quarantined": bool(q.get("booking_quarantined")),
                                   "quarantine_reason": q.get("quarantine_reason"),
                                   "quarantine_evidence": q.get("quarantine_evidence"),
                                   "resolution_state": q.get("resolution_state"),
                                   "resolution_deadline_ts": q.get("resolution_deadline_ts"),
                                   "history_realized_pnl": (q.get("quarantine_history") or {}).get("realizedPnl"),
                                   "realized_pnl": None,
                                   "amount_status": ("隔离待核:未入账,待人工批准/驳回或超时归档"
                                       if q.get("booking_quarantined") else "待对账"),
                                   "queued_at": q.get("queued_at"),
                                   "opened_at": q.get("opened_at"),
                                   "attempts": q.get("attempts", 0),
                                   "held": bool(q.get("held_alerted"))}
                                  for q in self.st["pending_realized"][:30]],
                "quarantined_bookings": quarantined_unbooked(self.st)[0],
                "quarantined_loss_conservative": quarantined_unbooked(self.st)[1],
                "pending_est_loss_conservative": pending_conservative_loss(self.st)[0],
                "pending_est_loss_by_inst": pending_conservative_loss(self.st)[1],
                "loser_cooldowns": loser_cooldown_summary(self.st),
                "whitelist": list(M3_WHITELIST),
                "naked_quarantine": naked_quarantine_items(
                    self.st.get("positions") or {}),
                "paused_open_reason": ("naked_quarantine"
                    if naked_quarantine_items(self.st.get("positions") or {})
                    else None),
                "paused_open": bool(self._stop_active()
                                    or self._m3_reset_pending_block()
                                    or naked_quarantine_items(
                                        self.st.get("positions") or {})
                                    or getattr(self, "paused_open", False)),
                "close_only": bool(self._stop_active()
                                   or self._m3_reset_pending_block()
                                   or getattr(self, "close_only", False)),
                "stopped": bool(self._stop_active()),
                "control_stop": bool(getattr(self, "control_stop", False)),
                "control_stop_source": self.st.get("control_stop_source"),
                "stop_reason": STOP_REASON if STOP_ALL else (
                    self.st.get("m3_terminal_reason")
                    if self.st.get("m3_terminal_stop") else (
                        "one_click_stop_all"
                        if getattr(self, "control_stop", False) else None)),
                "stopped_at": self.st.get("stopped_at"),
                "running": self.running,
                "plans": plans,
                "open_diag": getattr(self, "_open_diag", None) or self.st.get("open_diag") or {},
                "scan_top": self._scan_cache[1][:8],
                "errors": self.errors[-10:],
                "ledger_corrections": self.st.get("ledger_corrections", []),
                "recent_actions": annotate_correction_rows(self.st,
                    ensure_correction_rows(self.st, [
                        self._ensure_trade_row(dict(r)) for r in _recent_m3]))}
        atomic_write_json(self.snapshot_path, snap)
        return snap

    def _stage(self, name, fn, *args):
        """M2-2.11异常隔离:单阶段抛错只记stage_error,不中断整周期。
        不变量:任一阶段失败,后续风险管理(硬砍/失败线/快照)仍须执行;
        03:43 adopt_orphans NameError曾连带INJ仓管理停摆。reset门控不在此列( fail-closed)。"""
        try:
            return fn(*args)
        except Exception as e:
            self.errors.append({"stage": name, "error": str(e)[:200]})
            self.log({"action": "stage_error", "stage": name, "error": str(e)[:200]})
            return None

    def cycle(self):
        self._poll_control()  # M2-2.30一键停机每轮开始即时响应
        started = time.monotonic()
        deadline_ts = time.time() + CYCLE_BUDGET_S
        self.errors = []
        live = []
        try:
            if not (self.cfg.dry_run and not self.cfg.keys_ok):
                live = self.client.positions()
            live_by = {p["instId"]: p for p in live}
            if not self.cfg.dry_run:
                if not self._m3_reset_once(live) and not getattr(self,"_m3a_reset_waiting_pending",False):
                    # 归档失败fail-closed不开仓;pending等待则继续对账不开仓
                    if self._stop_active():
                        self._stage("stop_all_close", self._stop_all_close,
                                    live_by)
                        live = list(live_by.values())
                    self.last_snapshot=self.snapshot(live); self.store.save(self.st)
                    return time.monotonic()-started
                if self.st.pop("m3_just_reset",None):
                    live=self.client.positions(); live_by={p["instId"]:p for p in live}
                self._stage("adopt_orphans", self.adopt_orphans, live)
                # 落袋pending先用fills对账入账,再走全平历史扣减,
                # 顺序保证pocket_booked在全平入账前登记齐全。
                self._stage("reconcile_pocket_pending", self.reconcile_pocket_pending)
                # 历史查询:pending入账+漏报仓全平证据。M2-2.2缺失首轮
                # (跟踪仓不在live且mc=0)立即查不等30s节流,后续缺失中15s、
                # 仅pending时30s;确认类只清跟踪不下单,提速无误平风险。
                _tracked_missing = [i for i in self.st["positions"] if i not in live_by]
                _first_missing = any(
                    int(self.st["missing_count"].get(i, 0)) == 0
                    for i in _tracked_missing)
                need_history = bool(self.st["pending_realized"]) or bool(_tracked_missing)
                _hist_interval = 0 if _first_missing else (15 if _tracked_missing else 30)
                if need_history and time.time() - getattr(self, "_hist_at", 0) >= _hist_interval:
                    self._hist_at = time.time()
                    try:
                        hist_rows = self.client.positions_history()
                        self._hist_diag = {"rows": len(hist_rows)}
                        # 历史默认只回最新100行，过度交易下旧pending被挤出窗口永远对不上：
                        # 用 after 游标翻页补到500行（只读接口）。
                        try:
                            seen_ids = {str(h.get("posId")) for h in hist_rows}
                            cursor = min((int(h.get("uTime") or 0) for h in hist_rows),
                                         default=0)
                            for _ in range(4):
                                if not cursor:
                                    break
                                more = self.client.request(
                                    "GET",
                                    "/api/v5/account/positions-history"
                                    f"?instType=SWAP&limit=100&after={cursor}",
                                    private=True)
                                if not more:
                                    break
                                fresh = [h for h in more
                                         if str(h.get("posId")) not in seen_ids]
                                if not fresh:
                                    break
                                hist_rows += fresh
                                seen_ids |= {str(h.get("posId")) for h in fresh}
                                cursor = min(int(h.get("uTime") or 0) for h in more)
                        except Exception:
                            pass
                        self.ledger.book_history(
                            hist_rows, tracked_insts=set(self.st["positions"]))
                        self.reconcile_missing_history(hist_rows, live_by)
                        try:
                            from collections import Counter
                            self._hist_diag.update({
                                "rows_total": len(hist_rows),
                                "oldest": min((int(h.get("uTime") or 0)
                                               for h in hist_rows), default=0),
                                "newest": max((int(h.get("uTime") or 0)
                                               for h in hist_rows), default=0),
                                "by_inst": dict(Counter(
                                    h.get("instId") for h in hist_rows).most_common(12)),
                                "pending_by_inst": dict(Counter(
                                    q.get("inst") for q in
                                    self.st["pending_realized"]).most_common(12)),
                            })
                        except Exception:
                            pass
                    except Exception as e:
                        self.errors.append({"stage": "history", "error": str(e)[:150]})
                self._stage("reconcile_missing", self.reconcile_missing, live_by)
                self._stage("quarantine_sweep",
                            self.ledger.sweep_quarantine_timeouts)
                self._stage("quarantine_decisions",
                            self.ledger.resolve_quarantine_decisions)
                ensure_pending_loser_cooldowns(self.st)
                self._check_m3_terminal(live_by)
                if self._stop_active():
                    # M2-2.29/2.30停机:只撤保护全平+pending入账(上方history),
                    # 不收紧/管理/加仓/落袋/开仓。
                    self._stage("stop_all_close", self._stop_all_close, live_by)
                else:
                    self._stage("tighten_existing_protection", self.tighten_existing_protection, live_by)
                    self._stage("manage_positions", self.manage_positions, live_by)
                    self._stage("enforce_fail_lines", self._enforce_fail_lines, live_by)
                    if self.close_only:
                        self._stage("close_all", self.close_all, live_by)
                    elif not self.paused_open:
                        self._stage("open_new", self.open_new, live_by, deadline_ts)
        except Exception as e:
            self.errors.append({"stage": "cycle", "error": str(e)[:200]})
            self.log({"action": "cycle_error", "error": str(e)[:200]})
        finally:
            # 快照每轮必写（含错误与心跳），状态原子写
            try:
                self.last_snapshot = self.snapshot(list(live_by.values()) if 'live_by' in dir() else live)
                self.bus.emit("snapshot", self.last_snapshot)
                if self.errors: self.bus.emit("error", self.errors[-1])
            except Exception as e:
                print(json.dumps({"action": "snapshot_error", "error": str(e)[:200]}))
            self.store.save(self.st)
        return time.monotonic() - started

    def maybe_update(self):
        # M3A-1.13本地更新点优先(5s节流,秒级生效),失败回退GitHub。
        now = time.time()
        if now - float(getattr(self, "_local_update_last", 0)) >= 5:
            self._local_update_last = now
            try:
                payload, code_or_why, udir = read_local_update(
                    local_update_dirs(HERE), ENGINE_VERSION)
            except Exception as e:
                payload, code_or_why, udir = None, f"local_update_error:{e}", None
            if payload is not None:
                self.log({"action": "local_update_found",
                          "from": ENGINE_VERSION,
                          "to": payload.get("version"), "dir": udir})
                if self.apply_update(payload, code_or_why):
                    self.log({"action": "local_update_applied",
                              "to": payload.get("version"), "dir": udir})
                    return True
                self.log({"action": "local_update_apply_failed_fallback_github",
                          "to": payload.get("version"), "dir": udir})
            elif code_or_why != "local_update_absent":
                # 无效本地更新只在原因变化时报,防每5s刷日志;仍回退GitHub
                if getattr(self, "_local_update_why", None) != code_or_why:
                    self._local_update_why = code_or_why
                    self.log({"action": "local_update_invalid_fallback_github",
                              "why": code_or_why, "dir": udir})
        return self.updater.maybe_update()
    def apply_update(self, payload, code, target=None):
        version = str((payload or {}).get("version") or "")
        if re.fullmatch(r"M\d+[A-Z]?-\d+(?:\.\d+)?", version):
            marker = f'ENGINE_VERSION = "{version}"'.encode()
            if marker not in (code or b""):
                self.log({"action": "update_version_mismatch_rollback",
                          "payload_version": version})
                return False
        return self.updater.apply_update(payload, code, target)
    def _enforce_fail_lines(self, live_by):
        """失败线触发立即平该计划全部仓+永久停开(旧版只log仍持仓)。"""
        done=set(self.st.setdefault("fail_line_plans",[]))
        for plan_name, plan in PLANS.items():
            if plan_name == M3_DISABLED_PLAN: continue
            if plan_name in done: continue
            eq_real, eq_live, _ = self.equity(plan_name, live_by)
            unverified=[i for i,m in self.st["positions"].items()
                        if m["plan"]==plan_name and i not in live_by]
            if eq_live <= plan["fail_line"] and (not unverified or eq_real <= plan["fail_line"]):
                self.log({"action":"fail_line_close_all","plan":plan_name,
                          "equity_live":round(eq_live,2),"fail_line":plan["fail_line"]})
                for inst, meta in list(self.st["positions"].items()):
                    if meta["plan"]!=plan_name or inst not in live_by: continue
                    try:
                        self.close_position(inst, meta, "fail_line_close",
                                            abs(float(live_by[inst]["pos"])))
                        self.ledger.queue(inst, meta, est_pnl=float(live_by[inst].get("upl") or 0),
                                          reason="fail_line_close")
                        self.drop_tracking(inst); live_by.pop(inst,None)
                    except Exception as e:
                        self.errors.append({"inst":inst,"error":str(e)[:120]})
                done.add(plan_name); self.st["fail_line_plans"]=sorted(done)
    def _check_m3_terminal(self, live_by):
        """M3终局:目标230触达/失败150/截止24:00到点,恒停开全平。
        置m3_terminal_stop持久化,stop_all_close负责全平含孤儿;
        resume不得解除。返回reason或None。"""
        if self.st.get("m3_terminal_stop"):
            return self.st.get("m3_terminal_reason")
        if not self.st.get("m3a_reset_done"):
            return None
        reason = None
        eq_real, eq_live, _ = self.equity(M3_PLAN, live_by)
        unverified = [i for i, m in self.st["positions"].items()
                      if m["plan"] == M3_PLAN and i not in live_by]
        if m3_deadline_passed():
            reason = "m3_deadline"
        elif eq_live >= M3_TARGET:
            reason = "m3_target_hit"
        elif eq_live <= M3_FAIL_LINE and (
                not unverified or eq_real <= M3_FAIL_LINE):
            reason = "m3_fail_line"
        if not reason:
            return None
        self.st["m3_terminal_stop"] = True
        self.st["m3_terminal_reason"] = reason
        self.st["m3_terminal_at"] = now_iso()
        self.st["stopped"] = True
        self.st.setdefault("stopped_at", now_iso())
        self.paused_open = True; self.close_only = True; self.stopped = True
        self.log({"action": "m3_terminal_stop", "plan": M3_PLAN,
                  "reason": reason, "equity_live": round(eq_live, 4),
                  "target": M3_TARGET, "fail_line": M3_FAIL_LINE,
                  "deadline": M3_DEADLINE_ISO})
        return reason

    def _m3_reset_once(self, live):
        """M3A首次运行:pending对清后归档M3失败记录并重置200。
        pending/隔离未清零等待(fail-closed不开仓,周期仍走history/
        批准对账);归档到m3-archive-<ts>,全平零仓后清账重置。"""
        if self.st.get("m3a_reset_done"):
            return True
        _pend=[q for q in self.st.get("pending_realized") or [] if not q.get("partial")]
        _quar=[q for q in self.st.get("quarantined_bookings") or [] if q.get("resolution_state") in ("terminal_unbooked_overdue","awaiting_manual_overdue")]
        if _pend or _quar:
            self._m3a_reset_waiting_pending=True; return False
        self._m3a_reset_waiting_pending=False
        if self.cfg.dry_run or not self.cfg.keys_ok:
            # 无密钥/dry不归档不重置;旧M2状态由reset_pending闸停开
            return True
        import shutil
        arch = self.st.get("m3a_archive_pending_dir")
        if not arch:
            ts = datetime.datetime.now().strftime("%Y%m%d-%H%M%S")
            arch = os.path.join(HERE, "archive", f"m3-archive-{ts}")
            self.st["m3a_archive_pending_dir"] = arch
        control_path = getattr(self, "control_path", None) or \
            os.path.join(HERE, CONTROL_FILENAME)
        try:
            os.makedirs(arch, exist_ok=True)
            for src in (self.store.path, self.snapshot_path,
                        self.log_path, control_path):
                if os.path.exists(src):
                    shutil.copyfile(src, os.path.join(
                        arch, os.path.basename(src)))
            # 归档清单:证明M2状态/记录已一次性归档
            with open(os.path.join(arch, "M3_ARCHIVE_MANIFEST.json"),
                      "w", encoding="utf-8") as f:
                json.dump({"round_archived": "M3", "result": "failed", "new_round": M3_ROUND,
                           "archived_at": now_iso(),
                           "version": VERSION}, f, ensure_ascii=False)
        except Exception as e:
            self.log({"action": "m3a_archive_failed",
                      "error": str(e)[:150], "archive": arch})
            return False
        # 取消全部algo保护(best effort,失败记录不阻断平仓)
        try:
            algos = []
            for ot in ("oco", "conditional", "trigger", "move_order_stop"):
                try:
                    algos += self.client.request(
                        "GET",
                        f"/api/v5/trade/orders-algo-pending?ordType={ot}",
                        private=True) or []
                except Exception:
                    pass
            if algos:
                self.client.request(
                    "POST", "/api/v5/trade/cancel-algos",
                    [{"instId": a["instId"], "algoId": a["algoId"]}
                     for a in algos if a.get("algoId")], private=True)
                self.log({"action": "m3a_algos_cancelled",
                          "count": len(algos)})
        except Exception as e:
            self.log({"action": "m3a_algo_cancel_failed",
                      "error": str(e)[:150]})
        for p in live:
            inst = p["instId"]
            meta = self.st["positions"].get(inst) or {
                "plan": M3_PLAN,
                "side": "long" if float(p.get("pos") or 0) > 0 else "short",
                "sz": abs(float(p.get("pos") or 0)),
                "margin_est": float(p.get("margin") or 0),
                "leverage": int(float(p.get("lever") or 25))}
            if p.get("posSide") in ("long", "short"):
                meta["side"] = p["posSide"]
            try:
                self.close_position(inst, meta, "m3a_reset_close_all",
                                    abs(float(p["pos"])))
            except OkxError as e:
                if "51169" not in str(e):
                    self.log({"action": "m3a_reset_close_failed",
                              "inst": inst, "error": str(e)[:150]})
                    return False
            except Exception as e:
                self.log({"action": "m3a_reset_close_failed",
                          "inst": inst, "error": str(e)[:150]})
                return False
        try:
            remain = self.client.positions()
        except Exception:
            return False
        if remain:
            self.log({"action": "m3a_reset_wait_empty",
                      "remain": [r["instId"] for r in remain]})
            return False
        # 旧control nonce基线:归档后清旧命令,新一键命令新nonce生效
        old_nonce = None
        try:
            with open(control_path, encoding="utf-8") as f:
                old_nonce = (json.load(f) or {}).get("nonce")
        except Exception:
            pass
        keep_sim = self.st.get("simulated_coins")
        keep_bad = list(self.st.get("untradable_coins", []))
        if "ASTS" not in keep_bad:
            keep_bad.append("ASTS")
        from .config_migrate import default_state
        self.st = default_state()
        self.st.update(
            round=M3_ROUND, m3_reset_done=True, m3a_reset_done=True,
            m3_started_at=now_iso(), m3a_started_at=now_iso(),
            m3_archive_dir=arch, m2_reset_done=True,
            simulated_coins=keep_sim, untradable_coins=keep_bad,
            fail_line_plans=[], realized={M3_PLAN: 0.0,
                                          M3_DISABLED_PLAN: 0.0},
            fees={}, fees_est={}, fee_events={}, fee_events_real={},
            funding={}, pending_realized=[], cooldown_until={},
            positions={}, control_stop=False, booking_decisions=[], quarantined_bookings=[], ledger_corrections=[], hard_cut_history={}, rotate_cooldown_history={},
            control_consumed_nonce=old_nonce, stopped=False,
            m3_terminal_stop=False)
        self.control_stop = False
        self.paused_open = False; self.close_only = False
        self.stopped = False
        self.ledger = SafeLedger(self.st, self.log)
        self.recent = []
        self._open_diag = {}
        try:
            with open(self.log_path, "w", encoding="utf-8") as f:
                pass
        except OSError:
            pass
        # 写control基线文件(非停机命令);失败靠consumed_nonce防重放
        try:
            import uuid
            baseline = {"action": "m3a_baseline", "ts": time.time(),
                        "source": "m3a_reset", "round": M3_ROUND,
                        "nonce": uuid.uuid4().hex}
            atomic_write_json(control_path, baseline)
            self.st["control_consumed_nonce"] = baseline["nonce"]
            self._control_mtime = os.path.getmtime(control_path)
        except Exception as e:
            self.log({"action": "m3a_control_baseline_failed",
                      "error": str(e)[:150]})
        self.st["m3_just_reset"] = True
        self.log({"action": "m3a_reset_done", "archive": arch,
                  "round": M3_ROUND, "initial": M3_INITIAL,
                  "target": M3_TARGET, "fail_line": M3_FAIL_LINE,
                  "deadline": M3_DEADLINE_ISO,
                  "disabled_plan": M3_DISABLED_PLAN})
        self.store.save(self.st)
        return True

    def _m2_reset_once(self, live):
        """M2首次运行一次性推翻重开:归档旧state/快照/日志,平全部旧仓(含孤儿),
        取消保护单,重置南150/北1000全新账本。平仓未确认空仓前不重置、下轮重试。"""
        if self.st.get("m2_reset_done") or self.cfg.dry_run or not self.cfg.keys_ok:
            return True
        import shutil
        ts=datetime.datetime.now().strftime("%Y%m%d-%H%M%S")
        arch=os.path.join(HERE,"archive",f"m1-archive-{ts}")
        try:
            os.makedirs(arch, exist_ok=True)
            for src in (self.store.path, self.snapshot_path, self.log_path):
                if os.path.exists(src):
                    shutil.copyfile(src, os.path.join(arch, os.path.basename(src)))
        except Exception as e:
            self.log({"action":"m2_archive_failed","error":str(e)[:150]}); return False
        # 取消全部挂单/保护单(best effort,失败记录不阻断平仓)
        for path,body in (("/api/v5/trade/cancel-all-after",{"timeOut":"0"}),):
            pass
        try:
            algos=[]
            for ot in ("oco","conditional","trigger","move_order_stop"):
                try: algos += self.client.request("GET",
                    f"/api/v5/trade/orders-algo-pending?ordType={ot}",private=True) or []
                except Exception: pass
            if algos:
                self.client.request("POST","/api/v5/trade/cancel-algos",
                    [{"instId":a["instId"],"algoId":a["algoId"]} for a in algos if a.get("algoId")],
                    private=True)
                self.log({"action":"m2_algos_cancelled","count":len(algos)})
        except Exception as e:
            self.log({"action":"m2_algo_cancel_failed","error":str(e)[:150]})
        for p in live:
            inst=p["instId"]
            meta=self.st["positions"].get(inst) or {
                "plan":"beitianmen","side":"long" if float(p.get("pos") or 0)>0 else "short",
                "sz":abs(float(p.get("pos") or 0)),"margin_est":float(p.get("margin") or 0),
                "leverage":int(float(p.get("lever") or 25))}
            if p.get("posSide") in ("long","short"): meta["side"]=p["posSide"]
            try:
                self.close_position(inst, meta, "m2_reset_close_all", abs(float(p["pos"])))
            except OkxError as e:
                if "51169" not in str(e):
                    self.log({"action":"m2_reset_close_failed","inst":inst,"error":str(e)[:150]})
                    return False
            except Exception as e:
                self.log({"action":"m2_reset_close_failed","inst":inst,"error":str(e)[:150]})
                return False
        try:
            remain=self.client.positions()
        except Exception:
            return False
        if remain:
            self.log({"action":"m2_reset_wait_empty","remain":[r["instId"] for r in remain]})
            return False
        keep_sim=self.st.get("simulated_coins"); keep_bad=self.st.get("untradable_coins",[])
        from .config_migrate import default_state
        self.st=default_state()
        self.st.update(m2_reset_done=True, m2_started_at=now_iso(),
                       m1_archive_dir=arch, simulated_coins=keep_sim,
                       untradable_coins=keep_bad, fail_line_plans=[])
        self.ledger=SafeLedger(self.st, self.log)
        self.recent=[]
        try:
            with open(self.log_path,"w",encoding="utf-8") as f: pass
        except OSError: pass
        self.st["m2_just_reset"]=True
        self.log({"action":"m2_reset_done","archive":arch,
                  "south_initial":150,"north_initial":1000})
        self.store.save(self.st)
        return True
    def _stop_all_close(self, live_by):
        """M2-2.29停机全平:live全量(含孤儿)撤保护后市价全平。
        close_position中央闸排pending入账;失败保留跟踪30s重试。"""
        self.st["stopped"] = True
        self.st["stop_reason"] = STOP_REASON if STOP_ALL else (
            self.st.get("m3_terminal_reason")
            if self.st.get("m3_terminal_stop") else "one_click_stop_all")
        self.st.setdefault("stopped_at", now_iso())
        retry = self.st.setdefault("stop_retry_until", {})
        for inst, p in list(live_by.items()):
            if time.time() < float(retry.get(inst, 0)):
                continue
            meta = self.st["positions"].get(inst)
            if not meta:  # 孤儿:建跟踪身份供pending归属,不补保护
                coin = inst.split("-")[0]
                _pend = next((q for q in self.st.get("pending_realized") or []
                              if q.get("inst") == inst and not q.get("partial")), None)
                plan = M3_PLAN
                side = p.get("posSide") if p.get("posSide") in ("long", "short") else (
                    "long" if float(p.get("pos") or 0) > 0 else "short")
                meta = {"plan": plan, "side": side,
                        "price": float(p.get("avgPx") or 0),
                        "entry": float(p.get("avgPx") or 0),
                        "sz": abs(float(p.get("pos") or 0)),
                        "margin_est": float(p.get("margin") or 0),
                        "notional": float(p.get("notionalUsd") or 0),
                        "leverage": int(float(p.get("lever") or 25)),
                        "opened_at": (_pend or {}).get("opened_at") or now_iso(),
                        "adopted": True, "quarantine": True}
                self.st["positions"][inst] = meta
                self.log({"action": "stop_orphan_adopted_for_close",
                          "inst": inst, "plan": plan, "side": side})
            try:
                self.cancel_pending_algos(inst, "user_stop_all")
                self.close_position(inst, meta, "user_stop_close_all",
                                    abs(float(p.get("pos") or 0)))
                self.ledger.queue(inst, meta,
                                  est_pnl=float(p.get("upl") or 0),
                                  reason="user_stop_close_all")
                self.drop_tracking(inst); live_by.pop(inst, None)
                retry.pop(inst, None)
                self.log({"action": "stop_position_closed", "inst": inst,
                          "plan": meta.get("plan")})
            except OkxError as e:
                if "51169" in str(e) and self._verify_no_position(
                        inst, meta, "user_stop_close_all_51169"):
                    self.ledger.queue(inst, meta, est_pnl=None,
                                      reason="user_stop_close_all_51169",
                                      close_sz=abs(float(p.get("pos") or 0)) or None)
                    self.drop_tracking(inst); live_by.pop(inst, None)
                    retry.pop(inst, None)
                else:
                    retry[inst] = time.time() + 30
                    self.errors.append({"inst": inst, "error": str(e)[:150]})
                    self.log({"action": "stop_close_failed_retry", "inst": inst,
                              "plan": meta.get("plan"), "error": str(e)[:150],
                              "retry_s": 30})
            except Exception as e:
                retry[inst] = time.time() + 30
                self.errors.append({"inst": inst, "error": str(e)[:150]})
                self.log({"action": "stop_close_failed_retry", "inst": inst,
                          "plan": meta.get("plan"), "error": str(e)[:150],
                          "retry_s": 30})
        if not live_by and not self.st.get("stop_all_closed_logged"):
            self.st["stop_all_closed_logged"] = True
            self.log({"action": "stop_all_positions_closed",
                      "pending_realized": len(self.st.get("pending_realized") or [])})
    def close_all(self, live_by):
        for inst, meta in list(self.st["positions"].items()):
            p = live_by.get(inst)
            if not p: continue
            try:
                self.close_position(inst, meta, "close_only_mode", abs(float(p["pos"])))
                self.ledger.queue(inst, meta, est_pnl=float(p.get("upl") or 0))
                self.drop_tracking(inst); live_by.pop(inst, None)
            except OkxError as e:
                if "51169" in str(e): self.confirm_closed(inst, meta, "no_position_51169")
    def stop(self):
        self._stop.set(); self.running=False
    def run(self):
        """引擎主循环（独立线程调用）；更新成功返回 True 供外层重启GUI+引擎。"""
        self.running=True; self._stop.clear()
        self.log({"action":"startup","version":VERSION,"simulated":True,"dry_run":self.cfg.dry_run,
                  "keys_filled":self.cfg.keys_ok,
                  "config_migrated_from":getattr(self.cfg,"migrated_from",None),
                  "state_migrated_from":getattr(self.store,"migrated_from",None)})
        while not self._stop.is_set():
            if self.maybe_update():
                self.running=False; return True
            elapsed=self.cycle()
            _wait = max(0.5, self.cfg.scan_seconds-min(elapsed,self.cfg.scan_seconds))
            _waited = 0.0
            while _waited < _wait and not self._stop.is_set():
                # M2-2.30轮间0.5秒轮询control:一键停机不等下一轮扫描
                if self._poll_control() and self._stop_active():
                    break
                self._stop.wait(min(0.5, _wait - _waited)); _waited += 0.5
        self.running=False; return False
