from datetime import time as clock_time
import logging
import math
import threading

from apscheduler.schedulers.background import BackgroundScheduler
from db import get_conn, setup_tables
from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse
import pandas_ta as ta
import psycopg2
from strategy import (
    INDEX_CONFIG,
    fetch_5m_candles,
    fetch_option_5m_volume,
    get_live_ltp,
    get_nearest_expiry,
    get_option_chain,
    now_ist,
    start_market_websocket,
    subscribe_instruments,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logging.getLogger("apscheduler").setLevel(logging.ERROR)
logger = logging.getLogger(__name__)

app = FastAPI()
setup_tables()
start_market_websocket()

_last_entry_candle_ts = {}
_skipped_candle_ts = {}
_last_exit_time = {}
_breakout_hold_since = {}  # (symbol, opt_type) -> datetime (15s sustained check)
_option_key_map = {}
_fast_tick_counter = 0
_scan_counter = 0
_has_open_trades = True
_engine_lock = threading.Lock()


def _resolve_option_ltp(name, strike, opt_type, expiry):
  """प्रथम 0.5s WebSocket LTP तपासतो, नसल्यास Option Chain REST मधून घेतो."""
  inst_key = _option_key_map.get((name, strike, opt_type))
  if inst_key:
    ws_px = get_live_ltp(inst_key, max_age_sec=3.0)
    if ws_px is not None:
      return ws_px

  chain = get_option_chain(INDEX_CONFIG[name]["key"], expiry, max_cache_sec=2.0)
  for row in chain:
    if int(row["strike_price"]) == strike:
      node = (
          row["call_options"] if opt_type == "CE" else row["put_options"]
      )
      k = node.get("instrument_key")
      if k:
        _option_key_map[(name, strike, opt_type)] = k
        subscribe_instruments([k])
      ltp = node.get("market_data", {}).get("ltp")
      return float(ltp) if ltp is not None else None
  return None


def track_open_trades_fast():
  """दर 0.5 सेकंदांनी ओपन ट्रेड्सचे Breakeven Lock, Target, Trailing SL आणि Exit चेक करणे."""
  global _fast_tick_counter, _has_open_trades
  if not _has_open_trades:
    return

  now = now_ist()
  if not (clock_time(9, 15) <= now.time() <= clock_time(15, 30)):
    return

  if not _engine_lock.acquire(blocking=False):
    return

  try:
    _fast_tick_counter += 1
    with get_conn() as conn, conn.cursor() as cur:
      cur.execute("SELECT * FROM trade_signals WHERE status='OPEN'")
      open_trades = cur.fetchall()
      if not open_trades:
        _has_open_trades = False
        return

      for trade in open_trades:
        name = trade["symbol"]
        strike = int(trade["strike"])
        opt_type = trade["opt_type"]
        expiry = (
            trade["expiry"].strftime("%Y-%m-%d")
            if trade["expiry"]
            else get_nearest_expiry(INDEX_CONFIG[name]["key"])
        )

        ltp = _resolve_option_ltp(name, strike, opt_type, expiry)
        if ltp is None:
          continue

        cur_target = float(trade["target_ltp"])
        cur_sl = float(trade["sl_ltp"])
        entry_px = float(trade["entry_ltp"])
        trail_cnt = int(trade.get("trail_count") or 0)
        be_trigger = INDEX_CONFIG[name]["be_trigger"]

        # १. Target Hit -> SL ला Target वर लॉक करा आणि Target +25 वाढवा
        if ltp >= cur_target:
          new_sl = cur_target
          new_target = round(cur_target + 25.0, 2)
          new_trail = trail_cnt + 1
          cur.execute(
              """UPDATE trade_signals
                 SET sl_ltp=%s, target_ltp=%s, trail_count=%s
                 WHERE id=%s""",
              (new_sl, new_target, new_trail, trade["id"]),
          )
          logger.info(
              "TARGET HIT & TRAILED (#%d): %s %s %s | LTP:%.2f | Locked"
              " SL:%.2f | New Target:%.2f",
              new_trail,
              name,
              strike,
              opt_type,
              ltp,
              new_sl,
              new_target,
          )
          continue

        # २. 50% Breakeven Lock -> अर्धे टार्गेट मिळाल्यावर SL Entry Price वर आणा
        if cur_sl < entry_px and ltp >= (entry_px + be_trigger):
          cur_sl = entry_px
          cur.execute(
              "UPDATE trade_signals SET sl_ltp=%s WHERE id=%s",
              (cur_sl, trade["id"]),
          )
          logger.info(
              "BREAKEVEN LOCKED: %s %s %s | LTP:%.2f | SL moved to Entry:%.2f",
              name,
              strike,
              opt_type,
              ltp,
              cur_sl,
          )

        # ३. Stop-Loss किंवा 15:20 Time Exit
        exit_reason, exit_px = None, None
        if ltp <= cur_sl:
          exit_reason = "SL HIT"
          exit_px = ltp
        elif now.hour == 15 and now.minute >= 20:
          exit_reason = "TIME EXIT (15:20)"
          exit_px = ltp

        if exit_reason:
          gross = (exit_px - entry_px) * trade["qty"]
          net = round(gross - 55.0, 2)
          status = "SUCCESS" if net > 0 else "FAIL"
          cur.execute(
              """UPDATE trade_signals
                 SET status=%s, exit_ltp=%s, net_pnl=%s, closed_at=%s
                 WHERE id=%s""",
              (status, exit_px, net, now, trade["id"]),
          )
          _last_exit_time[name] = now
          logger.info(
              "%s (%s): %s %s %s | exit=%.2f | Net P&L=₹%.2f",
              exit_reason,
              status,
              name,
              strike,
              opt_type,
              exit_px,
              net,
          )
        elif _fast_tick_counter % 60 == 0:
          running_pnl = round((ltp - entry_px) * trade["qty"] - 55.0, 2)
          logger.info(
              "OPEN %s %s %s | Entry:%.2f | LTP:%.2f | SL:%.2f | Tgt:%.2f |"
              " RunP&L:₹%.2f",
              name,
              strike,
              opt_type,
              entry_px,
              ltp,
              cur_sl,
              cur_target,
              running_pnl,
          )
  except Exception:
    logger.exception("Error in 0.5s fast tracker")
  finally:
    _engine_lock.release()


def scan_for_new_signals():
  """दर 1 सेकंदाने WebSocket Live Price + 15s Sustained Breakout तपासणे."""
  global _scan_counter, _has_open_trades
  now = now_ist()
  if not (clock_time(9, 35) <= now.time() <= clock_time(14, 30)):
    return

  if not _engine_lock.acquire(blocking=False):
    return

  try:
    _scan_counter += 1
    for name, cfg in INDEX_CONFIG.items():
      try:
        # Guard 1: 15-Minute Cooldown
        last_exit = _last_exit_time.get(name)
        if last_exit and (now - last_exit).total_seconds() < 900:
          continue

        with get_conn() as conn, conn.cursor() as cur:
          # Guard 2: एका वेळी एका इंडेक्समध्ये १ पेक्षा जास्त ओपन ट्रेड नको
          cur.execute(
              "SELECT COUNT(*) AS cnt FROM trade_signals WHERE status='OPEN'"
              " AND symbol=%s",
              (name,),
          )
          if cur.fetchone()["cnt"] > 0:
            _has_open_trades = True
            continue

        expiry = get_nearest_expiry(cfg["key"])
        if not expiry:
          continue

        chain = get_option_chain(cfg["key"], expiry, max_cache_sec=3.0)
        if not chain:
          continue
        chain_map = {int(row["strike_price"]): row for row in chain}

        df = fetch_5m_candles(cfg["key"])
        if df is None or len(df) < 25:
          continue

        df["EMA20"] = ta.ema(df["close"], length=20)
        df["RSI"] = ta.rsi(df["close"], length=14)

        adx_df = ta.adx(df["high"], df["low"], df["close"], length=14)
        adx_col = [c for c in adx_df.columns if c.startswith("ADX_")][0]
        df["ADX"] = adx_df[adx_col]

        st_df = ta.supertrend(
            df["high"], df["low"], df["close"], length=10, multiplier=3
        )
        st_dir_col = [c for c in st_df.columns if c.startswith("SUPERTd_")][0]
        df["ST"] = st_df[st_dir_col]

        closed_candle = df.iloc[-2]
        live_candle = df.iloc[-1]
        active_candle_ts = df.index[-1]

        if _last_entry_candle_ts.get(name) == active_candle_ts:
          continue

        spot_closed = float(closed_candle["close"])
        spot_live = (
            get_live_ltp(cfg["key"], max_age_sec=3.0)
            or float(live_candle["close"])
        )

        atm = int(spot_live / cfg["step"] + 0.5) * cfg["step"]
        atm_row = chain_map.get(atm)
        if not atm_row:
          continue

        keys_to_sub = []
        for s in (atm - cfg["step"], atm, atm + cfg["step"]):
          r = chain_map.get(s)
          if r:
            ce_k = r.get("call_options", {}).get("instrument_key")
            pe_k = r.get("put_options", {}).get("instrument_key")
            if ce_k:
              _option_key_map[(name, s, "CE")] = ce_k
              keys_to_sub.append(ce_k)
            if pe_k:
              _option_key_map[(name, s, "PE")] = pe_k
              keys_to_sub.append(pe_k)
        subscribe_instruments(keys_to_sub)

        today_df = df[df.index.date == now.date()]
        orb_df = today_df.between_time("09:15", "09:29")
        if orb_df.empty:
          continue
        today_orb_high = float(orb_df["high"].max())
        today_orb_low = float(orb_df["low"].min())

        total_ce_oi = sum(
            float(
                r.get("call_options", {}).get("market_data", {}).get("oi") or 0
            )
            for r in chain
        )
        total_pe_oi = sum(
            float(
                r.get("put_options", {}).get("market_data", {}).get("oi") or 0
            )
            for r in chain
        )
        pcr = round(total_pe_oi / total_ce_oi, 2) if total_ce_oi > 0 else 1.0

        # Live candle che indicators (WebSocket LTP var real-time updated)
        ema20 = float(live_candle["EMA20"])
        rsi = float(live_candle["RSI"])
        adx = float(live_candle["ADX"])
        st_value = float(live_candle["ST"])
        if not all(
            math.isfinite(v) for v in (ema20, rsi, adx, st_value)
        ):
          continue
        st_dir = int(st_value)
        ema_dist = abs(spot_live - ema20)

        candidate_type, reason = None, ""

        # V4 Live Bullish Setup (WebSocket Spot + Trend Alignment)
        if (
            spot_live > today_orb_high
            and spot_live >= spot_closed
            and spot_live > ema20
            and ema_dist <= cfg["max_ema_dist"]
            and st_dir == 1
            and (55.0 <= rsi <= 68.0)
            and adx > 22.0
            and (0.85 <= pcr <= 1.35)
        ):
          candidate_type = "CE"
          reason = (
              f"V4-WS-Bullish | RSI:{rsi:.1f} | ADX:{adx:.1f} | PCR:{pcr:.2f}"
          )

        # V4 Live Bearish Setup (WebSocket Spot + Trend Alignment)
        elif (
            spot_live < today_orb_low
            and spot_live <= spot_closed
            and spot_live < ema20
            and ema_dist <= cfg["max_ema_dist"]
            and st_dir == -1
            and (35.0 <= rsi <= 45.0)
            and adx > 22.0
            and (0.75 <= pcr <= 1.15)
        ):
          candidate_type = "PE"
          reason = (
              f"V4-WS-Bearish | RSI:{rsi:.1f} | ADX:{adx:.1f} | PCR:{pcr:.2f}"
          )

        # 15-Second Sustained Breakout Guard (1s fake wick trap talnyasathi)
        opt_type = None
        if candidate_type:
          hold_key = (name, candidate_type)
          other_key = (name, "PE" if candidate_type == "CE" else "CE")
          _breakout_hold_since.pop(other_key, None)

          first_seen = _breakout_hold_since.get(hold_key)
          if first_seen is None:
            _breakout_hold_since[hold_key] = now
          elif (now - first_seen).total_seconds() >= 15.0:
            opt_type = candidate_type
        else:
          _breakout_hold_since.pop((name, "CE"), None)
          _breakout_hold_since.pop((name, "PE"), None)

        if opt_type:
          if _skipped_candle_ts.get(name) == active_candle_ts:
            continue

          node = (
              atm_row["call_options"]
              if opt_type == "CE"
              else atm_row["put_options"]
          )
          greeks = node.get("option_greeks") or {}
          market_data = node.get("market_data") or {}
          inst_key = node.get("instrument_key")
          delta_value = greeks.get("delta")

          ws_ltp = get_live_ltp(inst_key, max_age_sec=3.0) if inst_key else None
          ltp_value = ws_ltp if ws_ltp is not None else market_data.get("ltp")

          if delta_value is None or ltp_value is None:
            continue

          delta = abs(float(delta_value))
          entry_ltp = float(ltp_value)

          if (
              not math.isfinite(delta)
              or not math.isfinite(entry_ltp)
              or delta < 0.45
              or delta > 1.0
              or entry_ltp < 50
          ):
            continue

          # Volume Spike Filter (>= 1.10x of last 5 candles avg)
          closed_vol, avg_vol = fetch_option_5m_volume(inst_key)
          if closed_vol is None or avg_vol is None or avg_vol <= 0:
            _skipped_candle_ts[name] = active_candle_ts
            logger.info(
                "SKIPPED %s %s %s: Volume data unavailable",
                name,
                atm,
                opt_type,
            )
            continue

          vol_ratio = round(closed_vol / avg_vol, 2)
          if vol_ratio < 1.10:
            _skipped_candle_ts[name] = active_candle_ts
            logger.info(
                "SKIPPED %s %s %s: Low Volume Spike (Ratio=%.2fx < 1.10x)",
                name,
                atm,
                opt_type,
                vol_ratio,
            )
            continue
          reason += f" | Vol:{vol_ratio}x"

          lot_qty = int(
              atm_row.get("lot_size")
              or node.get("lot_size")
              or cfg["default_qty"]
          )
          target_ltp = round(entry_ltp + cfg["tgt"], 2)
          sl_ltp = round(entry_ltp - cfg["sl"], 2)

          with get_conn() as conn, conn.cursor() as cur:
            cur.execute(
                """INSERT INTO trade_signals
                   (created_at, symbol, strike, opt_type, expiry, entry_ltp,
                    target_ltp, sl_ltp, qty, trail_count, reason)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,0,%s)""",
                (
                    now,
                    name,
                    atm,
                    opt_type,
                    expiry,
                    entry_ltp,
                    target_ltp,
                    sl_ltp,
                    lot_qty,
                    reason,
                ),
            )
          _has_open_trades = True
          _last_entry_candle_ts[name] = active_candle_ts
          _breakout_hold_since.clear()
          if inst_key:
            _option_key_map[(name, atm, opt_type)] = inst_key
            subscribe_instruments([inst_key])

          logger.info(
              "ENTRY FOUND: %s (%s) %s %s | Entry=%.2f | Target=%.2f | SL=%.2f"
              " | Qty=%s | %s",
              name,
              expiry,
              atm,
              opt_type,
              entry_ltp,
              target_ltp,
              sl_ltp,
              lot_qty,
              reason,
          )
        elif _scan_counter % 60 == 0:
          logger.info(
              "No entry for %s | Spot:%.1f (ORB:%.1f-%.1f) | EMA20:%.1f |"
              " ST:%d | RSI:%.1f | ADX:%.1f | PCR:%.2f",
              name,
              spot_live,
              today_orb_low,
              today_orb_high,
              ema20,
              st_dir,
              rsi,
              adx,
              pcr,
          )
      except Exception:
        logger.exception("Error evaluating %s", name)
  finally:
    _engine_lock.release()


scheduler = BackgroundScheduler()
# 1. दर 0.5 सेकंदांनी WebSocket LTP वरून Breakeven / Target / SL ट्रॅक करणे
scheduler.add_job(
    track_open_trades_fast,
    "interval",
    seconds=0.5,
    max_instances=1,
    coalesce=True,
)
# 2. दर 1 सेकंदाने WebSocket Live Breakout (15s sustained) स्कॅन करणे
scheduler.add_job(
    scan_for_new_signals,
    "interval",
    seconds=1,
    max_instances=1,
    coalesce=True,
)
scheduler.start()
logger.info(
    "Final V4 WebSocket Strategy Engine started (1s WS Entry + 0.5s Exit)"
)


@app.get("/health")
def health_check():
  database_healthy = True
  try:
    with get_conn() as conn, conn.cursor() as cur:
      cur.execute("SELECT 1")
      database_healthy = cur.fetchone() is not None
  except psycopg2.Error:
    logger.exception("Health check failed: database unavailable")
    database_healthy = False

  checks = {
      "scheduler": scheduler.running,
      "database": database_healthy,
      "nifty_ws_live": get_live_ltp(INDEX_CONFIG["NIFTY"]["key"]) is not None,
  }
  healthy = checks["scheduler"] and checks["database"]
  return JSONResponse(
      status_code=200 if healthy else 503,
      content={
          "status": "ok" if healthy else "unhealthy",
          "checks": checks,
      },
  )


@app.get("/", response_class=HTMLResponse)
def report_ui():
  today_date = now_ist().date()
  with get_conn() as conn, conn.cursor() as cur:
    cur.execute(
        "SELECT * FROM trade_signals WHERE DATE(created_at) = %s ORDER BY id"
        " DESC",
        (today_date,),
    )
    rows = cur.fetchall()

  ok = sum(1 for r in rows if r["status"] == "SUCCESS")
  fail = sum(1 for r in rows if r["status"] == "FAIL")
  pnl = sum(float(r["net_pnl"]) for r in rows)
  acc = round((ok / (ok + fail)) * 100, 1) if (ok + fail) else 0

  tr_html = ""
  for r in rows:
    bg = (
        "#d4edda"
        if r["status"] == "SUCCESS"
        else ("#f8d7da" if r["status"] == "FAIL" else "#fff3cd")
    )
    fg = (
        "#155724"
        if r["status"] == "SUCCESS"
        else ("#721c24" if r["status"] == "FAIL" else "#856404")
    )
    exp_str = r["expiry"].strftime("%d-%b").upper() if r["expiry"] else ""
    trail_badge = (
        f" (T+{r['trail_count']})" if (r.get("trail_count") or 0) > 0 else ""
    )
    tr_html += f"""
        <tr style="background:{bg}; color:{fg}; font-weight:600;">
            <td>{r['created_at'].strftime('%H:%M:%S')}</td>
            <td>{r['symbol']} {exp_str} {r['strike']} {r['opt_type']}{trail_badge}</td>
            <td>₹{r['entry_ltp']}</td>
            <td>₹{r['target_ltp']}</td>
            <td>₹{r['sl_ltp']}</td>
            <td>{r['exit_ltp'] or '-'}</td>
            <td>{r['status']}</td>
            <td>₹{r['net_pnl']}</td>
            <td style="font-size:12px;">{r['reason']}</td>
        </tr>"""

  return f"""
    <html><head><title>Final V4 Paper Trade Report</title>
    <meta http-equiv="refresh" content="5">
    <style>
        body {{ font-family: sans-serif; margin: 24px; background: #f0f2f5; }}
        .grid {{ display: flex; gap: 16px; margin-bottom: 20px; }}
        .box {{ background: #fff; padding: 16px; border-radius: 8px; flex: 1; text-align: center; box-shadow: 0 1px 4px rgba(0,0,0,0.1); }}
        table {{ width: 100%; border-collapse: collapse; background: #fff; }}
        th, td {{ padding: 10px; border: 1px solid #ddd; text-align: center; }}
        th {{ background: #1e293b; color: #fff; }}
    </style></head><body>
    <h2>⚡ Intraday Paper Trading Report — Final V4 (1s WS Entry + 0.5s Tracker)</h2>
    <div class="grid">
        <div class="box"><div>Total Calls</div><h2>{len(rows)}</h2></div>
        <div class="box" style="color:#155724;"><div>Success (Green)</div><h2>{ok}</h2></div>
        <div class="box" style="color:#721c24;"><div>Fail (Red)</div><h2>{fail}</h2></div>
        <div class="box"><div>Accuracy</div><h2>{acc}%</h2></div>
        <div class="box"><div>Net P&L</div><h2>₹{pnl:.2f}</h2></div>
    </div>
    <table>
        <tr><th>Time (IST)</th><th>Contract & Expiry</th><th>Entry</th><th>Target</th><th>SL</th><th>Exit</th><th>Status</th><th>Net P&L</th><th>V4 Analysis Logic</th></tr>
        {tr_html}
    </table></body></html>"""
