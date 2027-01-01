from datetime import date as calendar_date
from datetime import time as clock_time
from datetime import timedelta
import logging
import math
import threading
import time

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
from signal_rules import (
    higher_timeframe_trend_allows,
    premium_risk_points,
    setup_c_option_type,
    setup_d_option_type,
    setup_e_pdh_pdl_retest_option_type,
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
_volume_retry_state = {}
_last_exit_time = {}
_option_key_map = {}
_fast_tick_counter = 0
_scan_counter = {name: 0 for name in INDEX_CONFIG}
_has_open_trades = True
_engine_lock = threading.Lock()
_open_trade_state_lock = threading.Lock()
_symbol_locks = {name: threading.Lock() for name in INDEX_CONFIG}
_spot_reversal_cache = {}
_volume_retry_interval_sec = 10.0
_volume_max_wait_sec = 120.0

def _resolve_option_ltp(name, strike, opt_type, expiry):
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

def _spot_trend_reversal(name, opt_type):
  cached = _spot_reversal_cache.get(name)
  now_epoch = time.monotonic()
  if cached and now_epoch - cached["checked_at"] < 4.0:
    return cached["exit"]

  df = fetch_5m_candles(INDEX_CONFIG[name]["key"])
  if df is None or len(df) < 25:
    return False

  ema20 = ta.ema(df["close"], length=20)
  st_df = ta.supertrend(
      df["high"], df["low"], df["close"], length=7, multiplier=2
  )
  st_dir_col = [
      column for column in st_df.columns if column.startswith("SUPERTd_")
  ][0]
  closed_close = float(df["close"].iloc[-2])
  closed_ema20 = float(ema20.iloc[-2])
  closed_st = float(st_df[st_dir_col].iloc[-2])
  if not all(
      math.isfinite(value)
      for value in (closed_close, closed_ema20, closed_st)
  ):
    return False

  should_exit = (
      closed_close < closed_ema20 and int(closed_st) == -1
      if opt_type == "CE"
      else closed_close > closed_ema20 and int(closed_st) == 1
  )
  _spot_reversal_cache[name] = {
      "checked_at": now_epoch,
      "exit": should_exit,
  }
  return should_exit

def track_open_trades_fast():
  """दर 0.5 सेकंदांनी WebSocket LTP वरून Breakeven Lock, Target, Trailing SL आणि Exit चेक करणे."""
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
      with _open_trade_state_lock:
        cur.execute("SELECT * FROM trade_signals WHERE status='OPEN'")
        open_trades = cur.fetchall()
        _has_open_trades = bool(open_trades)
      if not open_trades:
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

        spot_reversal = _spot_trend_reversal(name, opt_type)
        cur_target = float(trade["target_ltp"])
        cur_sl = float(trade["sl_ltp"])
        entry_px = float(trade["entry_ltp"])
        trail_cnt = int(trade.get("trail_count") or 0)
        initial_reward = max(10.0, cur_target - entry_px)

        # १. Target Hit -> SL ला Target वर लॉक करा आणि Target पुढे सरकवा
        if ltp >= cur_target and not spot_reversal:
          step_up = round(max(15.0, entry_px * 0.15), 2)
          new_sl = cur_target
          new_target = round(cur_target + step_up, 2)
          new_trail = trail_cnt + 1
          cur.execute(
              """UPDATE trade_signals
                 SET sl_ltp=%s, target_ltp=%s, trail_count=%s
                 WHERE id=%s""",
              (new_sl, new_target, new_trail, trade["id"]),
          )
          logger.info(
              "TARGET HIT & TRAILED (#%d): %s | %s %s %s | LTP:%.2f |"
              " Locked SL:%.2f | New Target:%.2f",
              new_trail,
              trade.get("setup_tag") or "Legacy",
              name,
              strike,
              opt_type,
              ltp,
              new_sl,
              new_target,
          )
          continue

        # २. 50% Breakeven Lock -> अर्धे टार्गेट मिळाल्यावर SL entry + costs वर आणा
        if (
            not spot_reversal
            and cur_sl < entry_px
            and ltp >= (entry_px + (initial_reward * 0.5))
        ):
          cur_sl = round(entry_px + 2.50, 2)
          cur.execute(
              "UPDATE trade_signals SET sl_ltp=%s WHERE id=%s",
              (cur_sl, trade["id"]),
          )
          logger.info(
              "BREAKEVEN LOCKED: %s | %s %s %s | LTP:%.2f |"
              " SL moved to Entry + ₹2.50:%.2f",
              trade.get("setup_tag") or "Legacy",
              name,
              strike,
              opt_type,
              ltp,
              cur_sl,
          )

        # ३. Stop-Loss किंवा 15:20 Time Exit
        exit_reason, exit_px = None, None
        if spot_reversal:
          exit_reason = "SPOT TREND REVERSAL"
          exit_px = ltp
        elif ltp <= cur_sl:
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
              "%s (%s): %s | %s %s %s | exit=%.2f | Net P&L=₹%.2f",
              exit_reason,
              status,
              trade.get("setup_tag") or "Legacy",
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

def scan_for_new_signals(symbol: str | None = None):
  """दर 2 सेकंदांनी प्रत्येक index साठी स्वतंत्रपणे signals तपासणे."""
  global _has_open_trades
  now = now_ist()
  if not (clock_time(9, 30) <= now.time() <= clock_time(14, 45)):
    return

  if symbol is None:
    for index_name in INDEX_CONFIG:
      scan_for_new_signals(index_name)
    return

  symbol_lock = _symbol_locks.get(symbol)
  if symbol_lock is None:
    raise ValueError(f"Unsupported index symbol: {symbol}")
  if not symbol_lock.acquire(blocking=False):
    return

  try:
    _scan_counter[symbol] += 1
    for name, cfg in INDEX_CONFIG.items():
      if name != symbol:
        continue
      try:
        last_exit = _last_exit_time.get(name)
        if last_exit and (now - last_exit).total_seconds() < 300:
          continue

        with get_conn() as conn, conn.cursor() as cur:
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

        candles_15m = df.attrs.get("candles_15m")
        if candles_15m is None or len(candles_15m) < 20:
          continue
        ema20_15m_series = ta.ema(candles_15m["close"], length=20)

        df["EMA9"] = ta.ema(df["close"], length=9)
        df["EMA20"] = ta.ema(df["close"], length=20)
        df["ATR14"] = ta.atr(
            df["high"], df["low"], df["close"], length=14
        )
        df["RSI"] = ta.rsi(df["close"], length=14)

        adx_df = ta.adx(df["high"], df["low"], df["close"], length=14)
        adx_col = [c for c in adx_df.columns if c.startswith("ADX_")][0]
        df["ADX"] = adx_df[adx_col]

        st_df = ta.supertrend(
            df["high"], df["low"], df["close"], length=7, multiplier=2
        )
        st_dir_col = [c for c in st_df.columns if c.startswith("SUPERTd_")][0]
        df["ST"] = st_df[st_dir_col]

        prev_candle = df.iloc[-3]
        closed_candle = df.iloc[-2]
        live_candle = df.iloc[-1]
        closed_ts = df.index[-2]

        latest_closed_15m = (
            (closed_ts + timedelta(minutes=5)).floor("15min")
            - timedelta(minutes=15)
        )
        htf_ema_values = ema20_15m_series.loc[:latest_closed_15m].dropna()
        if htf_ema_values.empty:
          continue
        ema20_15m = float(htf_ema_values.iloc[-1])
        if not math.isfinite(ema20_15m):
          continue

        if _last_entry_candle_ts.get(name) == closed_ts:
          continue

        c_open = float(closed_candle["open"])
        c_high = float(closed_candle["high"])
        c_low = float(closed_candle["low"])
        c_close = float(closed_candle["close"])
        candle_range = c_high - c_low
        body_ratio = (
            abs(c_close - c_open) / candle_range if candle_range > 0 else 0.0
        )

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
        pdh = df.attrs.get("previous_day_high")
        pdl = df.attrs.get("previous_day_low")
        closed_today = today_df.loc[:closed_ts]
        total_session_volume = float(closed_today["vol"].sum())
        vwap = (
            float(
                (
                    (
                        (
                            closed_today["high"]
                            + closed_today["low"]
                            + closed_today["close"]
                        )
                        / 3
                    )
                    * closed_today["vol"]
                ).sum()
                / total_session_volume
            )
            if total_session_volume > 0
            else float("nan")
        )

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
        if (
            not math.isfinite(total_ce_oi)
            or not math.isfinite(total_pe_oi)
            or total_ce_oi <= 0
        ):
          logger.info(
              "SKIPPED %s %s: PCR unavailable from option-chain OI",
              name,
              closed_ts,
          )
          continue
        pcr = round(total_pe_oi / total_ce_oi, 2)

        ema9 = float(closed_candle["EMA9"])
        ema20 = float(closed_candle["EMA20"])
        prev_ema9 = float(prev_candle["EMA9"])
        prev_ema20 = float(prev_candle["EMA20"])
        rsi = float(closed_candle["RSI"])
        adx = float(closed_candle["ADX"])
        atr14 = float(closed_candle["ATR14"])
        st_value = float(closed_candle["ST"])

        if not all(
            math.isfinite(v)
            for v in (
                ema9,
                ema20,
                prev_ema9,
                prev_ema20,
                rsi,
                adx,
                atr14,
                st_value,
            )
        ):
          continue
        st_dir = int(st_value)
        ema_dist = abs(c_close - ema20)

        opt_type, setup_tag = None, ""

        # --- SETUP A: ORB 5m-Closed Breakout ---
        bull_orb = (
            c_close > today_orb_high
            and abs(c_close - today_orb_high) <= cfg["max_orb_distance"]
            and c_close > c_open
            and body_ratio >= 0.45
            and spot_live >= c_close
            and c_close > ema20
            and ema_dist <= cfg["max_ema_dist"]
            and st_dir == 1
            and (53.0 <= rsi <= 72.0)
            and adx > 20.0
            and (0.80 <= pcr <= 1.40)
        )
        bear_orb = (
            c_close < today_orb_low
            and abs(c_close - today_orb_low) <= cfg["max_orb_distance"]
            and c_close < c_open
            and body_ratio >= 0.45
            and spot_live <= c_close
            and c_close < ema20
            and ema_dist <= cfg["max_ema_dist"]
            and st_dir == -1
            and (28.0 <= rsi <= 47.0)
            and adx > 20.0
            and (0.65 <= pcr <= 1.15)
        )

        # --- SETUP B: EMA 9/20 Crossover + Strong Candle Momentum ---
        bull_ema_cross = (
            prev_ema9 <= prev_ema20
            and ema9 > ema20
            and c_close > ema9
            and c_close > c_open
            and body_ratio >= 0.55
            and spot_live >= c_close
            and st_dir == 1
            and (54.0 <= rsi <= 68.0)
            and adx > 21.0
            and (0.85 <= pcr <= 1.35)
        )
        bear_ema_cross = (
            prev_ema9 >= prev_ema20
            and ema9 < ema20
            and c_close < ema9
            and c_close < c_open
            and body_ratio >= 0.55
            and spot_live <= c_close
            and st_dir == -1
            and (32.0 <= rsi <= 46.0)
            and adx > 21.0
            and (0.70 <= pcr <= 1.15)
        )
        pdh_pdl_retest = setup_e_pdh_pdl_retest_option_type(
            c_open=c_open,
            c_high=c_high,
            c_low=c_low,
            c_close=c_close,
            pdh=pdh,
            pdl=pdl,
            adx=adx,
            st_dir=st_dir,
        )

        if bull_orb:
          opt_type, setup_tag = "CE", "V6-ORB-Bull"
        elif bear_orb:
          opt_type, setup_tag = "PE", "V6-ORB-Bear"
        elif pdh_pdl_retest == "CE":
          opt_type, setup_tag = "CE", "V7-PDH-Retest-Bull"
        elif pdh_pdl_retest == "PE":
          opt_type, setup_tag = "PE", "V7-PDL-Retest-Bear"
        elif bull_ema_cross:
          opt_type, setup_tag = "CE", "V6-EMA-Cross-Bull"
        elif bear_ema_cross:
          opt_type, setup_tag = "PE", "V6-EMA-Cross-Bear"

        if opt_type is None:
          setup_c_type = setup_c_option_type(
              c_open=c_open,
              c_high=c_high,
              c_low=c_low,
              c_close=c_close,
              spot_live=spot_live,
              ema9=ema9,
              ema20=ema20,
              rsi=rsi,
              adx=adx,
              pcr=pcr,
              st_dir=st_dir,
              body_ratio=body_ratio,
          )
          if setup_c_type:
            opt_type = setup_c_type
            setup_tag = (
                "V6-SetupC-EMA9-Pullback-Bull"
                if opt_type == "CE"
                else "V6-SetupC-EMA9-Pullback-Bear"
            )

        if opt_type is None:
          setup_d_type = setup_d_option_type(
              c_open=c_open,
              c_high=c_high,
              c_low=c_low,
              c_close=c_close,
              spot_live=spot_live,
              ema20=ema20,
              vwap=vwap,
              adx=adx,
              st_dir=st_dir,
          )
          if setup_d_type:
            opt_type = setup_d_type
            setup_tag = (
                "V7-SetupD-EMA20-Bounce-Bull"
                if opt_type == "CE"
                else "V7-SetupD-EMA20-Bounce-Bear"
            )

        if opt_type and not higher_timeframe_trend_allows(
            opt_type, spot_live, ema20_15m
        ):
          opt_type, setup_tag = None, ""

        if opt_type:
          if _skipped_candle_ts.get(name) == closed_ts:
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
              or atr14 <= 0
          ):
            continue

          # Volume Spike Filter (>= 1.15x of last 5 candles avg)
          retry_state = _volume_retry_state.get(name)
          now_monotonic = time.monotonic()
          if retry_state and retry_state["candle_ts"] == closed_ts:
            elapsed = now_monotonic - retry_state["first_attempt"]
            if elapsed >= _volume_max_wait_sec:
              _volume_retry_state.pop(name, None)
              _skipped_candle_ts[name] = closed_ts
              logger.warning(
                  "SKIPPED %s %s %s (%s): Volume data unavailable after "
                  "%.0fs of retries",
                  name,
                  atm,
                  opt_type,
                  setup_tag,
                  _volume_max_wait_sec,
              )
              continue
            if (
                now_monotonic - retry_state["last_attempt"]
                < _volume_retry_interval_sec
            ):
              continue
          else:
            retry_state = None

          closed_vol, avg_vol = fetch_option_5m_volume(inst_key)
          if (
              closed_vol is None
              or avg_vol is None
              or not math.isfinite(closed_vol)
              or not math.isfinite(avg_vol)
              or avg_vol <= 0
          ):
            if retry_state is None:
              retry_state = {
                  "candle_ts": closed_ts,
                  "first_attempt": now_monotonic,
              }
              _volume_retry_state[name] = retry_state
            retry_state["last_attempt"] = now_monotonic
            logger.warning(
                "Volume data unavailable for %s %s %s (%s); retrying for "
                "up to %.0fs",
                name,
                atm,
                opt_type,
                setup_tag,
                _volume_max_wait_sec,
            )
            continue

          _volume_retry_state.pop(name, None)
          vol_ratio = round(closed_vol / avg_vol, 2)
          if vol_ratio < 1.15:
            _skipped_candle_ts[name] = closed_ts
            logger.info(
                "SKIPPED %s %s %s (%s): Low Volume Spike (Ratio=%.2fx <"
                " 1.15x)",
                name,
                atm,
                opt_type,
                setup_tag,
                vol_ratio,
            )
            continue
          vol_str = f" | Vol:{vol_ratio}x"

          reason = (
              f"{setup_tag} | RSI:{rsi:.1f} | ADX:{adx:.1f} |"
              f" PCR:{pcr:.2f} | EMA9:{ema9:.2f} | EMA20:{ema20:.2f} |"
              f" Body:{body_ratio:.2f} | Candle:{closed_ts} |"
              f" OHLC:{c_open:.2f}/{c_high:.2f}/{c_low:.2f}/{c_close:.2f}"
              f"{vol_str}"
          )

          sl_pts, tgt_pts = premium_risk_points(atr14, delta, entry_ltp)

          lot_qty = int(
              atm_row.get("lot_size")
              or node.get("lot_size")
              or cfg["default_qty"]
          )
          target_ltp = round(entry_ltp + tgt_pts, 2)
          sl_ltp = round(entry_ltp - sl_pts, 2)

          with _open_trade_state_lock:
            with get_conn() as conn, conn.cursor() as cur:
              cur.execute(
                  """INSERT INTO trade_signals
                     (created_at, symbol, strike, opt_type, expiry, entry_ltp,
                      target_ltp, sl_ltp, qty, trail_count, setup_tag, reason)
                     VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,0,%s,%s)""",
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
                      setup_tag,
                      reason,
                  ),
              )
            _has_open_trades = True
          _last_entry_candle_ts[name] = closed_ts
          if inst_key:
            _option_key_map[(name, atm, opt_type)] = inst_key
            subscribe_instruments([inst_key])

          logger.info(
              "ENTRY FOUND: %s (%s) %s %s | Entry=%.2f | Target=%.2f (+%.1f)"
              " | SL=%.2f (-%.1f) | Qty=%s | %s",
              name,
              expiry,
              atm,
              opt_type,
              entry_ltp,
              target_ltp,
              tgt_pts,
              sl_ltp,
              sl_pts,
              lot_qty,
              reason,
          )
        elif _scan_counter[name] % 30 == 0:
          logger.info(
              "No entry for %s | Spot:%.1f (5mClose:%.1f, ORB:%.1f-%.1f) |"
              " EMA9/20:%.1f/%.1f | ST:%d | RSI:%.1f | ADX:%.1f | PCR:%.2f",
              name,
              spot_live,
              c_close,
              today_orb_low,
              today_orb_high,
              ema9,
              ema20,
              st_dir,
              rsi,
              adx,
              pcr,
          )
      except Exception:
        logger.exception("Error evaluating %s", name)
  finally:
    symbol_lock.release()

scheduler = BackgroundScheduler()
scheduler.add_job(
    track_open_trades_fast,
    "interval",
    seconds=0.5,
    max_instances=1,
    coalesce=True,
)
for index_name in INDEX_CONFIG:
  scheduler.add_job(
      scan_for_new_signals,
      "interval",
      seconds=2,
      args=[index_name],
      id=f"scan_{index_name}",
      max_instances=1,
      coalesce=True,
  )
scheduler.start()
logger.info("V7 Four-Setup WebSocket Engine started")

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
def report_ui(report_date: calendar_date | None = None):
  today_date = now_ist().date()
  selected_date = report_date or today_date
  with get_conn() as conn, conn.cursor() as cur:
    cur.execute(
        "SELECT * FROM trade_signals WHERE DATE(created_at) = %s ORDER BY id"
        " DESC",
        (selected_date,),
    )
    rows = cur.fetchall()

  ok = sum(1 for r in rows if r["status"] == "SUCCESS")
  fail = sum(1 for r in rows if r["status"] == "FAIL")
  pnl = sum(float(r["net_pnl"]) for r in rows)
  acc = round((ok / (ok + fail)) * 100, 1) if (ok + fail) else 0

  setup_stats = {}
  for row in rows:
    tag = row.get("setup_tag") or (
        (row.get("reason") or "Legacy").split(" | ", 1)[0]
    )
    stats = setup_stats.setdefault(
        tag, {"calls": 0, "wins": 0, "losses": 0, "pnl": 0.0}
    )
    stats["calls"] += 1
    stats["wins"] += row["status"] == "SUCCESS"
    stats["losses"] += row["status"] == "FAIL"
    stats["pnl"] += float(row["net_pnl"])

  setup_rows = ""
  for tag, stats in sorted(setup_stats.items()):
    closed = stats["wins"] + stats["losses"]
    setup_accuracy = (
        round((stats["wins"] / closed) * 100, 1) if closed else 0
    )
    setup_rows += f"""
        <tr>
            <td>{tag}</td><td>{stats['calls']}</td>
            <td>{stats['wins']}</td><td>{stats['losses']}</td>
            <td>{setup_accuracy}%</td><td>₹{stats['pnl']:.2f}</td>
        </tr>"""
  if not setup_rows:
    setup_rows = (
        f'<tr><td colspan="6">No calls recorded for '
        f'{selected_date.strftime("%d %b %Y")}.</td></tr>'
    )

  tr_html = ""
  has_open_trades = any(r["status"] == "OPEN" for r in rows)
  refresh_meta = (
      '<meta http-equiv="refresh" content="10">' if has_open_trades else ""
  )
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
    setup_tag = r.get("setup_tag") or (
        (r.get("reason") or "Legacy").split(" | ", 1)[0]
    )
    live_option_ltp = None
    if r["status"] == "OPEN":
      option_key = _option_key_map.get(
          (r["symbol"], int(r["strike"]), r["opt_type"])
      )
      if option_key:
        live_option_ltp = get_live_ltp(option_key, max_age_sec=5.0)
    live_option_ltp_display = (
        f"₹{live_option_ltp:.2f}"
        if live_option_ltp is not None
        else ("Unavailable" if r["status"] == "OPEN" else "—")
    )
    tr_html += f"""
        <tr style="background:{bg}; color:{fg}; font-weight:600;">
            <td>{r['created_at'].strftime('%H:%M:%S')}</td>
            <td>{r['symbol']} {exp_str} {r['strike']} {r['opt_type']}{trail_badge}</td>
            <td>{setup_tag}</td>
            <td>₹{r['entry_ltp']}</td>
            <td>{live_option_ltp_display}</td>
            <td>₹{r['target_ltp']}</td>
            <td>₹{r['sl_ltp']}</td>
            <td>{r['exit_ltp'] or '-'}</td>
            <td>{r['status']}</td>
            <td>₹{r['net_pnl']}</td>
            <td style="font-size:12px;">{r['reason']}</td>
        </tr>"""
  if not tr_html:
    tr_html = (
        f'<tr><td colspan="11">No calls recorded for '
        f'{selected_date.strftime("%d %b %Y")}.</td></tr>'
    )

  return f"""
    <html><head><title>V7 Four-Setup Paper Trade Report</title>
    {refresh_meta}
    <style>
        body {{ font-family: sans-serif; margin: 24px; background: #f0f2f5; }}
        .grid {{ display: flex; gap: 16px; margin-bottom: 20px; }}
        .box {{ background: #fff; padding: 16px; border-radius: 8px; flex: 1; text-align: center; box-shadow: 0 1px 4px rgba(0,0,0,0.1); }}
        table {{ width: 100%; border-collapse: collapse; background: #fff; }}
        th, td {{ padding: 10px; border: 1px solid #ddd; text-align: center; }}
        th {{ background: #1e293b; color: #fff; }}
        .date-filter {{ display: flex; align-items: center; gap: 10px; margin-bottom: 20px; }}
        .date-filter button, .date-filter a {{ padding: 8px 12px; }}
    </style></head><body>
    <h2>⚡ Intraday Paper Trading Report — V7 Four-Setup + 0.5s WS</h2>
    <form class="date-filter" method="get" action="/">
        <label for="report-date">Trading date</label>
        <input id="report-date" name="report_date" type="date"
               value="{selected_date.isoformat()}" max="{today_date.isoformat()}"
               required>
        <button type="submit">View date</button>
        <a href="/">Today</a>
    </form>
    <div class="grid">
        <div class="box"><div>Calls on {selected_date.strftime("%d %b %Y")}</div><h2>{len(rows)}</h2></div>
        <div class="box" style="color:#155724;"><div>Success (Green)</div><h2>{ok}</h2></div>
        <div class="box" style="color:#721c24;"><div>Fail (Red)</div><h2>{fail}</h2></div>
        <div class="box"><div>Accuracy</div><h2>{acc}%</h2></div>
        <div class="box"><div>Net P&L</div><h2>₹{pnl:.2f}</h2></div>
    </div>
    <h3>Results by setup — {selected_date.strftime("%d %b %Y")}</h3>
    <table>
        <tr><th>Setup</th><th>Calls</th><th>Wins</th><th>Losses</th>
            <th>Accuracy</th><th>Net P&amp;L</th></tr>
        {setup_rows}
    </table>
    <h3>Trade details</h3>
    <table>
        <tr><th>Time (IST)</th><th>Contract & Expiry</th><th>Setup</th>
            <th>Entry</th><th title="Fresh option WebSocket quote, up to 5s old">Live Option LTP</th>
            <th>Target</th><th>SL</th><th>Exit</th>
            <th>Status</th><th>Net P&amp;L</th><th>Signal details</th></tr>
        {tr_html}
    </table></body></html>"""
