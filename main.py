from datetime import time as clock_time
import logging
import math
from apscheduler.schedulers.background import BackgroundScheduler
from db import get_conn, setup_tables
from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse
import psycopg2
import pandas_ta as ta
from strategy import (
    INDEX_CONFIG,
    fetch_5m_candles,
    get_nearest_expiry,
    get_option_chain,
    now_ist,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)

app = FastAPI()
setup_tables()

# एकाच ५-मिनिटांच्या कँडलमध्ये एकाच इंडेक्सवर डुप्लिकेट एन्ट्री टाळण्यासाठी ट्रॅकर
_last_entry_candle_ts = {}
_scan_counter = 0

def evaluate_and_track():
  global _scan_counter
  now = now_ist()
  if not (clock_time(9, 15) <= now.time() <= clock_time(15, 30)):
    return

  _scan_counter += 1
  for name, cfg in INDEX_CONFIG.items():
    try:
      expiry = get_nearest_expiry(cfg["key"])
      if not expiry:
        logger.info("No expiry found for %s", name)
        continue

      chain = get_option_chain(cfg["key"], expiry)
      if not chain:
        logger.info(
            "Fetched no option-chain contracts for %s | expiry=%s", name, expiry
        )
        continue
      chain_map = {int(row["strike_price"]): row for row in chain}
      logger.info(
          "Fetched option chain for %s | expiry=%s | contracts=%d | strikes=%d-%d",
          name,
          expiry,
          len(chain),
          min(chain_map),
          max(chain_map),
      )

      # १. आधीचे OPEN कॉल्स दर १० सेकंदांनी लाईव्ह ऑप्शन LTP नुसार ट्रॅक करा
      with get_conn() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT * FROM trade_signals WHERE status='OPEN' AND symbol=%s",
            (name,),
        )
        for trade in cur.fetchall():
          row = chain_map.get(trade["strike"])
          if not row:
            continue
          opt_node = (
              row["call_options"]
              if trade["opt_type"] == "CE"
              else row["put_options"]
          )
          ltp = float(opt_node["market_data"]["ltp"])
          cur_target = float(trade["target_ltp"])
          cur_sl = float(trade["sl_ltp"])
          entry_px = float(trade["entry_ltp"])
          trail_cnt = int(trade.get("trail_count") or 0)

          # Point 8: जर टार्गेट हिट झाले तर ट्रेड बंद न करता SL = Target आणि Target = Target + 20 करणे
          if ltp >= cur_target:
            new_sl = cur_target
            new_target = round(cur_target + 20.0, 2)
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
                trade["strike"],
                trade["opt_type"],
                ltp,
                new_sl,
                new_target,
            )
            continue

          # Stop-Loss (मूळ SL किंवा ट्रेल केलेला SL) किंवा 15:20 Time Exit चेक करणे
          exit_reason, exit_px = None, None
          if ltp <= cur_sl:
            exit_reason = "SL HIT"
            exit_px = ltp
          elif now.hour == 15 and now.minute >= 20:
            exit_reason = "TIME EXIT (15:20)"
            exit_px = ltp

          if exit_reason:
            gross = (exit_px - entry_px) * trade["qty"]
            net = round(gross - 55.0, 2)  # ~₹55 brokerage & taxes वजा
            status = "SUCCESS" if net > 0 else "FAIL"
            cur.execute(
                """UPDATE trade_signals
                               SET status=%s, exit_ltp=%s, net_pnl=%s, closed_at=%s
                               WHERE id=%s""",
                (status, exit_px, net, now, trade["id"]),
            )
            logger.info(
                "%s (%s): %s %s %s at %.2f",
                exit_reason,
                status,
                name,
                trade["strike"],
                trade["opt_type"],
                ltp,
            )
            logger.info(
                "Trade closed: %s %s %s | status=%s | exit=%.2f | Net"
                " P&L=₹%.2f",
                name,
                trade["strike"],
                trade["opt_type"],
                status,
                exit_px,
                net,
            )
          elif _scan_counter % 3 == 0:
            # दर ३० सेकंदांनी ओपन ट्रेडचा स्टेटस लॉगमध्ये दाखवणे
            running_pnl = round((ltp - entry_px) * trade["qty"] - 55.0, 2)
            logger.info(
                "OPEN %s %s %s | Entry:%.2f | LTP:%.2f | SL:%.2f | Tgt:%.2f |"
                " RunP&L:₹%.2f",
                name,
                trade["strike"],
                trade["opt_type"],
                entry_px,
                ltp,
                cur_sl,
                cur_target,
                running_pnl,
            )

        # एका वेळी एका इंडेक्समध्ये १ पेक्षा जास्त ओपन ट्रेड नको
        cur.execute(
            "SELECT COUNT(*) AS cnt FROM trade_signals WHERE status='OPEN' AND"
            " symbol=%s",
            (name,),
        )
        if cur.fetchone()["cnt"] > 0:
          continue

      # Only look for entries from 09:35 through 14:30 IST.
      if not (clock_time(9, 35) <= now.time() <= clock_time(14, 30)):
        continue

      df = fetch_5m_candles(cfg["key"])
      if df is None:
        logger.info("Fetched no 5-minute candles for %s", name)
        continue
      logger.info(
          "Fetched 5-minute candles for %s | rows=%d | latest=%s | "
          "O:%.1f H:%.1f L:%.1f C:%.1f",
          name,
          len(df),
          df.index[-1],
          float(df.iloc[-1]["open"]),
          float(df.iloc[-1]["high"]),
          float(df.iloc[-1]["low"]),
          float(df.iloc[-1]["close"]),
      )
      if len(df) < 25:
        logger.info(
            "Not enough 5-minute candles for %s | fetched=%d | required=25",
            name,
            len(df),
        )
        continue

      # Technical Indicators मोजणे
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

      # Point 4: पूर्ण झालेल्या मागील ५-मिनिटांच्या कँडलवर (iloc[-2]) ब्रेकआऊट कन्फर्म करणे
      closed_candle = df.iloc[-2]
      live_candle = df.iloc[-1]
      closed_ts = df.index[-2]

      # एकाच ५-मिनिटांच्या कँडलवर पुन्हा पुन्हा एन्ट्री टाळणे
      if _last_entry_candle_ts.get(name) == closed_ts:
        continue

      spot_closed = float(closed_candle["close"])
      spot_live = float(live_candle["close"])

      atm = int(spot_live / cfg["step"] + 0.5) * cfg["step"]
      atm_row = chain_map.get(atm)
      if not atm_row:
        continue

      # आजचा 09:15 ते 09:29 Opening Range (ORB)
      today_df = df[df.index.date == now.date()]
      orb_df = today_df.between_time("09:15", "09:29")
      if not orb_df.empty:
        today_orb_high = float(orb_df["high"].max())
        today_orb_low = float(orb_df["low"].min())
      else:
        logger.info("Opening range data unavailable for %s", name)
        continue

      # संपूर्ण Option Chain चा Total PCR मोजणे
      total_ce_oi = sum(
          float(r.get("call_options", {}).get("market_data", {}).get("oi") or 0)
          for r in chain
      )
      total_pe_oi = sum(
          float(r.get("put_options", {}).get("market_data", {}).get("oi") or 0)
          for r in chain
      )
      pcr = round(total_pe_oi / total_ce_oi, 2) if total_ce_oi > 0 else 1.0

      ema20 = float(closed_candle["EMA20"])
      rsi = float(closed_candle["RSI"])
      adx = float(closed_candle["ADX"])
      st_value = float(closed_candle["ST"])
      if not all(math.isfinite(value) for value in (ema20, rsi, adx, st_value)):
        logger.info("Indicators are not ready for %s; skipping signal check", name)
        continue
      st_dir = int(st_value)
      ema_dist = abs(spot_closed - ema20)

      opt_type, reason = None, ""

      # Strong Bullish Confirmation (Confirmed Candle Close + RSI Sweet-Spot + No Overextension)
      if (
          spot_closed > today_orb_high
          and spot_live >= spot_closed
          and spot_closed > ema20
          and ema_dist <= cfg["max_ema_dist"]
          and st_dir == 1
          and (55.0 <= rsi <= 68.5)
          and adx > 21.0
          and (pcr > 0.85 or adx > 25.0)
      ):
        opt_type = "CE"
        reason = (
            f"5m-Close Bullish | RSI:{rsi:.1f} | ADX:{adx:.1f} | PCR:{pcr:.2f}"
        )

      # Strong Bearish Confirmation
      elif (
          spot_closed < today_orb_low
          and spot_live <= spot_closed
          and spot_closed < ema20
          and ema_dist <= cfg["max_ema_dist"]
          and st_dir == -1
          and (34.5 <= rsi <= 45.0)
          and adx > 21.0
          and (pcr < 1.20 or adx > 25.0)
      ):
        opt_type = "PE"
        reason = (
            f"5m-Close Bearish | RSI:{rsi:.1f} | ADX:{adx:.1f} | PCR:{pcr:.2f}"
        )

      if opt_type:
        node = (
            atm_row["call_options"]
            if opt_type == "CE"
            else atm_row["put_options"]
        )
        greeks = node.get("option_greeks") or {}
        market_data = node.get("market_data") or {}
        delta_value = greeks.get("delta")
        ltp_value = market_data.get("ltp")
        if delta_value is None or ltp_value is None:
          logger.warning(
              "Missing option quote/Greeks for %s %s %s; skipping entry",
              name,
              atm,
              opt_type,
          )
          continue

        delta = abs(float(delta_value))
        entry_ltp = float(ltp_value)

        logger.info(
            "Fetched entry quote for %s %s %s | LTP=%.2f | Delta=%.3f",
            name,
            expiry,
            opt_type,
            entry_ltp,
            delta,
        )
        if (
            not math.isfinite(delta)
            or not math.isfinite(entry_ltp)
            or delta < 0.45
            or delta > 1.0
            or entry_ltp < 50
        ):
          logger.info(
              "Entry candidate rejected for %s %s %s | LTP=%.2f | Delta=%.3f",
              name,
              expiry,
              opt_type,
              entry_ltp,
              delta,
          )
          continue

        target_ltp = round(entry_ltp + cfg["tgt"], 2)
        sl_ltp = round(entry_ltp - cfg["sl"], 2)

        with get_conn() as conn, conn.cursor() as cur:
          cur.execute(
              """INSERT INTO trade_signals
                         (created_at, symbol, strike, opt_type, expiry, entry_ltp, target_ltp, sl_ltp, qty, trail_count, reason)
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
                  cfg["qty"],
                  reason,
              ),
          )
        _last_entry_candle_ts[name] = closed_ts
        logger.info(
            "ENTRY FOUND: %s (%s) %s %s | Entry=%.2f | Target=%.2f | SL=%.2f"
            " | Qty=%s | Spot=%.1f | ORB=%.1f-%.1f | EMA20=%.1f | "
            "ST=%d | RSI=%.1f | ADX=%.1f | PCR=%.2f | %s",
            name,
            expiry,
            atm,
            opt_type,
            entry_ltp,
            target_ltp,
            sl_ltp,
            cfg["qty"],
            spot_closed,
            today_orb_low,
            today_orb_high,
            ema20,
            st_dir,
            rsi,
            adx,
            pcr,
            reason,
        )
      elif _scan_counter % 6 == 0:
        # टर्मिनल खूप भरू नये म्हणून दर ६० सेकंदांनी स्कॅन रीडिंग लॉग करणे
        logger.info(
            "No entry for %s | Spot:%.1f (5mClose:%.1f, ORB:%.1f-%.1f) | "
            "EMA20:%.1f | ST:%d | RSI:%.1f | ADX:%.1f | PCR:%.2f",
            name,
            spot_live,
            spot_closed,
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

scheduler = BackgroundScheduler()
# Point 7: दर १० सेकंदांनी डेटा आणि कॉल्स चेक करणे
scheduler.add_job(
    evaluate_and_track, "interval", seconds=10, max_instances=1, coalesce=True
)
scheduler.start()
logger.info("Final V2 Strategy Engine started (10-second live interval, IST)")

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
  }
  healthy = all(checks.values())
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
    <html><head><title>Final V2 Paper Trade Report</title>
    <meta http-equiv="refresh" content="10">
    <style>
        body {{ font-family: sans-serif; margin: 24px; background: #f0f2f5; }}
        .grid {{ display: flex; gap: 16px; margin-bottom: 20px; }}
        .box {{ background: #fff; padding: 16px; border-radius: 8px; flex: 1; text-align: center; box-shadow: 0 1px 4px rgba(0,0,0,0.1); }}
        table {{ width: 100%; border-collapse: collapse; background: #fff; }}
        th, td {{ padding: 10px; border: 1px solid #ddd; text-align: center; }}
        th {{ background: #1e293b; color: #fff; }}
    </style></head><body>
    <h2>📊 Intraday Paper Trading Report — Final V2 (IST • 10s Live)</h2>
    <div class="grid">
        <div class="box"><div>Total Calls</div><h2>{len(rows)}</h2></div>
        <div class="box" style="color:#155724;"><div>Success (Green)</div><h2>{ok}</h2></div>
        <div class="box" style="color:#721c24;"><div>Fail (Red)</div><h2>{fail}</h2></div>
        <div class="box"><div>Accuracy</div><h2>{acc}%</h2></div>
        <div class="box"><div>Net P&L</div><h2>₹{pnl:.2f}</h2></div>
    </div>
    <table>
        <tr><th>Time (IST)</th><th>Contract & Expiry</th><th>Entry</th><th>Target</th><th>SL</th><th>Exit</th><th>Status</th><th>Net P&L</th><th>V2 Analysis Logic</th></tr>
        {tr_html}
    </table></body></html>"""
