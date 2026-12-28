from datetime import datetime, timedelta
import logging
import os
import threading
import time
from urllib.parse import quote
from zoneinfo import ZoneInfo

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
import upstox_client
from urllib3.util.retry import Retry

logger = logging.getLogger(__name__)
IST = ZoneInfo("Asia/Kolkata")
_upstox_connected = False

TOKEN = os.getenv("UPSTOX_ACCESS_TOKEN")
if not TOKEN:
  raise RuntimeError("UPSTOX_ACCESS_TOKEN environment variable is required")

HEADERS = {"Accept": "application/json", "Authorization": f"Bearer {TOKEN}"}
API_BASE_URL = "https://api.upstox.com/v2"

_retry = Retry(
    total=3,
    connect=3,
    read=2,
    status=3,
    backoff_factor=0.5,
    status_forcelist=(429, 500, 502, 503, 504),
    allowed_methods=frozenset({"GET"}),
    respect_retry_after_header=True,
)
_http = requests.Session()
_http.mount("https://", HTTPAdapter(max_retries=_retry))

# V4 Final Config: Wider SL/Target + 50% Breakeven Lock
INDEX_CONFIG = {
    "NIFTY": {
        "key": "NSE_INDEX|Nifty 50",
        "step": 50,
        "default_qty": 75,
        "tgt": 20.0,
        "sl": 14.0,
        "be_trigger": 10.0,
        "max_ema_dist": 75.0,
    },
    "BANKNIFTY": {
        "key": "NSE_INDEX|Nifty Bank",
        "step": 100,
        "default_qty": 30,
        "tgt": 55.0,
        "sl": 40.0,
        "be_trigger": 27.5,
        "max_ema_dist": 210.0,
    },
}

_hist_cache = {}
_intra_cache = {}
_expiry_cache = {}
_chain_cache = {}

_live_ltp = {}
_live_ts = {}
_subscribed_keys = set()
_ws_lock = threading.Lock()
_streamer = None
_ws_connected = False


def now_ist():
  return datetime.now(IST).replace(tzinfo=None)


def get_live_ltp(instrument_key, max_age_sec=5.0):
  """WebSocket मधून आलेला ताजा LTP देतो; जुना असल्यास None देतो."""
  with _ws_lock:
    ts = _live_ts.get(instrument_key)
    if ts and (time.time() - ts) <= max_age_sec:
      return _live_ltp.get(instrument_key)
  return None


def subscribe_instruments(keys):
  """नवीन Option Strikes किंवा Spot Keys WebSocket ला जोडणे."""
  if not keys:
    return
  with _ws_lock:
    new_keys = [k for k in keys if k and k not in _subscribed_keys]
    if not new_keys:
      return
    _subscribed_keys.update(new_keys)

  if _streamer and _ws_connected:
    try:
      _streamer.subscribe(new_keys, "ltpc")
      logger.info(
          "WebSocket subscribed to %d new keys: %s", len(new_keys), new_keys
      )
    except Exception:
      logger.exception("Failed dynamic WebSocket subscription")


def start_market_websocket():
  """Upstox MarketDataStreamerV3 बॅकग्राउंडमध्ये सुरू करणे."""
  global _streamer, _ws_connected

  initial_keys = [cfg["key"] for cfg in INDEX_CONFIG.values()]
  with _ws_lock:
    _subscribed_keys.update(initial_keys)

  def _run_ws():
    global _streamer, _ws_connected
    try:
      config = upstox_client.Configuration()
      config.access_token = TOKEN
      api_client = upstox_client.ApiClient(config)

      with _ws_lock:
        keys_to_sub = list(_subscribed_keys)

      streamer = upstox_client.MarketDataStreamerV3(
          api_client, keys_to_sub, "ltpc"
      )
      _streamer = streamer

      def on_open():
        global _ws_connected
        _ws_connected = True
        with _ws_lock:
          all_keys = list(_subscribed_keys)
        if all_keys:
          streamer.subscribe(all_keys, "ltpc")
        logger.info("Upstox WebSocket V3 Connected (Keys: %d)", len(all_keys))

      def on_message(message):
        if not isinstance(message, dict):
          return
        feeds = message.get("feeds", {})
        now_epoch = time.time()
        with _ws_lock:
          for inst_key, feed_data in feeds.items():
            ltpc = feed_data.get("ltpc")
            if not ltpc and "ff" in feed_data:
              ltpc = (
                  feed_data.get("ff", {})
                  .get("marketFF", {})
                  .get("ltpc")
              )
            if not ltpc and "firstLevelWithGreeks" in feed_data:
              ltpc = feed_data.get("firstLevelWithGreeks", {}).get("ltpc")

            if ltpc and ltpc.get("ltp") is not None:
              _live_ltp[inst_key] = float(ltpc["ltp"])
              _live_ts[inst_key] = now_epoch

      def on_error(error):
        logger.warning("Upstox WebSocket V3 error: %s", error)

      def on_close(close_status_code, close_msg):
        global _ws_connected
        _ws_connected = False
        logger.warning(
            "Upstox WebSocket V3 closed (%s): %s", close_status_code, close_msg
        )

      streamer.on("open", on_open)
      streamer.on("message", on_message)
      streamer.on("error", on_error)
      streamer.on("close", on_close)
      streamer.auto_reconnect(True, 5, 50)
      streamer.connect()
    except Exception:
      _ws_connected = False
      logger.exception("WebSocket V3 thread crashed; REST fallback active")

  t = threading.Thread(target=_run_ws, daemon=True, name="UpstoxWS-V3")
  t.start()


def _get_upstox_json(url, *, params=None):
  global _upstox_connected
  try:
    response = _http.get(url, params=params, headers=HEADERS, timeout=8)
    response.raise_for_status()
    payload = response.json()
  except (requests.RequestException, ValueError):
    if _upstox_connected:
      logger.exception("Upstox connection/request failed: %s", url)
    else:
      logger.exception("Unable to connect to Upstox: %s", url)
    _upstox_connected = False
    raise

  if not isinstance(payload, dict) or payload.get("status") != "success":
    _upstox_connected = False
    logger.error(
        "Upstox API error for %s: %s",
        url,
        payload.get("errors", payload.get("message", "unknown error"))
        if isinstance(payload, dict)
        else "response body was not a JSON object",
    )
    raise RuntimeError(f"Upstox API request failed: {url}")

  if not _upstox_connected:
    logger.info("Connected to Upstox REST API successfully")
  _upstox_connected = True
  return payload


def get_nearest_expiry(inst_key):
  today_str = now_ist().strftime("%Y-%m-%d")
  cached = _expiry_cache.get(inst_key)
  if cached and cached["date"] == today_str:
    try:
      if datetime.strptime(cached["expiry"], "%Y-%m-%d").date() >= now_ist().date():
        return cached["expiry"]
    except (TypeError, ValueError):
      pass

  r = _get_upstox_json(
      f"{API_BASE_URL}/option/contract",
      params={"instrument_key": inst_key},
  )
  today = now_ist().date()
  expiries = []
  for item in r.get("data", []):
    expiry_value = item.get("expiry")
    if not expiry_value:
      continue
    try:
      expiry_date = datetime.strptime(expiry_value[:10], "%Y-%m-%d").date()
    except (TypeError, ValueError):
      continue
    if expiry_date >= today:
      expiries.append(expiry_date.strftime("%Y-%m-%d"))
  expiries = sorted(set(expiries))
  nearest = expiries[0] if expiries else None
  if nearest:
    _expiry_cache[inst_key] = {"date": today_str, "expiry": nearest}
  return nearest


def get_option_chain(inst_key, expiry, max_cache_sec=3.0):
  cache_key = (inst_key, expiry)
  cached = _chain_cache.get(cache_key)
  if cached and (time.time() - cached["ts"] < max_cache_sec):
    return cached["data"]

  r = _get_upstox_json(
      f"{API_BASE_URL}/option/chain",
      params={"instrument_key": inst_key, "expiry_date": expiry},
  )
  data = r.get("data", [])
  _chain_cache[cache_key] = {"ts": time.time(), "data": data}
  return data


def fetch_5m_candles(inst_key):
  encoded = quote(inst_key, safe="")
  now = now_ist()
  today = now.strftime("%Y-%m-%d")
  from_date = (now - timedelta(days=5)).strftime("%Y-%m-%d")

  cache_entry = _hist_cache.get(inst_key)
  if cache_entry and (time.time() - cache_entry["ts"] < 60):
    hist_candles = cache_entry["candles"]
  else:
    hist_url = (
        f"{API_BASE_URL}/historical-candle/{encoded}/1minute/{today}/{from_date}"
    )
    r_hist = _get_upstox_json(hist_url)
    hist_candles = r_hist.get("data", {}).get("candles", [])
    _hist_cache[inst_key] = {"ts": time.time(), "candles": hist_candles}

  # Intraday REST cache 5s (live WebSocket LTP दर 1s ला शेवटची कँडल अपडेट करतो)
  intra_entry = _intra_cache.get(inst_key)
  if intra_entry and (time.time() - intra_entry["ts"] < 5.0):
    intra_candles = intra_entry["candles"]
  else:
    intra_url = f"{API_BASE_URL}/historical-candle/intraday/{encoded}/1minute"
    r_intra = _get_upstox_json(intra_url)
    intra_candles = r_intra.get("data", {}).get("candles", [])
    _intra_cache[inst_key] = {"ts": time.time(), "candles": intra_candles}

  all_candles = hist_candles + intra_candles
  if not all_candles:
    return None

  df = pd.DataFrame(
      all_candles, columns=["ts", "open", "high", "low", "close", "vol", "oi"]
  )
  df["ts"] = pd.to_datetime(df["ts"])
  if df["ts"].dt.tz is not None:
    df["ts"] = df["ts"].dt.tz_convert(IST).dt.tz_localize(None)

  df = (
      df.sort_values("ts")
      .drop_duplicates(subset=["ts"], keep="last")
      .set_index("ts")
  )

  # रिअल-टाइम WebSocket Spot LTP ने चालू कँडल तात्काळ अपडेट करणे
  ws_spot = get_live_ltp(inst_key, max_age_sec=3.0)
  if ws_spot and not df.empty:
    last_idx = df.index[-1]
    df.at[last_idx, "close"] = ws_spot
    if ws_spot > df.at[last_idx, "high"]:
      df.at[last_idx, "high"] = ws_spot
    if ws_spot < df.at[last_idx, "low"]:
      df.at[last_idx, "low"] = ws_spot

  df_5m = (
      df.resample("5min")
      .agg({
          "open": "first",
          "high": "max",
          "low": "min",
          "close": "last",
          "vol": "sum",
      })
      .dropna()
  )
  return df_5m


def fetch_option_5m_volume(opt_inst_key):
  """ATM Option contract cha 5m breakout volume ani magchya 5 candles cha avg volume kadhne."""
  if not opt_inst_key:
    return None, None
  try:
    encoded = quote(opt_inst_key, safe="")
    intra_url = f"{API_BASE_URL}/historical-candle/intraday/{encoded}/1minute"
    r_intra = _get_upstox_json(intra_url)
    candles = r_intra.get("data", {}).get("candles", [])
    if not candles:
      return None, None

    df = pd.DataFrame(
        candles, columns=["ts", "open", "high", "low", "close", "vol", "oi"]
    )
    df["ts"] = pd.to_datetime(df["ts"])
    if df["ts"].dt.tz is not None:
      df["ts"] = df["ts"].dt.tz_convert(IST).dt.tz_localize(None)

    df = (
        df.sort_values("ts")
        .drop_duplicates(subset=["ts"], keep="last")
        .set_index("ts")
    )
    df_5m = df.resample("5min").agg({"vol": "sum"}).dropna()

    if len(df_5m) < 7:
      return None, None

    closed_vol = float(df_5m["vol"].iloc[-2])
    avg_prev_5_vol = float(df_5m["vol"].iloc[-7:-2].mean())
    return closed_vol, avg_prev_5_vol
  except Exception:
    logger.warning("Option volume fetch skipped for %s", opt_inst_key)
    return None, None
