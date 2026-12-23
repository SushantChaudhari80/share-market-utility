from datetime import datetime, timedelta
import logging
import os
import time
from urllib.parse import quote
from zoneinfo import ZoneInfo
import pandas as pd
import requests
from requests.adapters import HTTPAdapter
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

# सुधारित Target आणि Stop-Loss (Point 5 नुसार)
INDEX_CONFIG = {
    "NIFTY": {
        "key": "NSE_INDEX|Nifty 50",
        "step": 50,
        "qty": 65,
        "tgt": 11.0,
        "sl": 8.0,
        "max_ema_dist": 65.0,  # EMA20 पासून खूप लांब गेल्यावर टॉपवर एन्ट्री टाळण्यासाठी
    },
    "BANKNIFTY": {
        "key": "NSE_INDEX|Nifty Bank",
        "step": 100,
        "qty": 30,
        "tgt": 25.0,
        "sl": 20.0,
        "max_ema_dist": 180.0,
    },
}

# दर १० सेकंदांनी API लिमिट ब्लॉक होऊ नये म्हणून हिस्टॉरिकल कँडल्स ६० सेकंद कॅश करणे
_hist_cache = {}
_expiry_cache = {}

def now_ist():
  return datetime.now(IST).replace(tzinfo=None)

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
    logger.info("Connected to Upstox successfully")
  _upstox_connected = True
  return payload

def get_nearest_expiry(inst_key):
  today_str = now_ist().strftime("%Y-%m-%d")
  cached = _expiry_cache.get(inst_key)
  if cached and cached["date"] == today_str:
    return cached["expiry"]

  r = _get_upstox_json(
      f"{API_BASE_URL}/option/contract",
      params={"instrument_key": inst_key},
  )
  expiries = sorted({item["expiry"][:10] for item in r.get("data", [])})
  nearest = expiries[0] if expiries else None
  if nearest:
    _expiry_cache[inst_key] = {"date": today_str, "expiry": nearest}
  return nearest

def get_option_chain(inst_key, expiry):
  r = _get_upstox_json(
      f"{API_BASE_URL}/option/chain",
      params={"instrument_key": inst_key, "expiry_date": expiry},
  )
  return r.get("data", [])

def fetch_5m_candles(inst_key):
  encoded = quote(inst_key, safe="")
  now = now_ist()
  today = now.strftime("%Y-%m-%d")
  from_date = (now - timedelta(days=5)).strftime("%Y-%m-%d")

  # १. Historical डेटा दर ६० सेकंदांनीच रिफ्रेश करणे (१०-सेकंद सायकल वेगवान ठेवण्यासाठी)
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

  # २. आजचा Live Intraday 1-minute डेटा दर १० सेकंदांनी ताजा घेणे
  intra_url = (
      f"{API_BASE_URL}/historical-candle/intraday/{encoded}/1minute"
  )
  r_intra = _get_upstox_json(intra_url)
  intra_candles = r_intra.get("data", {}).get("candles", [])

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
