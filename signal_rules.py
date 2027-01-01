import math
from typing import Literal


def setup_c_option_type(
    c_open: float,
    c_high: float,
    c_low: float,
    c_close: float,
    spot_live: float,
    ema9: float,
    ema20: float,
    rsi: float,
    adx: float,
    pcr: float,
    st_dir: int,
    body_ratio: float,
) -> Literal["CE", "PE"] | None:
  bull = (
      adx > 22.0
      and st_dir == 1
      and ema9 > ema20
      and spot_live >= c_close
      and 0.75 <= pcr <= 1.40
      and c_low <= ema9
      and c_close > ema9
      and c_close > c_open
      and body_ratio >= 0.25
      and 52.0 <= rsi <= 78.0
  )
  if bull:
    return "CE"

  bear = (
      adx > 22.0
      and st_dir == -1
      and ema9 < ema20
      and spot_live <= c_close
      and 0.55 <= pcr <= 1.15
      and c_high >= ema9
      and c_close < ema9
      and c_close < c_open
      and body_ratio >= 0.25
      and 22.0 <= rsi <= 48.0
  )
  return "PE" if bear else None


def setup_d_option_type(
    c_open: float,
    c_high: float,
    c_low: float,
    c_close: float,
    spot_live: float,
    ema20: float,
    vwap: float,
    adx: float,
    st_dir: int,
) -> Literal["CE", "PE"] | None:
  bull = (
      adx > 20.0
      and st_dir == 1
      and c_low <= ema20
      and c_close > ema20
      and c_close > c_open
      and spot_live >= c_close
      and (math.isnan(vwap) or c_close >= vwap)
  )
  if bull:
    return "CE"

  bear = (
      adx > 20.0
      and st_dir == -1
      and c_high >= ema20
      and c_close < ema20
      and c_close < c_open
      and spot_live <= c_close
      and (math.isnan(vwap) or c_close <= vwap)
  )
  return "PE" if bear else None


def setup_e_pdh_pdl_retest_option_type(
    c_open: float,
    c_high: float,
    c_low: float,
    c_close: float,
    pdh: float | None,
    pdl: float | None,
    adx: float,
    st_dir: int,
) -> Literal["CE", "PE"] | None:
  bull = (
      pdh is not None
      and c_low <= pdh * 1.0005
      and c_close > pdh
      and c_close > c_open
      and st_dir == 1
      and adx > 20.0
  )
  if bull:
    return "CE"

  bear = (
      pdl is not None
      and c_high >= pdl * 0.9995
      and c_close < pdl
      and c_close < c_open
      and st_dir == -1
      and adx > 20.0
  )
  return "PE" if bear else None


def higher_timeframe_trend_allows(
    option_type: Literal["CE", "PE"], spot_live: float, ema20: float
) -> bool:
  if not math.isfinite(spot_live) or not math.isfinite(ema20):
    return False
  return (
      spot_live > ema20
      if option_type == "CE"
      else spot_live < ema20
  )


def premium_risk_points(
    atr: float, delta: float, option_ltp: float
) -> tuple[float, float]:
  premium_atr = atr * abs(delta)
  sl_points = min(max(premium_atr, option_ltp * 0.12), option_ltp * 0.18)
  target_points = min(
      max(premium_atr * 1.5, option_ltp * 0.20), option_ltp * 0.30
  )
  return round(sl_points, 2), round(target_points, 2)
