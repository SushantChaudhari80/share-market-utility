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
      adx > 30.0
      and st_dir == 1
      and ema9 > ema20
      and spot_live >= c_close
      and 0.75 <= pcr <= 1.40
      and c_low <= ema9
      and c_close > ema9
      and c_close > c_open
      and body_ratio >= 0.50
      and 52.0 <= rsi <= 78.0
  )
  if bull:
    return "CE"

  bear = (
      adx > 30.0
      and st_dir == -1
      and ema9 < ema20
      and spot_live <= c_close
      and 0.55 <= pcr <= 1.15
      and c_high >= ema9
      and c_close < ema9
      and c_close < c_open
      and body_ratio >= 0.50
      and 22.0 <= rsi <= 48.0
  )
  return "PE" if bear else None
