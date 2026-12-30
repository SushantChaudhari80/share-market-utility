import unittest

from signal_rules import setup_c_option_type


class SetupCPullbackTests(unittest.TestCase):

  def test_bullish_ema9_pullback_returns_call(self):
    option_type = setup_c_option_type(
        c_open=100.0,
        c_high=107.0,
        c_low=99.0,
        c_close=106.0,
        spot_live=106.5,
        ema9=102.0,
        ema20=101.0,
        rsi=60.0,
        adx=31.0,
        pcr=1.0,
        st_dir=1,
        body_ratio=0.75,
    )

    self.assertEqual(option_type, "CE")

  def test_bearish_ema9_pullback_returns_put(self):
    kwargs = {
        "c_open": 106.0,
        "c_high": 108.0,
        "c_low": 99.0,
        "c_close": 100.0,
        "spot_live": 99.5,
        "ema9": 103.0,
        "ema20": 105.0,
        "rsi": 35.0,
        "adx": 31.0,
        "pcr": 0.8,
        "st_dir": -1,
        "body_ratio": 0.67,
    }

    self.assertEqual(setup_c_option_type(**kwargs), "PE")
    self.assertIsNone(setup_c_option_type(**{**kwargs, "spot_live": 100.1}))
    self.assertIsNone(setup_c_option_type(**{**kwargs, "pcr": 0.54}))

  def test_rejects_candidate_without_trend_alignment_or_ema_touch(self):
    kwargs = {
        "c_open": 100.0,
        "c_high": 107.0,
        "c_low": 99.0,
        "c_close": 106.0,
        "spot_live": 106.5,
        "ema9": 102.0,
        "ema20": 101.0,
        "rsi": 60.0,
        "adx": 31.0,
        "pcr": 1.0,
        "st_dir": 1,
        "body_ratio": 0.75,
    }

    self.assertIsNone(setup_c_option_type(**{**kwargs, "st_dir": -1}))
    self.assertIsNone(setup_c_option_type(**{**kwargs, "c_low": 103.0}))
    self.assertIsNone(setup_c_option_type(**{**kwargs, "adx": 30.0}))
    self.assertIsNone(setup_c_option_type(**{**kwargs, "spot_live": 105.9}))
    self.assertIsNone(setup_c_option_type(**{**kwargs, "pcr": 1.41}))
    self.assertIsNone(setup_c_option_type(**{**kwargs, "pcr": 0.74}))


if __name__ == "__main__":
  unittest.main()
