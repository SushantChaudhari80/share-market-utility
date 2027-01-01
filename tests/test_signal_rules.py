import unittest

from signal_rules import (
    higher_timeframe_trend_allows,
    premium_risk_points,
    setup_c_option_type,
    setup_d_option_type,
    setup_e_pdh_pdl_retest_option_type,
)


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
    self.assertIsNone(setup_c_option_type(**{**kwargs, "adx": 22.0}))
    self.assertIsNone(setup_c_option_type(**{**kwargs, "body_ratio": 0.24}))
    self.assertIsNone(setup_c_option_type(**{**kwargs, "spot_live": 105.9}))
    self.assertIsNone(setup_c_option_type(**{**kwargs, "pcr": 1.41}))
    self.assertIsNone(setup_c_option_type(**{**kwargs, "pcr": 0.74}))

  def test_accepts_lower_adx_and_rejection_wick_body_ratio(self):
    option_type = setup_c_option_type(
        c_open=100.0,
        c_high=107.0,
        c_low=99.0,
        c_close=103.0,
        spot_live=103.5,
        ema9=102.0,
        ema20=101.0,
        rsi=60.0,
        adx=22.1,
        pcr=1.0,
        st_dir=1,
        body_ratio=0.30,
    )

    self.assertEqual(option_type, "CE")


class SetupDBounceTests(unittest.TestCase):

  def test_bullish_ema20_vwap_bounce_requires_trend_alignment(self):
    kwargs = {
        "c_open": 100.0,
        "c_high": 104.0,
        "c_low": 99.0,
        "c_close": 103.0,
        "spot_live": 103.5,
        "ema20": 101.0,
        "vwap": 102.0,
        "adx": 20.1,
        "st_dir": 1,
    }

    self.assertEqual(setup_d_option_type(**kwargs), "CE")
    self.assertIsNone(
        setup_d_option_type(**{**kwargs, "st_dir": -1})
    )
    self.assertIsNone(
        setup_d_option_type(**{**kwargs, "vwap": 104.0})
    )

  def test_bearish_ema20_vwap_bounce_returns_put(self):
    option_type = setup_d_option_type(
        c_open=103.0,
        c_high=104.0,
        c_low=99.0,
        c_close=100.0,
        spot_live=99.5,
        ema20=102.0,
        vwap=101.0,
        adx=21.0,
        st_dir=-1,
    )

    self.assertEqual(option_type, "PE")

  def test_nan_vwap_does_not_block_bullish_or_bearish_bounces(self):
    bullish = setup_d_option_type(
        c_open=100.0,
        c_high=104.0,
        c_low=99.0,
        c_close=103.0,
        spot_live=103.5,
        ema20=101.0,
        vwap=float("nan"),
        adx=20.1,
        st_dir=1,
    )
    bearish = setup_d_option_type(
        c_open=103.0,
        c_high=104.0,
        c_low=99.0,
        c_close=100.0,
        spot_live=99.5,
        ema20=102.0,
        vwap=float("nan"),
        adx=21.0,
        st_dir=-1,
    )

    self.assertEqual(bullish, "CE")
    self.assertEqual(bearish, "PE")


class SetupEPdhPdlRetestTests(unittest.TestCase):

  def test_pdh_retest_returns_call(self):
    option_type = setup_e_pdh_pdl_retest_option_type(
        c_open=100.5,
        c_high=102.0,
        c_low=99.9,
        c_close=101.0,
        pdh=100.0,
        pdl=90.0,
        adx=20.1,
        st_dir=1,
    )

    self.assertEqual(option_type, "CE")

  def test_pdl_retest_returns_put(self):
    option_type = setup_e_pdh_pdl_retest_option_type(
        c_open=99.5,
        c_high=100.04,
        c_low=98.0,
        c_close=99.0,
        pdh=110.0,
        pdl=100.0,
        adx=20.1,
        st_dir=-1,
    )

    self.assertEqual(option_type, "PE")

  def test_retests_require_breakout_and_confirming_trend(self):
    kwargs = {
        "c_open": 101.0,
        "c_high": 102.0,
        "c_low": 99.9,
        "c_close": 101.0,
        "pdh": 100.0,
        "pdl": 90.0,
        "adx": 20.1,
        "st_dir": 1,
    }

    self.assertIsNone(
        setup_e_pdh_pdl_retest_option_type(**{**kwargs, "c_close": 99.0})
    )
    self.assertIsNone(
        setup_e_pdh_pdl_retest_option_type(**{**kwargs, "adx": 20.0})
    )
    self.assertIsNone(
        setup_e_pdh_pdl_retest_option_type(**{**kwargs, "st_dir": -1})
    )


class HigherTimeframeTrendTests(unittest.TestCase):

  def test_only_allows_trades_aligned_with_ema20(self):
    self.assertTrue(higher_timeframe_trend_allows("CE", 101.0, 100.0))
    self.assertFalse(higher_timeframe_trend_allows("CE", 100.0, 100.0))
    self.assertFalse(higher_timeframe_trend_allows("CE", 99.0, 100.0))
    self.assertTrue(higher_timeframe_trend_allows("PE", 99.0, 100.0))
    self.assertFalse(higher_timeframe_trend_allows("PE", 100.0, 100.0))
    self.assertFalse(higher_timeframe_trend_allows("PE", 101.0, 100.0))
    self.assertFalse(higher_timeframe_trend_allows("CE", float("nan"), 100.0))


class PremiumRiskTests(unittest.TestCase):

  def test_atr_delta_distances_obey_option_premium_bounds(self):
    sl_points, target_points = premium_risk_points(
        atr=300.0, delta=0.5, option_ltp=1000.0
    )

    self.assertEqual(sl_points, 150.0)
    self.assertEqual(target_points, 225.0)

  def test_expensive_premium_risk_has_no_old_fixed_point_cap(self):
    sl_points, target_points = premium_risk_points(
        atr=200.0, delta=0.8, option_ltp=1200.0
    )

    self.assertEqual(sl_points, 160.0)
    self.assertEqual(target_points, 240.0)

  def test_atr_risk_is_clamped_to_percentage_bounds(self):
    sl_points, target_points = premium_risk_points(
        atr=1000.0, delta=1.0, option_ltp=1000.0
    )

    self.assertEqual(sl_points, 180.0)
    self.assertEqual(target_points, 300.0)


if __name__ == "__main__":
  unittest.main()
