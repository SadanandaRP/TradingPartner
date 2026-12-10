def classify_regime(feed_healthy=True,broker_connected=False,atr_percentile=50,price_above_open=True,price_above_ema=True,di_bullish=True,adx=24,breadth=.55,completed_candles=2):
 if not feed_healthy or not broker_connected:return {'regime':'ABNORMAL_MARKET','entries_allowed':False,'reason':'feed_or_broker_unavailable'}
 if atr_percentile>=92:return {'regime':'HIGH_VOLATILITY','entries_allowed':False,'reason':'atr_percentile'}
 if completed_candles<2:return {'regime':'SIDEWAYS','entries_allowed':False,'reason':'two_candle_hysteresis'}
 bull=price_above_open and price_above_ema and di_bullish; bear=not price_above_open and not price_above_ema and not di_bullish
 if bull and adx>=22 and breadth>=.53:return {'regime':'STRONG_BULLISH','entries_allowed':True,'min_score':75}
 if bull and ((18<=adx<22 and breadth>=.50) or (adx>=22 and .50<=breadth<.53)):return {'regime':'WEAK_BULLISH','entries_allowed':True,'min_score':82}
 if bear and adx>=22 and breadth<=.47:return {'regime':'STRONG_BEARISH','entries_allowed':True,'min_score':75}
 if bear and ((18<=adx<22 and breadth<.50) or (adx>=22 and .47<breadth<.50)):return {'regime':'WEAK_BEARISH','entries_allowed':True,'min_score':82}
 return {'regime':'SIDEWAYS','entries_allowed':False,'reason':'mixed_or_non_directional'}
