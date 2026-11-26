import json

from app.exchanges.okx import OkxAdapter

# [ts, o, h, l, c, vol, volCcy, volCcyQuote, confirm]
SWAP_ROW = ["1700000000000", "37000", "37100", "36900", "37050", "1234", "12.34", "456789.1", "1"]
INVERSE_ROW = ["1700000000000", "37000", "37100", "36900", "37050", "500", "1.351", "50000", "1"]
SPOT_ROW = ["1700000000000", "37000", "37100", "36900", "37050", "12.34", "456789.1", "456789.1", "1"]


def _event(row, symbol):
    return OkxAdapter._row_to_event(row=row, symbol=symbol, interval="1h", source="rest")


def test_linear_swap_volume_uses_vol_ccy_base_coin():
    assert _event(SWAP_ROW, "BTC-USDT-SWAP")["volume"] == "12.34"


def test_inverse_swap_volume_uses_vol_ccy_base_coin():
    assert _event(INVERSE_ROW, "BTC-USD-SWAP")["volume"] == "1.351"


def test_spot_volume_keeps_base_coin_vol_not_quote_vol_ccy():
    assert _event(SPOT_ROW, "BTC-USDT")["volume"] == "12.34"


def test_swap_row_without_vol_ccy_is_rejected():
    assert _event(SWAP_ROW[:6], "BTC-USDT-SWAP") is None


def test_ws_candle_swap_volume_uses_vol_ccy():
    message = {
        "arg": {"channel": "candle1H", "instId": "BTC-USDT-SWAP"},
        "data": [["1700000000000", "37000", "37100", "36900", "37050", "1234", "12.34", "456789.1", "0"]],
    }
    event = OkxAdapter().extract_kline_event(json.loads(json.dumps(message)))
    assert event["volume"] == "12.34"
    assert event["is_closed"] is False
