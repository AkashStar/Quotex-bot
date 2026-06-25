"""
config.py — Centralised configuration for the Quotex Signal Bot.
All constants and tuning parameters live here so nothing is magic-numbered
elsewhere in the codebase.
"""

import os
from dotenv import load_dotenv

load_dotenv()

# ─── Telegram ────────────────────────────────────────────────────────────────
TELEGRAM_BOT_TOKEN: str = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID: str = os.getenv("TELEGRAM_CHAT_ID", "")
TELEGRAM_CHANNEL_ID: str = os.getenv("TELEGRAM_CHANNEL_ID", "")

# ─── Quotex credentials ──────────────────────────────────────────────────────
QUOTEX_EMAIL: str = os.getenv("QUOTEX_EMAIL", "")
QUOTEX_PASSWORD: str = os.getenv("QUOTEX_PASSWORD", "")
QUOTEX_IS_DEMO: bool = os.getenv("QUOTEX_IS_DEMO", "True").lower() == "true"

# ─── Backup API keys ─────────────────────────────────────────────────────────
TWELVE_DATA_API_KEY: str        = os.getenv("TWELVE_DATA_API_KEY", "")
ALPHA_VANTAGE_API_KEY: str      = os.getenv("ALPHA_VANTAGE_API_KEY", "")
FINNHUB_API_KEY: str            = os.getenv("FINNHUB_API_KEY", "")
EXCHANGERATE_HOST_KEY: str      = os.getenv("EXCHANGERATE_HOST_KEY", "")

# ─── Timezone ────────────────────────────────────────────────────────────────
TIMEZONE = "Asia/Karachi"   # PKT = UTC+5

# ─── Asset list ──────────────────────────────────────────────────────────────
# OTC pairs (weekend / always-on synthetic market)
OTC_PAIRS = [
    "EURUSD_otc",
    "GBPUSD_otc",
    "AUDUSD_otc",
    "USDJPY_otc",
    "EURJPY_otc",
    "USDCAD_otc",
    "AUDCAD_otc",
    "EURGBP_otc",
    "BTCUSD_otc",
    "ETHUSD_otc",
    "XAUUSD_otc",
]

# Live market pairs (traded during real forex/crypto market hours)
LIVE_PAIRS = [
    "EURUSD",
    "GBPUSD",
    "AUDUSD",
    "USDJPY",
    "EURJPY",
    "USDCAD",
    "AUDCAD",
    "EURGBP",
    "XAUUSD",
    "BTCUSD",
    "ETHUSD",
]

# Combined list — the scanner will use all of them
PAIRS = OTC_PAIRS + LIVE_PAIRS


def is_otc_pair(pair: str) -> bool:
    """Return True if *pair* is an OTC synthetic instrument."""
    return pair.lower().endswith("_otc")

# ─── Timeframes ──────────────────────────────────────────────────────────────
TIMEFRAMES = ["M1", "M5", "M15"]
TIMEFRAME_SECONDS = {"M1": 60, "M5": 300, "M15": 900}
PRIMARY_TIMEFRAME = "M1"          # signal expiry timeframe
CANDLE_COUNT = 250                # candles fetched per analysis window

# ─── Indicator parameters ────────────────────────────────────────────────────
RSI_PERIOD = 14
RSI_OVERBOUGHT = 70
RSI_OVERSOLD = 30

STOCH_RSI_PERIOD = 14
STOCH_RSI_K = 3
STOCH_RSI_D = 3
STOCH_RSI_OB = 80
STOCH_RSI_OS = 20

STOCH_K = 14
STOCH_D = 3
STOCH_SMOOTH = 3

MACD_FAST = 12
MACD_SLOW = 26
MACD_SIGNAL = 9

BB_PERIOD = 20
BB_STDDEV = 2

EMA_PERIODS = [9, 21, 50, 200]

ADX_PERIOD = 14
ADX_TREND_THRESHOLD = 25

WILLIAMS_R_PERIOD = 14

CCI_PERIOD = 20

SAR_STEP = 0.02
SAR_MAX = 0.2

ATR_PERIOD = 14

# ─── Scoring thresholds ──────────────────────────────────────────────────────
# High-quality signal gates — all must pass before a signal fires:
#   • MIN_INDICATOR_AGREEMENTS : weighted-vote count that must agree on direction
#   • MIN_STRENGTH_PCT         : % of active indicators that must agree (confluence)
#   • MIN_ADX                  : minimum ADX value — ensures a real trend exists
#   • MIN_TIMEFRAMES_AGREE     : M1 + M5 + M15 consensus required (min 2/3)
#   • MIN_RSI_MOMENTUM         : RSI must be outside this neutral band (no flat zone)
#   • MIN_POLL_CONSISTENCY     : pair must win this many polls out of ANALYSIS_POLLS
MIN_INDICATOR_AGREEMENTS = 8        # ≥8 weighted indicator votes must agree
MIN_STRENGTH_PCT         = 65.0     # ≥65% indicator consensus (confluence)
MIN_ADX                  = 20.0     # real trend required (not sideways drift)
MIN_TIMEFRAMES_AGREE     = 2        # at least 2 of 3 TFs must agree on direction
RSI_NEUTRAL_LOW          = 42.0     # skip if RSI is in flat neutral zone
RSI_NEUTRAL_HIGH         = 58.0     # skip if RSI is in flat neutral zone
MIN_POLL_CONSISTENCY     = 3        # pair must win ≥3 of 4 polls to fire signal

# ─── Risk buckets ────────────────────────────────────────────────────────────
RISK_LOW_THRESHOLD = 75             # was 70 — 75%+ = LOW risk
RISK_MEDIUM_THRESHOLD = 65          # was 60 — 65-75% = MEDIUM risk

# ─── Trade tracking ──────────────────────────────────────────────────────────
DEFAULT_STAKE = 10.0      # USD per signal (for P&L display)
STATS_FILE = "stats.json"
LOG_FILE = "logs/bot.log"

# ─── Retry / timeout settings ────────────────────────────────────────────────
HTTP_TIMEOUT = 10          # seconds
WS_RECONNECT_DELAY = 5     # seconds
MAX_RETRIES = 3

# ─── Scan / analysis window ──────────────────────────────────────────────────
SCAN_INTERVAL_SECONDS  = 60    # kept for legacy display in /status
ANALYSIS_WINDOW_SECS   = 120   # 2-minute analysis window before each signal
ANALYSIS_POLLS         = 4     # number of scans spread across the window

# ─── Quotex WebSocket ────────────────────────────────────────────────────────
QUOTEX_WS_URI = "wss://ws2.po.market/socket.io/?EIO=4&transport=websocket"
QUOTEX_WS_ORIGIN = "https://qxbroker.com"
