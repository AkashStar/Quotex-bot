"""
pair_selector.py — Scans all configured pairs across multiple timeframes,
scores each one using the indicator confluence engine, and selects the
highest-confidence setup for signal generation.

Caching:
  - M1  → always fetched fresh (1-minute candles change every minute)
  - M5  → cached for 4 minutes  (candle only changes every 5 min)
  - M15 → cached for 12 minutes (candle only changes every 15 min)
This cuts API calls from 33 per cycle to 11, halving cycle time.
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Optional

import pandas as pd

from config import (
    PAIRS, OTC_PAIRS, LIVE_PAIRS,
    TIMEFRAMES, MIN_TIMEFRAMES_AGREE,
    MIN_STRENGTH_PCT, SCAN_INTERVAL_SECONDS,
    RSI_NEUTRAL_LOW, RSI_NEUTRAL_HIGH,
)
from indicators import analyse, AnalysisResult, Direction
from quotex_client import DataProvider
from utils import logger, now_pkt, fmt_pkt, clean_pair_name


# ─── Market-mode helpers ──────────────────────────────────────────────────────

def is_live_market_open() -> bool:
    """
    Informational: True when Quotex live forex market is open.
    (Mon 00:00 – Fri 21:00 UTC and Sun 22:00+ UTC)
    The scanner always runs over ALL pairs regardless of this flag —
    live pairs score lower naturally when the underlying market is thin.
    """
    now = datetime.now(timezone.utc)
    wd  = now.weekday()
    hr  = now.hour
    if wd == 5:
        return False
    if wd == 6:
        return hr >= 22
    if wd == 4 and hr >= 21:
        return False
    return True


def is_weekend() -> bool:
    return not is_live_market_open()


def market_mode_label() -> str:
    """Human-readable label for the current scanning mode."""
    live_status = "🟢 Live OPEN" if is_live_market_open() else "🔴 Live CLOSED"
    return f"{live_status} · Scanning all {len(PAIRS)} pairs (Live + OTC) · Best signal wins"


def get_active_pairs() -> list[str]:
    """Always return the full pair list — scanner picks the best regardless of type."""
    return list(PAIRS)

# ─── Cache TTLs (seconds) ─────────────────────────────────────────────────────
_CACHE_TTL: dict[str, float] = {
    "M1":  0,     # never cache — always fresh
    "M5":  360,   # 6 minutes  (M5 candle = 5 min; cache survives across cycles)
    "M15": 900,   # 15 minutes (M15 candle = 15 min; valid for 3+ cycles)
}


# ─── Stale-data detection ─────────────────────────────────────────────────────

def _is_stale_data(df: pd.DataFrame) -> bool:
    """
    Return True if candle data looks frozen/suspended (Quotex violation).
    Signals:
      • All close prices in the last 5 bars are identical  → zero movement
      • All volumes in the last 5 bars are zero            → no trading activity
    Either condition indicates the pair is likely suspended on Quotex.
    """
    if df is None or len(df) < 5:
        return False
    recent = df.tail(5)
    if recent["close"].nunique() == 1:
        return True
    if "volume" in recent.columns and (recent["volume"] > 0).sum() == 0:
        return True
    return False


# ─── Pair health / violation tracker ─────────────────────────────────────────

class PairHealthTracker:
    """
    Tracks consecutive data failures per pair and temporarily suspends pairs
    that appear to be in a Quotex 'violation' (unavailable / frozen).

    Rules:
      • 3 consecutive failures (no data OR stale/flat candles) → suspended
      • Suspended pairs are skipped from all scans
      • After COOLDOWN_SECS the pair is retried automatically
      • Newly suspended / recovered pairs are queued in `alerts` for Telegram
    """

    FAILURE_THRESHOLD = 3      # consecutive failures before suspension
    COOLDOWN_SECS     = 900    # 15-minute suspension window

    def __init__(self) -> None:
        from collections import defaultdict
        self._failures:   dict[str, int]   = defaultdict(int)
        self._suspended:  dict[str, float] = {}   # pair → suspended_at (monotonic)
        self.alerts: list[str] = []               # pending Telegram alert strings

    # ── Internal ──────────────────────────────────────────────────────────────

    def _check_cooldown(self, pair: str) -> None:
        """Expire cooldown for *pair* if enough time has passed."""
        if pair not in self._suspended:
            return
        if time.monotonic() - self._suspended[pair] >= self.COOLDOWN_SECS:
            del self._suspended[pair]
            self._failures[pair] = 0
            msg = f"✅ *{pair}* is back online — resuming signals."
            logger.info("🔄 %s cooldown expired — retrying.", pair)
            self.alerts.append(msg)

    # ── Public API ────────────────────────────────────────────────────────────

    def record_failure(self, pair: str, timeframe: str = "M1") -> None:
        """
        Call when a pair returns no data or stale candles.
        Only M1 failures count toward suspension — M5/M15 data can naturally
        look flat or be absent without the pair being in violation.
        """
        if timeframe != "M1":
            return   # ignore non-M1 failures — too noisy
        self._check_cooldown(pair)
        if pair in self._suspended:
            return   # already suspended
        self._failures[pair] += 1
        count = self._failures[pair]
        logger.warning(
            "⚠️ %s M1 data failure %d/%d", pair, count, self.FAILURE_THRESHOLD
        )
        if count >= self.FAILURE_THRESHOLD:
            self._suspended[pair] = time.monotonic()
            mins = self.COOLDOWN_SECS // 60
            msg = (
                f"🚫 *{pair}* suspended — {count} consecutive M1 data failures "
                f"(possible Quotex violation). Skipping for {mins} min."
            )
            logger.warning("🚫 %s suspended for %d min (violation suspected).", pair, mins)
            self.alerts.append(msg)

    def record_success(self, pair: str, timeframe: str = "M1") -> None:
        """Call when a pair returns valid fresh candles. Only M1 resets the counter."""
        if timeframe != "M1":
            return   # only M1 success clears the failure state
        was_suspended = pair in self._suspended
        self._check_cooldown(pair)
        if pair in self._suspended:
            return
        if self._failures.get(pair, 0) > 0:
            if was_suspended:
                msg = f"✅ *{pair}* is back online — resuming signals."
                self.alerts.append(msg)
            self._failures[pair] = 0

    def is_suspended(self, pair: str) -> bool:
        """Return True if *pair* is currently within its suspension window."""
        self._check_cooldown(pair)
        return pair in self._suspended

    def suspended_pairs(self) -> list[str]:
        """Return all currently suspended pairs."""
        return [p for p in list(self._suspended) if self.is_suspended(p)]

    def pop_alerts(self) -> list[str]:
        """Return and clear pending alert messages."""
        msgs, self.alerts = self.alerts, []
        return msgs


@dataclass
class PairScore:
    pair: str
    direction: Direction
    strength: float
    agreements: int
    active_indicators: int
    adx: float
    atr: float
    rsi: float
    timeframes_agree: int
    tf_results: dict[str, AnalysisResult]
    valid: bool

    @property
    def confluence_str(self) -> str:
        return f"{self.agreements}/{self.active_indicators}"


class PairSelector:
    """
    Scans all pairs, runs multi-timeframe analysis, returns best setup.
    M5/M15 candle data is cached to avoid redundant API calls every cycle.
    Pairs that consistently return no data or frozen/stale candles are
    automatically suspended by the PairHealthTracker (violation detection).
    """

    def __init__(self, provider: DataProvider):
        self.provider = provider
        self.health   = PairHealthTracker()
        # Cache: (pair, timeframe) → (DataFrame, fetched_at_unix)
        self._cache: dict[tuple[str, str], tuple[pd.DataFrame, float]] = {}

    # ─── Cached candle fetch ──────────────────────────────────────────────────

    async def _get_candles_cached(
        self, pair: str, timeframe: str
    ) -> Optional[pd.DataFrame]:
        """
        Return candles from cache if still fresh, else fetch and cache.
        Records health failures when data is missing or stale (violation).
        """
        ttl = _CACHE_TTL.get(timeframe, 0)
        key = (pair, timeframe)
        now = time.monotonic()

        if ttl > 0 and key in self._cache:
            df_cached, fetched_at = self._cache[key]
            age = now - fetched_at
            if age < ttl:
                logger.debug(
                    "Cache hit %s/%s (age=%.0fs ttl=%.0fs)",
                    pair, timeframe, age, ttl,
                )
                return df_cached

        # Fetch fresh
        df = await self.provider.get_candles(pair, timeframe)

        # ── Violation detection ───────────────────────────────────────────────
        # A real violation means ALL data sources returned nothing for M1.
        # Stale-close checks are NOT used here — third-party APIs (YF, TwelveData)
        # legitimately return repeated closes for OTC pairs during low-liquidity
        # periods, which would cause constant false suspensions.
        if df is None or df.empty:
            self.health.record_failure(pair, timeframe)
            return None

        # Good data — reset M1 failure counter
        self.health.record_success(pair, timeframe)
        if ttl > 0:
            self._cache[key] = (df, now)
        return df

    # ─── Analysis per pair+TF ─────────────────────────────────────────────────

    async def _analyse_pair_tf(
        self, pair: str, timeframe: str
    ) -> Optional[AnalysisResult]:
        try:
            df = await self._get_candles_cached(pair, timeframe)
            if df is None or len(df) < 50:
                return None
            return analyse(df)
        except Exception as exc:
            logger.warning("Analysis error %s/%s: %s", pair, timeframe, exc)
            return None

    async def _analyse_pair(self, pair: str) -> Optional[PairScore]:
        """
        Run multi-timeframe analysis for *pair*.
        Fetches M1 fresh; serves M5/M15 from cache when available.
        Returns PairScore if at least MIN_TIMEFRAMES_AGREE agree, else None.
        """
        results: dict[str, Optional[AnalysisResult]] = {}
        for tf in TIMEFRAMES:
            results[tf] = await self._analyse_pair_tf(pair, tf)

        valid_results = {
            tf: r for tf, r in results.items() if r is not None
        }

        if not valid_results:
            logger.debug("No valid data for %s", pair)
            return None

        # Count timeframes agreeing on direction
        buy_tfs  = [tf for tf, r in valid_results.items() if r.direction == "BUY"]
        sell_tfs = [tf for tf, r in valid_results.items() if r.direction == "SELL"]

        if len(buy_tfs) >= len(sell_tfs):
            dominant_dir: Direction = "BUY"
            agreeing_tfs = buy_tfs
        else:
            dominant_dir = "SELL"
            agreeing_tfs = sell_tfs

        if len(agreeing_tfs) < MIN_TIMEFRAMES_AGREE:
            logger.debug(
                "%s: only %d/%d TFs agree — skipping",
                pair, len(agreeing_tfs), MIN_TIMEFRAMES_AGREE
            )
            return None

        agreeing_analyses = [valid_results[tf] for tf in agreeing_tfs]
        avg_strength    = sum(r.strength   for r in agreeing_analyses) / len(agreeing_analyses)
        avg_adx         = sum(r.adx        for r in agreeing_analyses) / len(agreeing_analyses)
        avg_atr         = sum(r.atr        for r in agreeing_analyses) / len(agreeing_analyses)
        avg_rsi         = sum(r.rsi        for r in agreeing_analyses) / len(agreeing_analyses)
        total_agreements = sum(r.agreements        for r in agreeing_analyses)
        total_active     = sum(r.active_indicators for r in agreeing_analyses)

        # ── RSI momentum gate ────────────────────────────────────────────────────
        # Skip signals where RSI is in the flat neutral zone — price is drifting
        # sideways with no clear momentum.  Only trade when RSI shows a real push.
        if RSI_NEUTRAL_LOW <= avg_rsi <= RSI_NEUTRAL_HIGH:
            logger.debug(
                "%s: RSI %.1f in neutral zone (%.0f–%.0f) — no momentum, skipping",
                pair, avg_rsi, RSI_NEUTRAL_LOW, RSI_NEUTRAL_HIGH,
            )
            return None

        # ── Quality gate: MAJORITY of agreeing timeframes must be individually valid ─
        # Requires more than half of the agreeing TFs to independently pass ADX,
        # strength, and indicator-agreement checks — one weak TF can't block a
        # genuinely strong setup, but one strong TF also can't carry two weak ones.
        n_valid      = sum(1 for r in agreeing_analyses if r.valid)
        majority_valid = n_valid >= max(1, (len(agreeing_analyses) + 1) // 2)

        return PairScore(
            pair=pair,
            direction=dominant_dir,
            strength=round(avg_strength, 1),
            agreements=total_agreements,
            active_indicators=total_active,
            adx=round(avg_adx, 2),
            atr=round(avg_atr, 6),
            rsi=round(avg_rsi, 1),
            timeframes_agree=len(agreeing_tfs),
            tf_results=valid_results,
            valid=majority_valid and avg_strength >= MIN_STRENGTH_PCT,
        )

    # ─── Core scan engine ─────────────────────────────────────────────────────

    async def _scan_pairs(self, pairs: list[str], label: str = "") -> list[PairScore]:
        """
        Scan the given *pairs* list and return all valid PairScores sorted by
        strength.  Suspended pairs are automatically excluded.
        """
        suspended = self.health.suspended_pairs()
        active    = [p for p in pairs if p not in suspended]

        if not active:
            logger.warning("All pairs in %s scan are suspended — nothing to scan.", label or "this")
            return []

        if len(active) < len(pairs):
            skipped = [p for p in pairs if p in suspended]
            logger.warning("🚫 Skipping suspended: %s", ", ".join(skipped))

        logger.info("🔍 Scanning %d %s pairs at %s", len(active), label, fmt_pkt())

        sem = asyncio.Semaphore(4)

        async def bounded(pair: str):
            async with sem:
                return await self._analyse_pair(pair)

        tasks  = [bounded(p) for p in active]
        scores = await asyncio.gather(*tasks, return_exceptions=True)

        valid_scores: list[PairScore] = []
        for pair, score in zip(active, scores):
            if isinstance(score, Exception):
                logger.warning("Exception scanning %s: %s", pair, score)
            elif score is not None and score.valid:
                valid_scores.append(score)
                logger.info(
                    "  ✅ %s | %s | Str:%.1f%% | ADX:%.1f | TFs:%d/%d",
                    pair, score.direction, score.strength,
                    score.adx, score.timeframes_agree, len(TIMEFRAMES),
                )
            else:
                logger.debug("  ⛔ %s — no valid signal", pair)

        valid_scores.sort(key=lambda s: s.strength, reverse=True)
        logger.info("%s scan: %d/%d qualify", label or "Pair", len(valid_scores), len(active))
        return valid_scores

    # ─── Public scan entry point ───────────────────────────────────────────────

    async def scan_all_pairs(self) -> list[PairScore]:
        """
        Always scan ALL pairs — both Live and OTC — simultaneously.
        The pair with the highest confluence score wins, regardless of type.
        Live pairs naturally score lower when their underlying market is thin
        (weekends, off-hours), so OTC wins automatically without any hard rule.
        """
        logger.info(
            "🔍 Scanning ALL %d pairs (Live + OTC) at %s | %s",
            len(PAIRS), fmt_pkt(), market_mode_label(),
        )
        return await self._scan_pairs(PAIRS, label="All")

    async def select_best_pair(self) -> Optional[PairScore]:
        scores = await self.scan_all_pairs()

        if scores:
            best = scores[0]
            logger.info(
                "🏆 Best pair selected: %s | %s | %.1f%% strength",
                best.pair, best.direction, best.strength,
            )
            return best

        # ── Fallback: force-pick strongest available pair so signals never stop ──
        logger.info("No pair met threshold — force-picking strongest available.")
        suspended = self.health.suspended_pairs()
        pool = [p for p in PAIRS if p not in suspended]

        all_scores: list[PairScore] = []
        for pair in pool:
            result = await self._analyse_pair(pair)
            if result is not None:
                result = PairScore(
                    pair=result.pair,
                    direction=result.direction,
                    strength=result.strength,
                    agreements=result.agreements,
                    active_indicators=result.active_indicators,
                    adx=result.adx,
                    atr=result.atr,
                    rsi=result.rsi,
                    timeframes_agree=result.timeframes_agree,
                    tf_results=result.tf_results,
                    valid=True,
                )
                all_scores.append(result)

        if not all_scores:
            logger.info("Force-pick also returned nothing — skipping cycle.")
            return None

        all_scores.sort(key=lambda s: s.strength, reverse=True)
        best = all_scores[0]
        logger.info(
            "🏆 Force-pick: %s | %s | %.1f%%", best.pair, best.direction, best.strength,
        )
        return best
