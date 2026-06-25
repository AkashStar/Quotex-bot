"""
telegram_bot.py — Main entry point.

Wires together:
  • python-telegram-bot 20.x (command handlers, broadcast)
  • PairSelector (multi-timeframe confluence scanner)
  • SignalGenerator (full signal lifecycle)
  • StatsTracker (persistent win/loss/P&L)
  • DataProvider (Quotex WS → TwelveData → AV → Finnhub)

Run: python telegram_bot.py
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
import sys
import time as _time
from typing import Optional

from telegram import Update, Bot
from telegram.constants import ParseMode
from telegram.ext import (
    Application,
    CommandHandler,
    ContextTypes,
)
from telegram.error import TelegramError

from config import (
    TELEGRAM_BOT_TOKEN,
    TELEGRAM_CHAT_ID,
    TELEGRAM_CHANNEL_ID,
    PAIRS,
    PRIMARY_TIMEFRAME,
    SCAN_INTERVAL_SECONDS,
    ANALYSIS_WINDOW_SECS,
    ANALYSIS_POLLS,
    DEFAULT_STAKE,
    STATS_FILE,
    MIN_POLL_CONSISTENCY,
)
from quotex_client import DataProvider
from pair_selector import PairSelector, market_mode_label, is_live_market_open
from signal_generator import SignalGenerator
from tracker import StatsTracker
from utils import logger, now_pkt, fmt_pkt, clean_pair_name, risk_label

# ─── Subscriber list ─────────────────────────────────────────────────────────
SUBSCRIBERS_FILE = "subscribers.json"


def load_subscribers() -> set[str]:
    if os.path.exists(SUBSCRIBERS_FILE):
        try:
            with open(SUBSCRIBERS_FILE) as f:
                return set(json.load(f))
        except Exception:
            pass
    subs = set()
    if TELEGRAM_CHAT_ID:
        subs.add(TELEGRAM_CHAT_ID)
    if TELEGRAM_CHANNEL_ID:
        subs.add(TELEGRAM_CHANNEL_ID)
    return subs


def save_subscribers(subs: set[str]) -> None:
    try:
        with open(SUBSCRIBERS_FILE, "w") as f:
            json.dump(list(subs), f, indent=2)
    except Exception as exc:
        logger.error("Failed to save subscribers: %s", exc)


subscribers: set[str] = load_subscribers()


# ─── Channel list (admin-managed, persistent) ─────────────────────────────────
CHANNELS_FILE = "channels.json"


def load_channels() -> dict[str, str]:
    """Load channels dict: {channel_id: label}"""
    if os.path.exists(CHANNELS_FILE):
        try:
            with open(CHANNELS_FILE) as f:
                data = json.load(f)
                if isinstance(data, dict):
                    return data
                # legacy list format
                return {str(c): str(c) for c in data}
        except Exception:
            pass
    # Pre-seed from env if set
    ch: dict[str, str] = {}
    if TELEGRAM_CHANNEL_ID:
        ch[TELEGRAM_CHANNEL_ID] = TELEGRAM_CHANNEL_ID
    return ch


def save_channels(ch: dict[str, str]) -> None:
    try:
        with open(CHANNELS_FILE, "w") as f:
            json.dump(ch, f, indent=2)
    except Exception as exc:
        logger.error("Failed to save channels: %s", exc)


channels: dict[str, str] = load_channels()   # {channel_id: label}


# ─── Admin check ──────────────────────────────────────────────────────────────

def _is_admin(update: Update) -> bool:
    """True only if the message comes from the owner (TELEGRAM_CHAT_ID)."""
    uid = str(update.effective_user.id) if update.effective_user else ""
    cid = str(update.effective_chat.id) if update.effective_chat else ""
    return uid == TELEGRAM_CHAT_ID or cid == TELEGRAM_CHAT_ID

# ─── Global shared state ──────────────────────────────────────────────────────
provider = DataProvider()
tracker = StatsTracker(STATS_FILE)
selector: Optional[PairSelector] = None
generator: Optional[SignalGenerator] = None
bot_app: Optional[Application] = None
scan_task: Optional[asyncio.Task] = None
_running = True
_last_market_mode: Optional[bool] = None   # True = live, False = OTC


# ─── Broadcast helper ─────────────────────────────────────────────────────────

async def broadcast(text: str, parse_mode: str = ParseMode.MARKDOWN) -> None:
    """Send *text* to all subscribers AND all admin-added channels."""
    if bot_app is None:
        logger.warning("bot_app not ready — skipping broadcast")
        return

    targets: set[str] = set(subscribers)
    if TELEGRAM_CHAT_ID:
        targets.add(TELEGRAM_CHAT_ID)
    # Add every admin-registered channel
    targets.update(channels.keys())

    for chat_id in targets:
        try:
            await bot_app.bot.send_message(
                chat_id=chat_id,
                text=text,
                parse_mode=parse_mode,
            )
        except TelegramError as exc:
            logger.warning("Telegram send error to %s: %s", chat_id, exc)


# ─── Command handlers ─────────────────────────────────────────────────────────

async def cmd_start(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    name = user.first_name if user else "Trader"
    msg = (
        f"👋 *Welcome, {name}!*\n\n"
        f"🤖 *Advanced Quotex Signal Bot*\n"
        f"📡 Multi-API • 20+ Indicators • Auto Pair Selection\n\n"
        f"I scan *{len(PAIRS)} OTC pairs* every minute using:\n"
        f"• RSI, MACD, Stoch, Bollinger, EMA, ADX\n"
        f"• Williams %R, CCI, SAR, ATR, OBV\n"
        f"• Chart patterns, Candlestick analysis\n"
        f"• Multi-timeframe (M1/M5/M15) confirmation\n\n"
        f"📊 Use /help to see all commands\n"
        f"🟢 Bot is running — signals will arrive automatically!"
    )
    await update.message.reply_text(msg, parse_mode=ParseMode.MARKDOWN)


async def cmd_help(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    admin = _is_admin(update)
    msg = (
        "📋 *BOT COMMANDS*\n"
        "─────────────────────\n"
        "/start          — Welcome message\n"
        "/help           — This help menu\n"
        "/status         — Bot health & data sources\n"
        "/signal         — Force immediate scan & signal\n"
        "/subscribe      — Add this chat to broadcasts\n"
        "/unsubscribe    — Remove this chat from broadcasts\n"
        "/stats          — Win/loss statistics\n"
        "/pairs          — List all monitored pairs\n"
        "/settings       — Current bot configuration\n"
    )
    if admin:
        msg += (
            "\n"
            "👑 *ADMIN — CHANNEL MANAGEMENT*\n"
            "─────────────────────\n"
            "/addchannel `<id>`    — Add a channel (bot must be admin there)\n"
            "/removechannel `<id>` — Remove a channel\n"
            "/channels             — List all registered channels\n"
            "\n"
            "_Tip: channel IDs look like_ `-100xxxxxxxxxx`\n"
            "_Make sure the bot is admin in the channel first!_"
        )
    await update.message.reply_text(msg, parse_mode=ParseMode.MARKDOWN)


async def cmd_status(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    tf_status = "✅ Running" if scan_task and not scan_task.done() else "⚠️ Stopped"
    s = tracker.get_stats()
    msg = (
        f"🤖 *BOT STATUS*\n"
        f"─────────────────────\n"
        f"🕐 Time       : {fmt_pkt()}\n"
        f"🔄 Scanner    : {tf_status}\n"
        f"📡 Sources    : Quotex → TwelveData → AV → Finnhub\n"
        f"📊 Signals    : {s['total_signals']}\n"
        f"🎯 Win Rate   : {s['win_rate']}%\n"
        f"💰 P&L        : ${s['pnl']:.2f}\n"
        f"👥 Subscribers: {len(subscribers)}\n"
        f"📢 Channels   : {len(channels)}\n"
    )
    await update.message.reply_text(msg, parse_mode=ParseMode.MARKDOWN)


async def cmd_signal(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Force an immediate scan and signal generation."""
    await update.message.reply_text(
        "🔍 *Forcing immediate scan...*", parse_mode=ParseMode.MARKDOWN
    )
    try:
        score = await selector.select_best_pair()
        if score is None:
            await update.message.reply_text(
                "⚠️ No qualifying pair found right now. Try again in a minute.",
                parse_mode=ParseMode.MARKDOWN,
            )
            return
        # Run cycle (will broadcast to all subscribers)
        asyncio.create_task(generator.run_signal_cycle(score))
    except Exception as exc:
        logger.error("Force signal error: %s", exc)
        await update.message.reply_text(f"❌ Error: {exc}")


async def cmd_subscribe(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    cid = str(update.effective_chat.id)
    if cid in subscribers:
        await update.message.reply_text("✅ You are already subscribed!")
    else:
        subscribers.add(cid)
        save_subscribers(subscribers)
        await update.message.reply_text(
            "✅ *Subscribed!* You will now receive all signals.",
            parse_mode=ParseMode.MARKDOWN,
        )


async def cmd_unsubscribe(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    cid = str(update.effective_chat.id)
    if cid in subscribers:
        subscribers.discard(cid)
        save_subscribers(subscribers)
        await update.message.reply_text("✅ Unsubscribed. You won't receive signals anymore.")
    else:
        await update.message.reply_text("ℹ️ You were not subscribed.")


async def cmd_stats(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    msg = tracker.build_stats_message()
    await update.message.reply_text(msg, parse_mode=ParseMode.MARKDOWN)


async def cmd_pairs(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    lines = ["📊 *MONITORED PAIRS*", "─────────────────────"]
    for i, p in enumerate(PAIRS, 1):
        lines.append(f"{i:2}. `{p}`")
    lines.append(f"\n_Scanned every {SCAN_INTERVAL_SECONDS}s_")
    await update.message.reply_text("\n".join(lines), parse_mode=ParseMode.MARKDOWN)


async def cmd_addchannel(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Admin only — add a Telegram channel to the broadcast list."""
    if not _is_admin(update):
        await update.message.reply_text("⛔ This command is for the bot admin only.")
        return

    args = ctx.args
    if not args:
        await update.message.reply_text(
            "❌ Usage: `/addchannel -100xxxxxxxxxx`\n\n"
            "_Make sure the bot is already an admin in that channel._",
            parse_mode=ParseMode.MARKDOWN,
        )
        return

    channel_id = args[0].strip()

    # Validate the bot can actually reach the channel
    try:
        chat = await bot_app.bot.get_chat(channel_id)
        label = chat.title or channel_id
    except TelegramError as exc:
        await update.message.reply_text(
            f"❌ Could not reach `{channel_id}`.\n\n"
            f"Make sure:\n"
            f"• The ID is correct (e.g. `-100xxxxxxxxxx`)\n"
            f"• The bot is added as an *admin* in the channel\n\n"
            f"Error: `{exc}`",
            parse_mode=ParseMode.MARKDOWN,
        )
        return

    if channel_id in channels:
        await update.message.reply_text(
            f"✅ *{label}* is already registered.\n`{channel_id}`",
            parse_mode=ParseMode.MARKDOWN,
        )
        return

    channels[channel_id] = label
    save_channels(channels)
    logger.info("Channel added: %s (%s)", channel_id, label)

    await update.message.reply_text(
        f"✅ *Channel added successfully!*\n\n"
        f"📢 *{label}*\n"
        f"🆔 `{channel_id}`\n\n"
        f"All future signals will now be broadcast to this channel automatically.",
        parse_mode=ParseMode.MARKDOWN,
    )


async def cmd_removechannel(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Admin only — remove a channel from the broadcast list."""
    if not _is_admin(update):
        await update.message.reply_text("⛔ This command is for the bot admin only.")
        return

    args = ctx.args
    if not args:
        await update.message.reply_text(
            "❌ Usage: `/removechannel -100xxxxxxxxxx`",
            parse_mode=ParseMode.MARKDOWN,
        )
        return

    channel_id = args[0].strip()
    if channel_id not in channels:
        await update.message.reply_text(
            f"⚠️ Channel `{channel_id}` is not in the list.\n"
            f"Use /channels to see registered channels.",
            parse_mode=ParseMode.MARKDOWN,
        )
        return

    label = channels.pop(channel_id)
    save_channels(channels)
    logger.info("Channel removed: %s (%s)", channel_id, label)

    await update.message.reply_text(
        f"✅ *Removed:* {label}\n`{channel_id}`\n\n"
        f"This channel will no longer receive signals.",
        parse_mode=ParseMode.MARKDOWN,
    )


async def cmd_channels(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Admin only — list all registered channels."""
    if not _is_admin(update):
        await update.message.reply_text("⛔ This command is for the bot admin only.")
        return

    if not channels:
        await update.message.reply_text(
            "📭 *No channels registered yet.*\n\n"
            "Use `/addchannel -100xxxxxxxxxx` to add one.\n"
            "_Make sure the bot is admin in the channel first._",
            parse_mode=ParseMode.MARKDOWN,
        )
        return

    lines = ["📢 *REGISTERED CHANNELS*", "─────────────────────"]
    for i, (cid, label) in enumerate(channels.items(), 1):
        lines.append(f"{i}. *{label}*\n    `{cid}`")
    lines.append(f"\n_Total: {len(channels)} channel(s) — signals sent to all automatically._")

    await update.message.reply_text("\n".join(lines), parse_mode=ParseMode.MARKDOWN)


async def cmd_settings(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
    from config import (
        RSI_PERIOD, MACD_FAST, MACD_SLOW, BB_PERIOD,
        ADX_PERIOD, MIN_STRENGTH_PCT, MIN_INDICATOR_AGREEMENTS,
        MIN_TIMEFRAMES_AGREE, TIMEFRAMES,
    )
    msg = (
        "⚙️ *BOT SETTINGS*\n"
        "─────────────────────\n"
        f"🌐 Market Mode   : {market_mode_label()}\n"
        f"⏳ Timeframes    : {', '.join(TIMEFRAMES)}\n"
        f"🕐 Signal TF     : {PRIMARY_TIMEFRAME}\n"
        f"⏱ Analysis      : {ANALYSIS_POLLS} polls × {ANALYSIS_WINDOW_SECS // ANALYSIS_POLLS}s\n"
        f"💰 Stake         : ${DEFAULT_STAKE:.2f}\n"
        f"─────────────────────\n"
        f"📈 RSI Period    : {RSI_PERIOD}\n"
        f"📈 MACD          : {MACD_FAST}/{MACD_SLOW}\n"
        f"📈 BB Period     : {BB_PERIOD}\n"
        f"📈 ADX Period    : {ADX_PERIOD}\n"
        f"─────────────────────\n"
        f"🎯 Min Strength  : {MIN_STRENGTH_PCT}%\n"
        f"🎯 Min Agreements: {MIN_INDICATOR_AGREEMENTS}\n"
        f"🎯 Min TFs Agree : {MIN_TIMEFRAMES_AGREE}\n"
    )
    await update.message.reply_text(msg, parse_mode=ParseMode.MARKDOWN)


# ─── Candle-boundary timing ───────────────────────────────────────────────────

SIGNAL_LEAD_SECS = 15   # send signal this many seconds before candle opens

def _secs_until_signal_fire() -> float:
    """
    Return seconds to sleep so the signal fires exactly SIGNAL_LEAD_SECS
    before the next UTC minute boundary (i.e. at HH:MM:45 for a 15-s lead).

    Examples
    --------
    Current second :20  →  wait 25 s  →  fire at :45  →  candle opens at :00
    Current second :50  →  wait 55 s  →  fire at :45 of NEXT minute
    Current second :44  →  wait  1 s  →  fire at :45
    Current second :46  →  wait 59 s  →  fire at :45 of NEXT minute
    """
    secs_in   = _time.time() % 60                   # elapsed seconds in this minute
    fire_at   = 60 - SIGNAL_LEAD_SECS               # :45 within the minute
    remaining = fire_at - secs_in
    if remaining <= 0:
        remaining += 60                             # already past :45 — aim for next minute
    return remaining


def _next_candle_open_pkt() -> str:
    """
    Return the next UTC minute boundary formatted as HH:MM PKT.
    This is the candle the user should enter the trade on.
    """
    from datetime import datetime, timezone
    import pytz
    now_utc       = _time.time()
    secs_in       = now_utc % 60
    next_open_utc = now_utc + (60 - secs_in)
    dt_utc        = datetime.fromtimestamp(next_open_utc, tz=timezone.utc)
    dt_pkt        = dt_utc.astimezone(pytz.timezone("Asia/Karachi"))
    return dt_pkt.strftime("%H:%M")


# ─── 2-Minute analysis window ─────────────────────────────────────────────────

async def _analyse_and_pick(
    window_secs: int = ANALYSIS_WINDOW_SECS,
    polls: int       = ANALYSIS_POLLS,
) -> "Optional[PairScore]":
    """
    Run `polls` scans spread evenly across `window_secs`, then return the
    pair with the highest combined score (frequency × average strength).

    This ensures the chosen pair is *consistently* strong over 2 minutes,
    not just a one-off spike.
    """
    from collections import defaultdict
    from pair_selector import PairScore

    interval: float              = window_secs / polls
    freq: dict[str, int]         = defaultdict(int)
    total_str: dict[str, float]  = defaultdict(float)
    latest: dict[str, "PairScore"] = {}

    for i in range(polls):
        if i > 0:
            logger.debug("Analysis: waiting %.0fs before poll %d/%d…", interval, i + 1, polls)
            await asyncio.sleep(interval)

        if not _running:
            break

        try:
            score = await selector.select_best_pair()
            if score:
                freq[score.pair]      += 1
                total_str[score.pair] += score.strength
                latest[score.pair]     = score
                logger.info(
                    "🔍 Poll %d/%d → %s %s %.1f%%",
                    i + 1, polls, score.pair, score.direction, score.strength,
                )
            else:
                logger.info("🔍 Poll %d/%d → no qualifying pair", i + 1, polls)
        except Exception as exc:
            logger.warning("Analysis poll %d error: %s", i + 1, exc)

        # ── Broadcast any violation / recovery alerts queued by health tracker ─
        for alert_msg in selector.health.pop_alerts():
            logger.warning("VIOLATION ALERT: %s", alert_msg)
            await broadcast(f"⚠️ *MARKET ALERT*\n{alert_msg}")

    if not latest:
        return None

    # Weight = appearances × average_strength — rewards both consistency & strength
    winner = max(latest, key=lambda p: freq[p] * (total_str[p] / freq[p]))
    avg_str = total_str[winner] / freq[winner]

    # ── Poll-consistency gate ─────────────────────────────────────────────────
    # Only fire if the winner appeared in ≥ MIN_POLL_CONSISTENCY polls.
    # A pair that spikes once but disappears is noise — not a tradeable setup.
    if freq[winner] < MIN_POLL_CONSISTENCY:
        logger.info(
            "🚫 %s appeared only %d/%d polls (need %d) — not consistent enough, skipping.",
            winner, freq[winner], polls, MIN_POLL_CONSISTENCY,
        )
        return None
    # ─────────────────────────────────────────────────────────────────────────

    logger.info(
        "✅ Best pair → %s %s | appeared %d/%d polls | avg strength %.1f%%",
        winner, latest[winner].direction, freq[winner], polls, avg_str,
    )
    return latest[winner]


# ─── Auto-scan loop ───────────────────────────────────────────────────────────

async def scan_loop() -> None:
    """
    2-minute analysis loop.

    Each cycle:
      1. Poll all pairs 4 times across 2 minutes (every ~30 s).
      2. Pick the pair that appears most consistently with highest strength.
      3. Fire the signal as a background task so the loop never blocks.
      4. Repeat immediately — the next 2-minute analysis window begins.
    """
    global _running
    logger.info("🚀 Scan loop started at %s", fmt_pkt())
    await broadcast(
        "🟢 *Quotex Signal Bot STARTED*\n"
        f"📡 {market_mode_label()}\n"
        f"⏱ 2-min analysis · {ANALYSIS_POLLS} polls × {ANALYSIS_WINDOW_SECS // ANALYSIS_POLLS}s\n"
        f"🕐 {fmt_pkt()}"
    )

    while _running:
        logger.info("📊 2-min analysis window started at %s", fmt_pkt())

        # ── Auto-switch notification when market mode changes ─────────────────
        global _last_market_mode
        current_live = is_live_market_open()
        if _last_market_mode is not None and current_live != _last_market_mode:
            if current_live:
                msg = (
                    "🟢 *Quotex Live Market OPENED*\n"
                    "Live forex pairs are now active.\n"
                    "Bot continues scanning *all pairs* — best signal wins!\n"
                    f"🕐 {fmt_pkt()}"
                )
                logger.info("🟢 Quotex live market opened")
            else:
                msg = (
                    "🔴 *Quotex Live Market CLOSED*\n"
                    "Live forex session ended — OTC pairs will dominate.\n"
                    "Bot continues scanning *all pairs* — best signal wins!\n"
                    f"🕐 {fmt_pkt()}"
                )
                logger.info("🔴 Quotex live market closed")
            await broadcast(msg)
        _last_market_mode = current_live
        # ─────────────────────────────────────────────────────────────────────

        try:
            score = await _analyse_and_pick()

            if not _running:
                break

            if score is not None:
                # Wait until exactly 15 s before the next candle open (:45 of the minute)
                wait = _secs_until_signal_fire()
                logger.info(
                    "⏳ Analysis done → waiting %.1fs to fire signal at :45 (15s before candle)",
                    wait,
                )
                await asyncio.sleep(wait)

                if not _running:
                    break

                candle_time = _next_candle_open_pkt()
                asyncio.create_task(
                    generator.run_signal_cycle(score, candle_open_time=candle_time)
                )
                logger.info(
                    "🚀 Signal fired → %s %s | candle opens %s (T-15s)",
                    score.pair, score.direction, candle_time,
                )
            else:
                logger.info("⚠️ No qualifying pair after 2-min analysis — retrying…")

        except asyncio.CancelledError:
            logger.info("Scan loop cancelled.")
            break
        except Exception as exc:
            logger.error("Scan loop error: %s", exc, exc_info=True)
            await asyncio.sleep(10)

    logger.info("Scan loop exited.")


# ─── Application bootstrap ────────────────────────────────────────────────────

async def post_init(application: Application) -> None:
    """Called once after the bot is initialised — guarded against duplicate calls."""
    global bot_app, selector, generator, scan_task

    bot_app = application

    # Guard: if a scan loop is already alive, do not start another one.
    if scan_task is not None and not scan_task.done():
        logger.warning("post_init called again — scan loop already running, skipping duplicate.")
        return

    logger.info("Bot initialised. Starting components…")

    selector = PairSelector(provider)
    generator = SignalGenerator(
        provider=provider,
        tracker=tracker,
        send_fn=broadcast,
        timeframe=PRIMARY_TIMEFRAME,
        stake=DEFAULT_STAKE,
    )

    scan_task = asyncio.create_task(scan_loop())
    logger.info("Components ready. Scan loop running.")


async def post_shutdown(application: Application) -> None:
    """Graceful shutdown."""
    global _running, scan_task
    _running = False
    if scan_task:
        scan_task.cancel()
        try:
            await scan_task
        except asyncio.CancelledError:
            pass
    await provider.quotex.disconnect()
    logger.info("Bot shut down cleanly at %s", fmt_pkt())


# ─── Main ─────────────────────────────────────────────────────────────────────

def main() -> None:
    if not TELEGRAM_BOT_TOKEN:
        print("❌ TELEGRAM_BOT_TOKEN is not set in .env — cannot start.")
        sys.exit(1)

    logger.info("=" * 60)
    logger.info("  Advanced Quotex Signal Bot — starting up")
    logger.info("  Time: %s", fmt_pkt())
    logger.info("  Pairs: %d | TF: %s | Stake: $%.2f",
                len(PAIRS), PRIMARY_TIMEFRAME, DEFAULT_STAKE)
    logger.info("=" * 60)

    app = (
        Application.builder()
        .token(TELEGRAM_BOT_TOKEN)
        .post_init(post_init)
        .post_shutdown(post_shutdown)
        .build()
    )

    # Register command handlers
    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("help", cmd_help))
    app.add_handler(CommandHandler("status", cmd_status))
    app.add_handler(CommandHandler("signal", cmd_signal))
    app.add_handler(CommandHandler("subscribe", cmd_subscribe))
    app.add_handler(CommandHandler("unsubscribe", cmd_unsubscribe))
    app.add_handler(CommandHandler("stats", cmd_stats))
    app.add_handler(CommandHandler("pairs", cmd_pairs))
    app.add_handler(CommandHandler("settings", cmd_settings))
    # Admin — channel management
    app.add_handler(CommandHandler("addchannel", cmd_addchannel))
    app.add_handler(CommandHandler("removechannel", cmd_removechannel))
    app.add_handler(CommandHandler("channels", cmd_channels))

    # Run the bot (blocks until Ctrl+C)
    logger.info("Starting polling…")
    app.run_polling(
        allowed_updates=Update.ALL_TYPES,
        drop_pending_updates=True,
    )


if __name__ == "__main__":
    main()
