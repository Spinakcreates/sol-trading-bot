#!/usr/bin/env python3
"""
Hyperliquid SOL-PERP Trading Bot
Production single-file build for Railway deployment
"""

import os
import sys
import json
import time
import random
import logging
import asyncio
import hashlib
from math import floor, ceil
from datetime import datetime
from decimal import Decimal
from typing import Optional, List, Dict, Any, Union
from functools import wraps
from collections import deque

import requests
from eth_account import Account
from eth_account.messages import encode_defunct
from dotenv import load_dotenv

# === LOAD ENVIRONMENT ===
load_dotenv()

# === LOGGING SETUP ===
LOG_FMT = "[%(asctime)s] %(levelname)-7s │ %(message)s"
logging.basicConfig(format=LOG_FMT, datefmt="%H:%M:%S", stream=sys.stdout)
logger = logging.getLogger("hybot")
logger.setLevel(logging.INFO)

# Suppress noisy libs
for _lib in ["urllib3", "telegram", "engineio"]:
    logging.getLogger(_lib).setLevel(logging.WARNING)

# =============================================================================
# CONSTANTS FROM ENVIRONMENT
# =============================================================================

BOT_VERSION = "2.0.1-railway"

USE_TESTNET = os.getenv("HL_USE_TESTNET", "true").lower()[0] in ("t", "y", "1")
API_BASE = "https://api.hyperliquid-testnet.xyz" if USE_TESTNET else "https://api.hyperliquid.xyz"

PRIVATE_KEY = os.getenv("PRIVATE_KEY", "")
TELEGRAM_TOKEN = os.getenv("TELEGRAM_TOKEN") or os.getenv("TG_BOT_TOKEN") or ""
CHAT_ID_STR = os.getenv("CHAT_ID") or os.getenv("OWNER_ID") or "0"
AUTHORIZED_CSV = os.getenv("AUTHORIZED_USERS") or os.getenv("WHITELIST_IDS") or ""

# Admin Chat ID for proactive alerts
ADMIN_CHAT_ID = int(CHAT_ID_STR) if CHAT_ID_STR.isdigit() else None

# === DEFAULTS ===
SOL_COIN = "@142"
SOL_DISPLAY = "SOL-PERP"
DEFAULT_LEVERAGE = 5
RISK_PERCENT = 0.02

RSI_PERIOD = 14
EMA_FAST = 9
EMA_SLOW = 21
CANDLE_INTERVAL = "15m"
MIN_CANDLES = EMA_SLOW + 5

SLIPPAGE_BPS = 50
RETRY_COUNT = 3
RETRY_DELAY = 1.5

ALERT_QUEUE_LEN = 50


# =============================================================================
# WALLET DERIVATION
# =============================================================================

def derive_wallet(pk_hex: str) -> tuple[str, Account]:
    """Derive Ethereum address from private key."""
    pk_clean = pk_hex.replace("0x", "").strip()
    acct = Account.from_key(pk_clean)
    return acct.address, acct


WALLET_ADDRESS, ACCOUNT_OBJ = derive_wallet(PRIVATE_KEY) if PRIVATE_KEY else ("", None)
if WALLET_ADDRESS:
    logger.info(f"Wallet initialized: {WALLET_ADDRESS[:8]}...{WALLET_ADDRESS[-6:]}")


# =============================================================================
# AUTHORIZATION HELPERS
# =============================================================================

AUTHORIZED_SET = set()
if CHAT_ID_STR.isdigit():
    AUTHORIZED_SET.add(int(CHAT_ID_STR))
for uid in AUTHORIZED_CSV.split(","):
    u = uid.strip()
    if u.isdigit():
        AUTHORIZED_SET.add(int(u))


def is_authorized(user_id: int) -> bool:
    return user_id in AUTHORIZED_SET


def require_auth(func):
    """Decorator to enforce whitelist check on Telegram handlers."""
    @wraps(func)
    async def wrapper(update, context, *args, **kwargs):
        uid = update.effective_user.id
        if not is_authorized(uid):
            username = update.effective_user.username or uid
            logger.warning(f"Unauthorized access denied for user: {username}")
            await update.message.reply_text(
                "❌ *Access Denied*\n\nYour Telegram ID is not whitelisted.\nContact the administrator.",
                parse_mode="Markdown"
            )
            return
        return await func(update, context, *args, **kwargs)
    return wrapper


# =============================================================================
# MATHEMATICAL UTILITIES
# =============================================================================

def safe_div(a: float, b: float, default: float = 0.0) -> float:
    """Safe division preventing divide-by-zero."""
    return a / b if b != 0 else default


def truncate_to(val: float, decimals: int) -> float:
    """Truncate float to specified decimal places without rounding."""
    factor = 10 ** decimals
    return int(val * factor) / factor


def round_to_tick(val: float, tick_size: float) -> float:
    """Snap value to nearest valid tick increment."""
    if tick_size <= 0:
        return val
    steps = round(val / tick_size)
    precision = max(0, ceil(-Decimal(str(tick_size)).as_tuple().exponent))
    return round(steps * tick_size, precision)


# =============================================================================
# NETWORK RETRY WRAPPER
# =============================================================================

async def retry_request(
    method: str,
    url: string,
    *,
    payload: Optional[dict] = None,
    retries: int = RETRY_COUNT,
    delay: float = RETRY_DELAY
) -> Optional[Any]:
    """
    HTTP request with exponential backoff retry logic.
    Returns parsed JSON or None on exhausted failure.
    """
    for attempt in range(1, retries + 1):
        wait = delay * (1.6 ** (attempt - 1))

        try:
            loop = asyncio.get_event_loop()
            if method.upper() == "GET":
                resp = await loop.run_in_executor(
                    None, 
                    lambda: requests.get(url, timeout=12)
                )
            else:
                resp = await loop.run_in_executor(
                    None,
                    lambda: requests.post(url, json=payload, timeout=12)
                )

            if resp.status_code >= 500:
                raise ConnectionError(f"Server error {resp.status_code}")

            data = resp.json()
            return data

        except (requests.RequestException, ConnectionError, json.JSONDecodeError) as e:
            if attempt == retries:
                logger.error(f"Failed after {retries} tries: {method} {url}")
                return None
            logger.warning(f"Attempt {attempt}/{retries} failed -- retrying in {wait:.1f}s")
            await asyncio.sleep(wait)

    return None


# =============================================================================
# TECHNICAL ANALYSIS -- INDICATORS
# =============================================================================

def calc_rsi(closes: List[float], period: int = RSI_PERIOD) -> Optional[float]:
    """
    Compute Relative Strength Index (wilders smoothed).
    Returns None if insufficient data points.
    """
    if len(closes) < period + 1:
        return None

    changes = [closes[i] - closes[i - 1] for i in range(1, len(closes))]
    gains = [abs(c) if c > 0 else 0 for c in changes[-period:]]
    losses = [abs(c) if c < 0 else 0 for c in changes[-period:]]

    avg_gain = sum(gains) / period
    avg_loss = sum(losses) / period

    if avg_loss == 0:
        return 100.0

    rs = avg_gain / avg_loss
    rsi = 100 - (100 / (1 + rs))
    return round(rsi, 2)


def calc_ema(prices: List[float], span: int) -> Optional[float]:
    """
    Exponential Moving Average calculation.
    Initializes with SMA, applies smoothing factor.
    """
    if len(prices) < span:
        return None

    k = 2 / (span + 1)
    ema = sum(prices[:span]) / span  # Initial SMA seed

    for price in prices[span:]:
        ema = price * k + ema * (1 - k)

    return round(ema, 4)


def detect_volume_spike(volumes: List[float], lookback: int = 20, thresh: float = 1.5) -> tuple[bool, float]:
    """
    Compare latest volume against rolling mean.
    Returns (spike_detected, percentage_vs_average).
    """
    if len(volumes) < lookback + 1:
        return False, 0.0

    historical = volumes[-(lookback + 1):-1]
    avg_vol = sum(historical) / len(historical)
    current = volumes[-1]

    if avg_vol == 0:
        return False, 0.0

    ratio = current / avg_vol
    pct_change = round((ratio - 1) * 100, 1)

    return ratio >= thresh, pct_change


# =============================================================================
# HYPERLIQUID API CLIENT
# =============================================================================

class HyperliquidClient:
    """
    Perpetual futures client with local EIP-712 signing.
    Handles market data, positions, and order execution.
    """

    ALIASES = {
        "@101": "BTC", "@103": "ETH", "@105": "SOL", "@142": "SOL",
        "SOL-PERP": "SOL", "BTC-PERP": "BTC", "ETH-PERP": "ETH",
    }

    def __init__(self, privkey_hex: str, api_base: str = API_BASE):
        pk = privkey_hex.replace("0x", "").strip()
        self.account = Account.from_key(pk)
        self.wallet = self.account.address
        self.base_url = api_base.rstrip("/")
        self.is_mainnet = "testnet" not in api_base.lower()
        self.meta_cache = None
        self.cache_ttl = 0

        logger.info(f"HL Client [{'MAIN' if self.is_mainnet else 'TEST'}] - {self.wallet[:10]}...{self.wallet[-6:]}")

    def resolve(self, symbol: str) -> str:
        """Normalize symbol to canonical ticker."""
        s = (symbol or "").strip()
        return self.ALIASES.get(s, self.ALIASES.get(s.upper(), s.upper()))

    # -------------------------------------------------------------------------
    # LOW-LEVEL HTTP
    # -------------------------------------------------------------------------

    def _post(self, endpoint: str, payload: dict) -> dict:
        """Sync POST with basic error handling."""
        url = f"{self.base_url}/{endpoint}"
        resp = requests.post(url, json=payload, timeout=15)

        if resp.status_code >= 400:
            raise IOError(f"HTTP_{resp.status_code}: {(resp.text or '')[:120]}")

        data = resp.json()

        if isinstance(data, dict):
            if data.get("status") == "err":
                msg = data.get("response", {}).get("errorData", {}).get("msg", "Unknown error")
                raise ValueError(msg)
            if "error" in data:
                raise ValueError(data["error"])

        return data

    async def post(self, endpoint: str, payload: dict) -> Optional[dict]:
        """Async wrapper with retry logic."""
        loop = asyncio.get_event_loop()
        
        for attempt in range(RETRY_COUNT):
            try:
                result = await loop.run_in_executor(
                    None, lambda: self._post(endpoint, payload)
                )
                return result
            except (IOError, ValueError) as e:
                wait = RETRY_DELAY * (1.8 ** attempt)
                if attempt == RETRY_COUNT - 1:
                    logger.error(f"POST {endpoint} failed: {e}")
                    return None
                logger.warning(f"Retry {attempt+1}/{RETRY_COUNT} in {wait:.1f}s")
                await asyncio.sleep(wait)

        return None

    # -------------------------------------------------------------------------
    # META & PRICE DATA
    # -------------------------------------------------------------------------

    async def get_meta(self) -> dict:
        """Fetch exchange metadata (assets, decimals, tick sizes)."""
        payload = {"type": "meta"}
        data = await self.post("info", payload)
        if data:
            self.meta_cache = data
            self.cache_ttl = time.time() + 300
        return data or {}

    async def get_all_mids(self) -> Dict[str, float]:
        """Get all mid prices keyed by ticker."""
        payload = {"type": "allMids"}
        data = await self.post("info", payload)
        
        if not data:
            return {}

        mids = {}
        for coin, price_str in data.items():
            try:
                mids[self.resolve(coin)] = float(price_str)
            except (ValueError, TypeError):
                continue

        return mids

    async def get_mid(self, symbol: str) -> Optional[float]:
        """Get single asset mid price."""
        mids = await self.get_all_mids()
        return mids.get(self.resolve(symbol))

    async def get_candles(
        self, symbol: str, interval: str = CANDLE_INTERVAL, limit: int = 50
    ) -> List[dict]:
        """Fetch OHLCV candlesticks."""
        coin = self.resolve(symbol)
        now_ms = int(time.time() * 1000)
        start_ms = now_ms - (limit * 900000)  # ~15min bars estimate

        payload = {
            "type": "candleSnapshot",
            "req": {
                "coin": coin,
                "interval": interval,
                "startTime": start_ms,
                "endTime": now_ms
            }
        }

        data = await self.post("info", payload)

        if not data:
            return []

        candles = []
        for c in sorted(data, key=lambda x: x.get("t", 0)):
            try:
                candles.append({
                    "time": c["t"],
                    "open": float(c["o"]),
                    "high": float(c["h"]),
                    "low": float(c["l"]),
                    "close": float(c["c"]),
                    "volume": float(c["v"])
                })
            except (KeyError, ValueError, TypeError):
                continue

        return candles

    # -------------------------------------------------------------------------
    # USER STATE
    # -------------------------------------------------------------------------

    async def get_clearinghouse_state(self) -> dict:
        """Full account state incl balances and positions."""
        payload = {"type": "clearinghouseState", "user": self.wallet}
        return await self.post("info", payload) or {}

    async def get_balance(self) -> float:
        """Available USDC balance."""
        state = await self.get_clearinghouse_state()
        margin = state.get("marginSummary", {})
        avail = margin.get("accountValue", "0")
        try:
            return float(avail)
        except (ValueError, TypeError):
            return 0.0

    async def get_positions(self) -> List[dict]:
        """Open perp positions."""
        state = await self.get_clearinghouse_state()
        raw_positions = state.get("assetPositions", [])

        positions = []
        for pos_wrap in raw_positions:
            pos = pos_wrap.get("position", {}) if isinstance(pos_wrap, dict) else pos_wrap
            try:
                size = float(pos.get("szi", 0))
                if abs(size) < 1e-9:
                    continue
                    
                unreal_pnl = float(pos.get("unrealizedPnl", 0))
                entry_px = float(pos.get("entryPx", 0))
                positions.append({
                    "coin": self.resolve(pos.get("coin", "?")),
                    "size": size,
                    "entry": entry_px,
                    "pnl": unreal_pnl,
                    "side": "LONG" if size > 0 else "SHORT"
                })
            except (ValueError, TypeError):
                continue

        return positions

    # -------------------------------------------------------------------------
    # NONCE GENERATOR
    # -------------------------------------------------------------------------

    def _nonce(self) -> int:
        """Monotonic-ish timestamp nonce."""
        return int(time.time() * 1000)

    # -------------------------------------------------------------------------
    # MESSAGE SIGNING (EIP-712 COMPATIBLE)
    # -------------------------------------------------------------------------

    def sign_action(self, action: dict) -> dict:
        """
        Create EIP-712 compatible signature for L1 action.
        Simplified construction matching Hyperliquid expectations.
        """
        nonce = self._nonce()

        connection_id = {
            "source": "android" if self.is_mainnet else "test",
            "additionalPadding": ""
        }

        msg_to_sign = {
            **action,
            "nonce": nonce,
            "browser": None,
            "connectionId": connection_id,
        }

        # Serialize deterministically
        msg_str = json.dumps(msg_to_sign, separators=(",", ":"), sort_keys=True)

        # Personal sign (EIP-191)
        eth_msg = encode_defunct(text=msg_str)
        signed = self.account.sign_message(eth_msg)

        return {
            "action": action,
            "sig": {
                "r": hex(signed.r),
                "s": hex(signed.s),
                "v": signed.v
            },
            "nonce": nonce
        }

    # -------------------------------------------------------------------------
    # ORDER OPERATIONS
    # -------------------------------------------------------------------------

    async def place_order(
        self,
        symbol: str,
        usd_size: float,
        is_buy: bool = True,
        limit_px: Optional[float] = None,
        reduce_only: bool = False,
        order_type: str = "ioc"
    ) -> Optional[dict]:
        """
        Place a perp order.

        Args:
            symbol: Asset ticker or alias (@142, SOL, etc)
            usd_size: Notional USD value of position
            is_buy: True for long, False for short
            limit_px: Price; if None, uses aggressive market approx
            reduce_only: Close-only flag
            order_type: "ioc" (immediate-or-cancel) or "gtc" (good-til-cancel)
        """
        coin = self.resolve(symbol)

        # Fetch meta if needed
        if not self.meta_cache:
            await self.get_meta()

        # Resolve decimals/ticks from cached meta
        sz_decimals = 3
        tick_sz = 0.01

        if self.meta_cache and isinstance(self.meta_cache, dict):
            uni = self.meta_cache.get("universe", [])
            for asset in uni:
                if self.resolve(asset.get("name", "")) == coin:
                    sz_decimals = int(asset.get("szDecimals", 3))
                    tick_sz = float(asset.get("tickSize", 0.01))
                    break

        # Determine execution price
        mid = await self.get_mid(coin)
        if mid is None or mid <= 0:
            logger.error(f"No price for {coin}")
            return None

        exec_px = limit_px if (limit_px and limit_px > 0) else (mid * (1.0005 if is_buy else 0.9995))
        exec_px = round(exec_px, 4)
        qty = truncate_to(usd_size / exec_px, sz_decimals)

        if qty <= 0:
            logger.error(f"Invalid qty computed: {qty}")
            return None

        # Build action
        action = {
            "type": "order",
            "orders": [{
                "a": coin,
                "b": is_buy,
                "p": str(exec_px),
                "s": "{:.{}f}".format(qty, sz_decimals),
                "r": reduce_only,
                "t": {"limit": {"tif": order_type}}
            }],
            "grouping": "na"
        }

        signed_pkg = self.sign_action(action)

        payload = {
            "action": action,
            "sig": signed_pkg["sig"],
            "nonce": signed_pkg["nonce"]
        }

        result = await self.post("exchange", payload)

        if result:
            desc = "BUY" if is_buy else "SELL"
            logger.info(f"Order sent: {desc} {qty:.4f} {coin} @ ${exec_px:.2f}")

        return result

    async def close_position(self, symbol: str) -> Optional[dict]:
        """Close all exposure for given symbol via opposing market order."""
        positions = await self.get_positions()
        target = self.resolve(symbol)

        for pos in positions:
            if pos["coin"] == target:
                size = abs(pos["size"])
                is_buy = pos["size"] < 0  # Opposite side to close

                return await self.place_order(
                    symbol=target,
                    usd_size=size * (await self.get_mid(target) or 0),
                    is_buy=is_buy,
                    reduce_only=True
                )

        logger.info(f"No open position for {target}")
        return {"status": "no_position"}

    async def close_all_positions(self) -> List[dict]:
        """Flatten all exposures."""
        positions = await self.get_positions()
        results = []

        for pos in positions:
            result = await self.close_position(pos["coin"])
            results.append({"coin": pos["coin"], "result": result})
            await asyncio.sleep(0.25)  # Rate buffer

        return results

    async def set_leverage(self, symbol: str, leverage: int) -> Optional[dict]:
        """Update leverage preference for coin."""
        action = {
            "type": "updateLeverage",
            "leverage": leverage,
            "asset": self.resolve(symbol)
        }

        signed = self.sign_action(action)

        payload = {
            "action": action,
            "sig": signed["sig"],
            "nonce": signed["nonce"]
        }

        result = await self.post("exchange", payload)
        if result:
            logger.info(f"Leverage set: {symbol} x{leverage}")

        return result


# Initialize singleton
hl_client = HyperliquidClient(PRIVATE_KEY, API_BASE) if PRIVATE_KEY else None


# =============================================================================
# SIGNAL GENERATOR
# =============================================================================

class SignalEngine:
    """
    TA-based signal generator using RSI extremes, EMA trends, and volume spikes.
    """

    def __init__(self, rsi_oversold: float = 30.0, rsi_overbought: float = 70.0, vol_mult: float = 1.5):
        self.rsi_low = rsi_oversold
        self.rsi_high = rsi_overbought
        self.volume_thresh = vol_mult

    async def analyze(self, symbol: str, candles: List[dict]) -> Optional[dict]:
        if len(candles) < MIN_CANDLES:
            logger.warning(f"Insufficient candles for {symbol}: {len(candles)} < {MIN_CANDLES}")
            return None

        closes = [c["close"] for c in candles]
        highs = [c["high"] for c in candles]
        lows = [c["low"] for c in candles]
        volumes = [c["volume"] for c in candles]

        rsi_val = calc_rsi(closes, RSI_PERIOD)
        ema_fast = calc_ema(closes, EMA_FAST)
        ema_slow = calc_ema(closes, EMA_SLOW)
        vol_spike, vol_pct = detect_volume_spike(volumes, 20, self.volume_thresh)

        if None in (rsi_val, ema_fast, ema_slow):
            return None

        curr_px = closes[-1]
        trend = "bullish" if ema_fast > ema_slow else "bearish"

        signal_type = None
        score = 0
        reasons = []

        # LONG logic
        if rsi_val < self.rsi_low:
            reasons.append(f"RSI oversold ({rsi_val:.1f})")
            score += 35

        if trend == "bullish":
            reasons.append("Bullish EMA trend")
            score += 20

        if vol_spike:
            reasons.append(f"Vol spike +{vol_pct:.0f}%")
            score += 25

        if score >= 55:
            signal_type = "LONG"

        # SHORT logic
        if not signal_type and rsi_val > self.rsi_high and trend == "bearish":
            reasons = [f"RSI overbought ({rsi_val:.1f})", "Bearish EMA trend"]
            score = 40
            if vol_spike:
                reasons.append(f"Vol spike +{vol_pct:.0f}%")
                score += 25
            if score >= 60:
                signal_type = "SHORT"

        if not signal_type:
            return None

        # SL/TP calculation
        atr_approx = (max(highs[-14:]) - min(lows[-14:])) / 14 if len(highs) >= 14 else curr_px * 0.02
        sl_dist = atr_approx * 1.5

        if signal_type == "LONG":
            stop_price = round(max(curr_px - sl_dist, min(lows[-5:])), 3)
            take_profit = round(curr_px + sl_dist * 2, 3)
        else:
            stop_price = round(min(curr_px + sl_dist, max(highs[-5:])), 3)
            take_profit = round(curr_px - sl_dist * 2, 3)

        return {
            "symbol": symbol,
            "signal": signal_type,
            "strength": min(score, 100),
            "price": curr_px,
            "rsi": rsi_val,
            "ema_fast": ema_fast,
            "ema_slow": ema_slow,
            "volume_spike": vol_spike,
            "stop_loss": stop_price,
            "take_profit": take_profit,
            "reasons": reasons,
            "timestamp": datetime.utcnow().isoformat(timespec="seconds") + "Z"
        }


signal_engine = SignalEngine()


# =============================================================================
# ALERT TRACKER -- Deduplication Layer
# =============================================================================

class AlertTracker:
    """Prevents spammy repeated alerts within configurable cooldown."""

    def __init__(self, cooldown_sec: int = 600):
        self.cooldown = cooldown_sec
        self.seen_hashes: Dict[str, float] = {}
        self.log: deque = deque(maxlen=ALERT_QUEUE_LEN)

    def _make_hash(self, sym: str, sig_type: str, px: float) -> str:
        return hashlib.md5(f"{sym}|{sig_type}|{int(px*100)}".encode()).hexdigest()

    def check(self, signal: dict) -> bool:
        """Returns True if fresh/new, False if recently alerted."""
        if not signal:
            return False

        h = self._make_hash(signal["symbol"], signal["signal"], signal["price"])
        now = time.time()

        # Purge stale
        stale = [k for k, v in self.seen_hashes.items() if now > v]
        for k in stale:
            del self.seen_hashes[k]

        if h in self.seen_hashes:
            return False

        self.seen_hashes[h] = now + self.cooldown
        self.log.append({**signal, "_hid": h})
        return True

    def recent(self, n: int = 10) -> List[dict]:
        return list(self.log)[-n:]


alert_tracker = AlertTracker(cooldown_sec=600)


# =============================================================================
# TELEGRAM BOT INTERFACE
# =============================================================================

try:
    from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup
    from telegram.ext import ApplicationBuilder, CommandHandler, CallbackQueryHandler, ContextTypes
    TG_READY = True
except ImportError:
    TG_READY = False
    logger.warning("python-telegram-bot not installed - Telegram disabled")


class HyBotTelegram:
    """Command center for portfolio monitoring and trade control."""

    LEVERAGE_LEVELS = [2, 3, 5, 10, 20]

    def __init__(self, token: str, hl_client: HyperliquidClient):
        self.token = token
        self.hl = hl_client
        self.app = None
        self.active = False
        self.auto_execute = False
        self.watchlist = [SOL_DISPLAY]
        self.leverage = DEFAULT_LEVERAGE

    async def bootstrap(self) -> bool:
        if not TG_READY:
            return False

        self.app = ApplicationBuilder().token(self.token).build()

        handlers = [
            ("start", self._cmd_start),
            ("help", self._cmd_help),
            ("balance", self._cmd_balance),
            ("positions", self._cmd_positions),
            ("price", self._cmd_price),
            ("scan", self._cmd_scan),
            ("signals", self._cmd_signals),
            ("auto_on", self._cmd_auto_on),
            ("auto_off", self._cmd_auto_off),
            ("close", self._cmd_close),
            ("flatten", self._cmd_flatten),
            ("config", self._cmd_config),
        ]

        for name, fn in handlers:
            self.app.add_handler(CommandHandler(name, require_auth(fn)))

        self.app.add_handler(CallbackQueryHandler(self._handle_buttons))
        return True

    # ===== COMMANDS ==========================================================

    async def _cmd_start(self, upd: Update, ctx: ContextTypes.DEFAULT_TYPE):
        await upd.message.reply_text(
            "*HyBot Online*\n\nPerpetual futures automation system.\n\n"
            "/help - Commands\n/scan - Analyze now\n/balance - Funds\n"
            "/positions - Exposure\n\nTrade responsibly.",
            parse_mode="Markdown"
        )

    async def _cmd_help(self, upd: Update, ctx: ContextTypes.DEFAULT_TYPE):
        txt = (
            "*Commands:*\n\n"
            "/balance - USDC available\n"
            "/positions - Open trades\n"
            "/price `[SYM]` - Quote\n"
            "/scan - Trigger analysis\n"
            "/signals - Recent alerts\n"
            "/auto_on - Enable execution\n"
            "/auto_off - Disable execution\n"
            "/close `[SYM]` - Exit position\n"
            "/flatten - Close EVERYTHING\n"
            "/config - Settings panel"
        )
        await upd.message.reply_text(txt, parse_mode="Markdown")

    async def _cmd_balance(self, upd: Update, ctx: ContextTypes.DEFAULT_TYPE):
        bal = await self.hl.get_balance()
        net = "MAINNET" if self.hl.is_mainnet else "TESTNET"
        await upd.message.reply_text(
            f"*Balance:* `${bal:,.2f}`\n*Network:* `{net}`",
            parse_mode="Markdown"
        )

    async def _cmd_positions(self, upd: Update, ctx: ContextTypes.DEFAULT_TYPE):
        poses = await self.hl.get_positions()
        if not poses:
            await upd.message.reply_text("*No open positions*", parse_mode="Markdown")
            return

        lines = ["*Open Trades:*\n"]
        tot_pnl = 0
        for p in poses:
            pnl_s = f"+${p['pnl']:.2f}" if p['pnl'] >= 0 else f"-${abs(p['pnl']):.2f}"
            tot_pnl += p['pnl']
            emoji = "🟢" if p['side'] == "LONG" else "🔴"
            lines.append(f"{emoji} `{p['coin']}` {p['side']} | Sz:`{abs(p['size']):.4f}` PnL:{pnl_s}")

        ttl = f"+${tot_pnl:.2f}" if tot_pnl >= 0 else f"-${abs(tot_pnl):.2f}"
        lines.append(f"\n*Float:* {ttl}")
        await upd.message.reply_text("\n".join(lines), parse_mode="Markdown")

    async def _cmd_price(self, upd: Update, ctx: ContextTypes.DEFAULT_TYPE):
        sym = (ctx.args[0].upper() if ctx.args else SOL_DISPLAY)
        px = await self.hl.get_mid(sym)
        if px:
            await upd.message.reply_text(f"`{sym}`: `${px:,.4f}`", parse_mode="Markdown")
        else:
            await upd.message.reply_text(f"Could not fetch `{sym}`", parse_mode="Markdown")

    async def _cmd_scan(self, upd: Update, ctx: ContextTypes.DEFAULT_TYPE):
        await upd.message.reply_text("🔍 *Scanning...*", parse_mode="Markdown")
        hits = []

        for sym in self.watchlist:
            candles = await self.hl.get_candles(sym, CANDLE_INTERVAL, 48)
            sig = await signal_engine.analyze(sym, candles)
            if sig and alert_tracker.check(sig):
                hits.append(sig)

        if not hits:
            await upd.message.reply_text("Scan complete - no new setups.", parse_mode="Markdown")
            return

        for i, h in enumerate(hits, 1):
            reasons = "\n".join([f"• {r}" for r in h["reasons"]])
            emoji = "🟢" if h["signal"] == "LONG" else "🔴"
            msg = (
                f"*#{i}* {emoji} `{h['symbol']}`\n"
                f"Type: `{h['signal']}` ({h['strength']}pts)\n"
                f"Entry: `${h['price']:.2f}`\n"
                f"SL: `${h['stop_loss']:.2f}` | TP: `${h['take_profit']:.2f}`\n\n"
                f"{reasons}"
            )
            await upd.message.reply_text(msg, parse_mode="Markdown")

    async def _cmd_signals(self, upd: Update, ctx: ContextTypes.DEFAULT_TYPE):
        rec = alert_tracker.recent(8)
        if not rec:
            await upd.message.reply_text("*No logged signals*", parse_mode="Markdown")
            return

        lines = ["*Recent Signals:*\n"]
        for s in reversed(rec):
            ts = s.get("timestamp", "")[11:19]
            emoji = "🟢" if s["signal"] == "LONG" else "🔴"
            lines.append(f"`[{ts}]` {emoji} {s['signal']} `{s['symbol']}` @{s['price']:.2f}")
        await upd.message.reply_text("\n".join(lines), parse_mode="Markdown")

    async def _cmd_auto_on(self, upd: Update, ctx: ContextTypes.DEFAULT_TYPE):
        self.auto_execute = True
        await upd.message.reply_text(
            "⚡ *Auto-execution ENABLED*\n"
            f"Min strength: 65%\n"
            f"Risk/trade: {RISK_PERCENT*100:.0f}%\n"
            f"Leverage: {self.leverage}x",
            parse_mode="Markdown"
        )

    async def _cmd_auto_off(self, upd: Update, ctx: ContextTypes.DEFAULT_TYPE):
        self.auto_execute = False
        await upd.message.reply_text("🛑 *Auto-execution DISABLED*", parse_mode="Markdown")

    async def _cmd_close(self, upd: Update, ctx: ContextTypes.DEFAULT_TYPE):
        sym = (ctx.args[0] if ctx.args else SOL_DISPLAY)
        await upd.message.reply_text(f"Closing `{sym}`...", parse_mode="Markdown")
        res = await self.hl.close_position(sym)
        ok = res and res.get("status") != "error"
        await upd.message.reply_text(
            f"✅ Flattened `{sym}`" if ok else f"⚠️ Nothing to close or error for `{sym}`",
            parse_mode="Markdown"
        )

    async def _cmd_flatten(self, upd: Update, ctx: ContextTypes.DEFAULT_TYPE):
        await upd.message.reply_text("🔄 Closing ALL positions...", parse_mode="Markdown")
        results = await self.hl.close_all_positions()
        cnt = sum(1 for r in results if r.get("result"))
        await upd.message.reply_text(f"Closed {cnt}/{len(results)}.", parse_mode="Markdown")

    async def _cmd_config(self, upd: Update, ctx: ContextTypes.DEFAULT_TYPE):
        net_label = "MAIN" if self.hl.is_mainnet else "TEST"
        auto_label = "ON ⚡" if self.auto_execute else "OFF"
        
        kb = [[InlineKeyboardButton(f"⚙️ Leverage: {self.leverage}x", callback_data=f"cfg|lev:{self.leverage}")]]
        await upd.message.reply_text(
            f"*Settings Panel*\n\n"
            f"🌐 Network: `{net_label}`\n"
            f"💰 Leverage: `{self.leverage}x`\n"
            f"👁 Watch: `{' '.join(self.watchlist)}`\n"
            f"🤖 Auto: `{auto_label}`",
            parse_mode="Markdown",
            reply_markup=InlineKeyboardMarkup(kb)
        )

    async def _handle_buttons(self, upd: Update, ctx: ContextTypes.DEFAULT_TYPE):
        q = upd.callback_query
        if not is_authorized(getattr(q.from_user, "id", 0)):
            await q.answer("⛔ Denied", show_alert=True)
            return
        
        data = q.data or ""
        
        if data.startswith("cfg|lev:"):
            # Cycle through leverage levels
            try:
                idx = self.LEVERAGE_LEVELS.index(self.leverage)
            except ValueError:
                idx = 0
            
            nxt_idx = (idx + 1) % len(self.LEVERAGE_LEVELS)
            self.leverage = self.LEVERAGE_LEVELS[nxt_idx]
            
            net_label = "MAIN" if self.hl.is_mainnet else "TEST"
            auto_label = "ON ⚡" if self.auto_execute else "OFF"
            
            keyboard = [[InlineKeyboardButton(f"⚙️ Leverage: {self.leverage}x", callback_data=f"cfg|lev:{self.leverage}")]]
            
            await q.message.edit_text(
                f"*Settings Panel*\n\n"
                f"🌐 Network: `{net_label}`\n"
                f"💰 Leverage: `{self.leverage}x`\n"
                f"👁 Watch: `{' '.join(self.watchlist)}`\n"
                f"🤖 Auto: `{auto_label}`",
                parse_mode="Markdown",
                reply_markup=InlineKeyboardMarkup(keyboard)
            )
            await q.answer(f"✓ Set to {self.leverage}x")

    # ===== LIFECYCLE =========================================================

    async def start(self):
        if not self.app:
            ok = await self.bootstrap()
            if not ok:
                return
        await self.app.initialize()
        await self.app.start()
        await self.app.updater.start_polling(drop_pending_updates=True)
        self.active = True
        logger.info("Telegram bot LIVE")

    async def stop(self):
        if self.app and self.active:
            await self.app.updater.stop()
            await self.app.stop()
            await self.app.shutdown()
            self.active = False
            logger.info("Telegram stopped")

    async def send_alert(self, chat_id: int, text: str):
        """Send proactive notification to a chat."""
        if self.app:
            try:
                await self.app.bot.send_message(chat_id=chat_id, text=text, parse_mode="Markdown")
            except Exception as e:
                logger.warning(f"Alert send failed: {e}")


tg_bot: Optional[HyBotTelegram] = None


# =============================================================================
# BACKGROUND SCANNER DAEMON
# =============================================================================

class ScannerDaemon:
    """Continuous signal hunter with optional auto-execution."""

    INTERVAL_SEC = 90

    def __init__(self, hl: HyperliquidClient, tg: Optional[HyBotTelegram]):
        self.hl = hl
        self.tg = tg
        self.running = False

    async def run(self):
        self.running = True
        errs = 0
        logger.info(f"Daemon started - polling every {self.INTERVAL_SEC}s")

        while self.running:
            try:
                await self._cycle()
                errs = 0
            except Exception as e:
                errs += 1
                logger.error(f"Cycle error #{errs}: {e}")
                if errs > 8:
                    logger.critical("Too many failures - cooling 5min")
                    await asyncio.sleep(300)
                    errs = 0

            await asyncio.sleep(self.INTERVAL_SEC)

    async def _cycle(self):
        watch = (self.tg.watchlist if self.tg else [SOL_DISPLAY]).copy()

        for sym in watch:
            candles = await self.hl.get_candles(sym, CANDLE_INTERVAL, 48)
            sig = await signal_engine.analyze(sym, candles)

            if not sig or not alert_tracker.check(sig):
                continue

            # Push alert to Telegram
            if self.tg and self.tg.active and ADMIN_CHAT_ID:
                await self._push_alert(sig)

            # Execute if authorized
            if self.tg and self.tg.auto_execute and sig["strength"] >= 65:
                await self._execute(sig)

    async def _push_alert(self, sig: dict):
        reasons = "\n".join([f"• {r}" for r in sig["reasons"]])
        emoji = "🟢" if sig["signal"] == "LONG" else "🔴"
        msg = (
            f"📡 *AUTO SIGNAL* `{sig['symbol']}`\n"
            f"{emoji} `{sig['signal']}` ({sig['strength']}pts)\n"
            f"@ `${sig['price']:.2f}`\n"
            f"SL: `${sig['stop_loss']:.2f}` | TP: `${sig['take_profit']:.2f}`\n\n{reasons}"
        )
        await self.tg.send_alert(ADMIN_CHAT_ID, msg)
        logger.info(f"Alert pushed: {sig['signal']} {sig['symbol']} @{sig['price']:.2f}")

    async def _execute(self, sig: dict):
        bal = await self.hl.get_balance()
        if bal <= 0:
            return

        notional = truncate_to(bal * RISK_PERCENT * (self.tg.leverage if self.tg else DEFAULT_LEVERAGE), 2)
        notional = max(10, min(notional, 25000))

        is_buy = sig["signal"] == "LONG"
        res = await self.hl.place_order(sig["symbol"], notional, is_buy)

        if res:
            logger.info(f"Executed: {sig['signal']} {sig['symbol']} ${notional:.0f}")
            if self.tg and ADMIN_CHAT_ID:
                await self.tg.send_alert(ADMIN_CHAT_ID, f"✅ *EXECUTED*: `{sig['signal']}` `{sig['symbol']}` `${notional:.0f}`")


daemon: Optional[ScannerDaemon] = None


# =============================================================================
# MAIN ENTRY POINT
# =============================================================================

async def main():
    global tg_bot, daemon

    if not PRIVATE_KEY:
        logger.critical("No PRIVATE_KEY in env - exiting")
        return

    if not hl_client:
        logger.critical("HL client failed init")
        return

    # Verify connectivity
    bal = await hl_client.get_balance()
    logger.info(f"Account value: ${bal:,.2f}")

    # Pre-fetch meta
    await hl_client.get_meta()

    # Start Telegram if credentialed
    if TELEGRAM_TOKEN and ADMIN_CHAT_ID:
        tg_bot = HyBotTelegram(TELEGRAM_TOKEN, hl_client)
        await tg_bot.start()
    else:
        logger.warning("Telegram skipped - missing token/chat_id")

    # Launch daemon
    daemon = ScannerDaemon(hl_client, tg_bot)
    await daemon.run()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Shutdown requested")
    except Exception as fatal:
        logger.exception(f"FATAL: {fatal}")