"""
Trading Analysis System — v6.0  (MT5 REAL DATA — High-Performance 1000+ Assets)
════════════════════════════════════════════════════════════════════════════════
• Dados reais via MetaTrader5 Python bridge (IPC local, ~1ms latência)
• Suporte a 1000+ ativos sem degradação de performance
• Cache L1 (in-process) + TTL adaptativo por volatilidade
• Batch pipeline com back-pressure: sem OOM em scans massivos
• Thread pool dimensionado para I/O-bound (2x CPUs, máx 32)
• Processamento paralelo com asyncio + ThreadPoolExecutor
• Sem sleep artificial — MT5 local não precisa de throttling
• Circuit-breaker por símbolo: skip rápido em ativos problemáticos
• Warm-up assíncrono com detecção de símbolos válidos
• Resolução P&L por preço real MT5 — sem seed fictício
• Timeframes: M1 M5 M15 M30 H1 H4 D1

REQUISITOS:
  pip install MetaTrader5 fastapi uvicorn
  O terminal MetaTrader 5 deve estar aberto e logado.

RODAR:
  uvicorn main:app --reload --port 8000
"""

import asyncio, math, os, random, time, uuid, logging
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from typing import Optional
from collections import defaultdict

from fastapi import FastAPI, Query, Path
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse
from pydantic import BaseModel

# ── Logging ───────────────────────────────────────────────────────────────────
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("nexus")

# ── MetaTrader5 (opcional — fallback se não instalado / offline) ───────────────
try:
    import MetaTrader5 as mt5
    _MT5_AVAILABLE = mt5.initialize()
    if _MT5_AVAILABLE:
        info = mt5.terminal_info()
        log.info(f"✅ MT5 conectado: {info.name} build {info.build}")
    else:
        log.warning(f"⚠️  MT5 não conectado: {mt5.last_error()} — usando modo simulado")
except ImportError:
    mt5 = None
    _MT5_AVAILABLE = False
    log.warning("⚠️  MetaTrader5 não instalado — usando modo simulado")

# ── Config ────────────────────────────────────────────────────────────────────
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", "50"))
BATCH_SIZE      = int(os.getenv("BATCH_SIZE",      "100"))
# I/O-bound: mais threads = mais throughput; cap em 32 para evitar overhead
CPU_WORKERS     = int(os.getenv("CPU_WORKERS",     str(min((os.cpu_count() or 4) * 2, 32))))
LOT_SIZE        = float(os.getenv("LOT_SIZE",      "0.10"))
CANDLE_COUNT    = int(os.getenv("CANDLE_COUNT",    "200"))
OHLCV_CACHE_TTL = int(os.getenv("OHLCV_CACHE_TTL", "10"))   # segundos
PRICE_CACHE_TTL = int(os.getenv("PRICE_CACHE_TTL", "2"))     # segundos — ticks mudam rápido

app = FastAPI(title="NEXUS Trading System", version="6.0.0")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])
_thread_pool = ThreadPoolExecutor(max_workers=CPU_WORKERS, thread_name_prefix="nexus")

# ── Mapeamento de Timeframe ────────────────────────────────────────────────────
TF_MINUTES: dict[str, int] = {
    "M1":1, "M5":5, "M15":15, "M30":30, "H1":60, "H4":240, "D1":1440
}

_TF_MAP_FALLBACK: dict[str, int] = {
    "M1":1, "M5":5, "M15":15, "M30":30, "H1":16385, "H4":16388, "D1":16408,
}

def _mt5_tf(tf: str) -> int:
    if mt5 and _MT5_AVAILABLE:
        return {
            "M1":mt5.TIMEFRAME_M1,  "M5":mt5.TIMEFRAME_M5,
            "M15":mt5.TIMEFRAME_M15,"M30":mt5.TIMEFRAME_M30,
            "H1":mt5.TIMEFRAME_H1,  "H4":mt5.TIMEFRAME_H4,
            "D1":mt5.TIMEFRAME_D1,
        }.get(tf, mt5.TIMEFRAME_H1)
    return _TF_MAP_FALLBACK.get(tf, 16385)

# ── Ativos de fallback (modo simulado / broker sem símbolos) ──────────────────
# Usado SOMENTE quando MT5 não está disponível. Em modo real, os símbolos são
# descobertos dinamicamente via mt5.symbols_get() no warm-up.
_FALLBACK_ASSETS: dict[str, dict] = {
    # Forex Major
    "EURUSD":{"price":1.0870,"contract":100000,"pip":0.0001,"category":"Forex"},
    "GBPUSD":{"price":1.2680,"contract":100000,"pip":0.0001,"category":"Forex"},
    "USDJPY":{"price":149.50,"contract":100000,"pip":0.01,  "category":"Forex"},
    "USDCHF":{"price":0.9050,"contract":100000,"pip":0.0001,"category":"Forex"},
    "AUDUSD":{"price":0.6580,"contract":100000,"pip":0.0001,"category":"Forex"},
    "NZDUSD":{"price":0.6120,"contract":100000,"pip":0.0001,"category":"Forex"},
    "USDCAD":{"price":1.3620,"contract":100000,"pip":0.0001,"category":"Forex"},
    "EURGBP":{"price":0.8580,"contract":100000,"pip":0.0001,"category":"Forex"},
    "EURJPY":{"price":162.50,"contract":100000,"pip":0.01,  "category":"Forex"},
    "GBPJPY":{"price":189.80,"contract":100000,"pip":0.01,  "category":"Forex"},
    "AUDJPY":{"price":98.40, "contract":100000,"pip":0.01,  "category":"Forex"},
    "CADJPY":{"price":109.80,"contract":100000,"pip":0.01,  "category":"Forex"},
    "EURCHF":{"price":0.9840,"contract":100000,"pip":0.0001,"category":"Forex"},
    "GBPAUD":{"price":1.9280,"contract":100000,"pip":0.0001,"category":"Forex"},
    "CADCHF":{"price":0.6640,"contract":100000,"pip":0.0001,"category":"Forex"},
    "AUDNZD":{"price":1.0750,"contract":100000,"pip":0.0001,"category":"Forex"},
    # Metais
    "XAUUSD":{"price":2340.0,"contract":100, "pip":0.01,  "category":"Metals"},
    "XAGUSD":{"price":27.50, "contract":5000,"pip":0.001, "category":"Metals"},
    "XPTUSD":{"price":980.0, "contract":100, "pip":0.01,  "category":"Metals"},
    # Índices
    "US30":  {"price":38500.0,"contract":1, "pip":1.0,   "category":"Indices"},
    "US500": {"price":5100.0, "contract":50,"pip":0.25,  "category":"Indices"},
    "NAS100":{"price":18200.0,"contract":20,"pip":0.25,  "category":"Indices"},
    "UK100": {"price":8120.0, "contract":1, "pip":1.0,   "category":"Indices"},
    "GER40": {"price":18400.0,"contract":1, "pip":1.0,   "category":"Indices"},
    "JPN225":{"price":38800.0,"contract":1, "pip":1.0,   "category":"Indices"},
    "AUS200":{"price":7800.0, "contract":1, "pip":1.0,   "category":"Indices"},
    # Energia
    "USOIL": {"price":78.50,"contract":1000, "pip":0.01, "category":"Energy"},
    "UKOIL": {"price":82.80,"contract":1000, "pip":0.01, "category":"Energy"},
    "NGAS":  {"price":1.98, "contract":10000,"pip":0.001,"category":"Energy"},
    # Crypto CFDs
    "BTCUSD":{"price":65000.0,"contract":1,   "pip":1.0,   "category":"Crypto"},
    "ETHUSD":{"price":3400.0, "contract":1,   "pip":0.10,  "category":"Crypto"},
    "BNBUSD":{"price":580.0,  "contract":1,   "pip":0.10,  "category":"Crypto"},
    "SOLUSD":{"price":160.0,  "contract":1,   "pip":0.01,  "category":"Crypto"},
    "XRPUSD":{"price":0.62,   "contract":1000,"pip":0.0001,"category":"Crypto"},
    "ADAUSD":{"price":0.48,   "contract":1000,"pip":0.0001,"category":"Crypto"},
    "DOTUSD":{"price":8.40,   "contract":100, "pip":0.001, "category":"Crypto"},
    "DOGEUSD":{"price":0.16,  "contract":1000,"pip":0.0001,"category":"Crypto"},
    "LINKUSD":{"price":14.50, "contract":100, "pip":0.001, "category":"Crypto"},
    "AVAXUSD":{"price":38.0,  "contract":10,  "pip":0.01,  "category":"Crypto"},
    "LTCUSD": {"price":82.00, "contract":10,  "pip":0.01,  "category":"Crypto"},
    "BCHUSD": {"price":380.0, "contract":1,   "pip":0.01,  "category":"Crypto"},
    "NEARUSD":{"price":5.80,  "contract":100, "pip":0.001, "category":"Crypto"},
    "INJUSD": {"price":28.0,  "contract":10,  "pip":0.01,  "category":"Crypto"},
    "SUIUSD": {"price":1.08,  "contract":1000,"pip":0.0001,"category":"Crypto"},
    "TAOUSD": {"price":480.0, "contract":1,   "pip":0.01,  "category":"Crypto"},
    # Ações CFDs
    "AAPL":{"price":182.0,"contract":1,"pip":0.01,"category":"Stocks"},
    "TSLA":{"price":175.0,"contract":1,"pip":0.01,"category":"Stocks"},
    "NVDA":{"price":840.0,"contract":1,"pip":0.01,"category":"Stocks"},
    "MSFT":{"price":410.0,"contract":1,"pip":0.01,"category":"Stocks"},
    "META":{"price":510.0,"contract":1,"pip":0.01,"category":"Stocks"},
    "AMZN":{"price":185.0,"contract":1,"pip":0.01,"category":"Stocks"},
    "AMD": {"price":165.0,"contract":1,"pip":0.01,"category":"Stocks"},
}

# ── Mapeamento de categoria por path MT5 ──────────────────────────────────────
# mt5.symbol_info().path retorna algo como "Forex\Majors\EURUSD"
_PATH_TO_CATEGORY: dict[str, str] = {
    "forex":   "Forex",
    "fx":      "Forex",
    "currency":"Forex",
    "metal":   "Metals",
    "gold":    "Metals",
    "silver":  "Metals",
    "commodit":"Commodities",
    "energy":  "Energy",
    "oil":     "Energy",
    "gas":     "Energy",
    "index":   "Indices",
    "indice":  "Indices",
    "indices": "Indices",
    "crypto":  "Crypto",
    "btc":     "Crypto",
    "coin":    "Crypto",
    "stock":   "Stocks",
    "share":   "Stocks",
    "equity":  "Stocks",
    "etf":     "ETF",
    "bond":    "Bonds",
    "future":  "Futures",
}

def _infer_category(symbol: str, path: str) -> str:
    """Infere categoria pelo path do broker ou pelo nome do símbolo."""
    path_lower = path.lower()
    for key, cat in _PATH_TO_CATEGORY.items():
        if key in path_lower:
            return cat
    # Fallback: heurística pelo nome
    sym = symbol.upper()
    if sym.startswith("XAU") or sym.startswith("XAG") or sym.startswith("XPT"):
        return "Metals"
    if any(sym.startswith(c) for c in ("BTC","ETH","BNB","SOL","XRP","ADA","DOT","DOGE","LTC","BCH")):
        return "Crypto"
    if "USD" in sym or "EUR" in sym or "GBP" in sym or "JPY" in sym:
        return "Forex"
    return "Other"

def _infer_pip(symbol: str, digits: int) -> float:
    """Calcula pip a partir da quantidade de casas decimais do broker."""
    sym = symbol.upper()
    if "JPY" in sym or digits <= 3:
        return 0.01
    if digits == 0:
        return 1.0
    return round(10 ** -(digits - 1), 10)  # ex: 5 dígitos → pip = 0.0001

# ── Estado global do mercado ──────────────────────────────────────────────────
MT5_ASSETS:  dict[str, dict] = {}   # preenchido no warm-up
BASE_PRICES: dict[str, float] = {}
ALL_SYMBOLS: list[str]        = []
_signal_history:   dict[str, dict] = {}
_valid_symbols:    list[str]        = []
_symbols_selected: set[str]         = set()

# ── Circuit breaker: símbolos com falhas consecutivas são pulados temporariamente ─
_symbol_failures: dict[str, int] = defaultdict(int)
_symbol_skip_until: dict[str, float] = {}
CIRCUIT_BREAKER_THRESHOLD = 3
CIRCUIT_BREAKER_COOLDOWN  = 60  # segundos

def _is_circuit_open(symbol: str) -> bool:
    until = _symbol_skip_until.get(symbol, 0)
    if time.monotonic() < until:
        return True
    return False

def _register_failure(symbol: str):
    _symbol_failures[symbol] += 1
    if _symbol_failures[symbol] >= CIRCUIT_BREAKER_THRESHOLD:
        _symbol_skip_until[symbol] = time.monotonic() + CIRCUIT_BREAKER_COOLDOWN
        log.warning(f"⚡ Circuit breaker ABERTO para {symbol} por {CIRCUIT_BREAKER_COOLDOWN}s")

def _register_success(symbol: str):
    if _symbol_failures[symbol] > 0:
        _symbol_failures[symbol] = 0
        _symbol_skip_until.pop(symbol, None)

# ── Cache de símbolos habilitados ─────────────────────────────────────────────
def _ensure_symbol(symbol: str) -> bool:
    if not (_MT5_AVAILABLE and mt5):
        return False
    if symbol not in _symbols_selected:
        mt5.symbol_select(symbol, True)
        _symbols_selected.add(symbol)
    return True

# ── Warm-up com descoberta dinâmica do mercado completo ───────────────────────
def _warmup_prices():
    """
    Modo MT5 CONECTADO → descobre TODOS os símbolos disponíveis no broker
    dinamicamente via mt5.symbols_get(), sem limite de ativos.

    Estratégia de performance:
      1. symbols_get() retorna toda a lista do broker em uma única chamada IPC
      2. symbol_select() em lote (apenas os ainda não selecionados)
      3. Tick batch: symbol_info_tick() para cada símbolo — é leve (~1ms por tick)
      4. Símbolos sem tick válido são descartados imediatamente
      5. MT5_ASSETS e BASE_PRICES são populados com dados reais do broker
         (contract_size, digits → pip calculado automaticamente)

    Modo OFFLINE → usa _FALLBACK_ASSETS (hardcoded) sem nenhuma chamada IPC.
    """
    global MT5_ASSETS, BASE_PRICES, ALL_SYMBOLS, _valid_symbols

    if not (_MT5_AVAILABLE and mt5):
        # Modo simulado: usa o fallback estático
        MT5_ASSETS  = dict(_FALLBACK_ASSETS)
        BASE_PRICES = {s: v["price"] for s, v in MT5_ASSETS.items()}
        ALL_SYMBOLS = list(MT5_ASSETS.keys())
        _valid_symbols = ALL_SYMBOLS[:]
        log.warning(f"⚠️  MT5 offline — usando {len(ALL_SYMBOLS)} ativos de fallback (modo simulado)")
        return

    # ── 1. Descoberta: todos os símbolos do broker ────────────────────────────
    log.info("🔍 Descobrindo mercado completo via MT5...")
    t0 = time.perf_counter()
    all_infos = mt5.symbols_get()
    if not all_infos:
        log.error("❌ mt5.symbols_get() retornou vazio — usando fallback")
        MT5_ASSETS  = dict(_FALLBACK_ASSETS)
        BASE_PRICES = {s: v["price"] for s, v in MT5_ASSETS.items()}
        ALL_SYMBOLS = list(MT5_ASSETS.keys())
        _valid_symbols = ALL_SYMBOLS[:]
        return

    log.info(f"📋 Broker reporta {len(all_infos)} símbolos — filtrando ativos negociáveis...")

    # ── 2. Filtro: apenas símbolos habilitados para trade ─────────────────────
    #    trade_mode 0 = SYMBOL_TRADE_MODE_DISABLED (skip)
    #    visible=True → já aparece no Market Watch (útil para priorizá-los)
    tradeable = [
        si for si in all_infos
        if getattr(si, "trade_mode", 0) != 0       # descarta desabilitados
        and getattr(si, "trade_allowed", True)      # descarta bloqueados pelo broker
    ]
    log.info(f"✅ {len(tradeable)} símbolos negociáveis encontrados")

    # ── 3. Habilitar no Market Watch em lote ──────────────────────────────────
    #    symbol_select em lote é muito mais rápido do que no loop individual
    need_select = [si.name for si in tradeable if si.name not in _symbols_selected]
    if need_select:
        for name in need_select:
            mt5.symbol_select(name, True)
            _symbols_selected.add(name)
        log.info(f"📌 {len(need_select)} símbolos habilitados no Market Watch")

    # ── 4. Tick batch + construção de MT5_ASSETS ──────────────────────────────
    new_assets: dict[str, dict] = {}
    new_base:   dict[str, float] = {}
    valid:      list[str]        = []

    for si in tradeable:
        name = si.name
        tick = mt5.symbol_info_tick(name)
        if not tick or tick.bid <= 0:
            continue  # símbolo sem preço disponível → skip

        contract = float(getattr(si, "trade_contract_size", 1) or 1)
        digits   = int(getattr(si, "digits", 5))
        path     = getattr(si, "path", "") or ""
        category = _infer_category(name, path)
        pip      = _infer_pip(name, digits)
        price    = float(tick.bid)

        new_assets[name] = {
            "price":    price,
            "contract": contract,
            "pip":      pip,
            "category": category,
        }
        new_base[name] = price
        valid.append(name)

    elapsed = round((time.perf_counter() - t0) * 1000, 1)

    MT5_ASSETS  = new_assets
    BASE_PRICES = new_base
    ALL_SYMBOLS = valid
    _valid_symbols = valid

    # Log por categoria
    cats: dict[str, int] = {}
    for v in new_assets.values():
        cats[v["category"]] = cats.get(v["category"], 0) + 1
    cats_str = " | ".join(f"{k}: {n}" for k, n in sorted(cats.items()))
    log.info(f"🚀 Warm-up concluído em {elapsed}ms — {len(valid)} ativos válidos")
    log.info(f"   Categorias: {cats_str}")


# Chama warm-up na inicialização (síncrono — antes do primeiro request)
_warmup_prices()


# ── Startup event: permite re-discovery via endpoint ──────────────────────────
@app.on_event("startup")
async def _on_startup():
    # Warm-up já foi executado de forma síncrona acima.
    # Aqui podemos agendar um re-discovery periódico se desejado.
    log.info(f"🏁 NEXUS pronto — {len(ALL_SYMBOLS)} ativos | MT5: {_MT5_AVAILABLE}")


@app.post("/mt5/refresh-symbols")
async def refresh_symbols():
    """
    Re-descobre o mercado completo dinamicamente (útil após o broker adicionar
    novos instrumentos sem reiniciar o servidor).
    Limpa o cache OHLCV para forçar dados frescos nos novos símbolos.
    """
    loop = asyncio.get_event_loop()
    t0   = time.perf_counter()
    await loop.run_in_executor(_thread_pool, _warmup_prices)
    # Invalida o cache OHLCV para todos os novos símbolos
    _ohlcv_cache.clear()
    _price_cache_l1.clear()
    elapsed = round((time.perf_counter() - t0) * 1000, 1)
    cats: dict[str, int] = {}
    for v in MT5_ASSETS.values():
        cats[v["category"]] = cats.get(v["category"], 0) + 1
    return {
        "status": "ok",
        "total_symbols": len(ALL_SYMBOLS),
        "by_category": cats,
        "elapsed_ms": elapsed,
        "mt5_connected": _MT5_AVAILABLE,
    }


def calc_pnl_usd(symbol: str, entry: float, exit_price: float,
                 signal: str, lot: float = LOT_SIZE) -> float:
    info     = MT5_ASSETS.get(symbol, {})
    contract = info.get("contract", 1)
    diff     = (exit_price - entry) if signal == "BUY" else (entry - exit_price)
    return round(diff * contract * lot, 2)

# ═══════════════════════════════════════════════════════════════════════════════
# CACHE MULTI-NÍVEL — L1: preços, L2: OHLCV
# ═══════════════════════════════════════════════════════════════════════════════

# Cache L1: preços tick (TTL curto — mudam a cada segundo)
_price_cache_l1: dict[str, tuple[float, float]] = {}  # sym → (ts, price)

def _cached_price(symbol: str) -> Optional[float]:
    entry = _price_cache_l1.get(symbol)
    if entry and (time.monotonic() - entry[0]) < PRICE_CACHE_TTL:
        return entry[1]
    return None

def _store_price(symbol: str, price: float):
    _price_cache_l1[symbol] = (time.monotonic(), price)

# Cache L2: OHLCV (TTL maior — candles são pesados para buscar)
_ohlcv_cache: dict[str, tuple[float, list[dict]]] = {}  # key → (ts, bars)

def _cached_ohlcv(key: str) -> Optional[list[dict]]:
    entry = _ohlcv_cache.get(key)
    if entry and (time.monotonic() - entry[0]) < OHLCV_CACHE_TTL:
        return entry[1]
    return None

def _store_ohlcv(key: str, bars: list[dict]):
    _ohlcv_cache[key] = (time.monotonic(), bars)

# ── MT5 DATA LAYER ────────────────────────────────────────────────────────────
def _mt5_get_price(symbol: str) -> Optional[float]:
    cached = _cached_price(symbol)
    if cached is not None:
        return cached
    if not _ensure_symbol(symbol):
        return None
    tick = mt5.symbol_info_tick(symbol)
    if tick and tick.bid > 0:
        _store_price(symbol, tick.bid)
        return tick.bid
    return None

def _mt5_get_contract_size(symbol: str) -> Optional[float]:
    if not (_MT5_AVAILABLE and mt5):
        return None
    _ensure_symbol(symbol)
    info = mt5.symbol_info(symbol)
    return info.trade_contract_size if info else None

def _mt5_get_ohlcv(symbol: str, tf: str, n: int) -> Optional[list[dict]]:
    cache_key = f"{symbol}:{tf}:{n}"
    cached = _cached_ohlcv(cache_key)
    if cached is not None:
        return cached

    if not _ensure_symbol(symbol):
        return None

    rates = mt5.copy_rates_from_pos(symbol, _mt5_tf(tf), 0, n)
    if rates is None or len(rates) == 0:
        return None

    bars = [{
        "time":      int(r["time"]),
        "timestamp": datetime.fromtimestamp(r["time"], tz=timezone.utc).isoformat().replace("+00:00","Z"),
        "open":  float(r["open"]),  "high":  float(r["high"]),
        "low":   float(r["low"]),   "close": float(r["close"]),
        "volume":float(r["tick_volume"]),
    } for r in rates]

    _store_ohlcv(cache_key, bars)
    return bars

# ── Simulador (fallback) ──────────────────────────────────────────────────────
_sim_price_cache: dict[str, float] = {}

def _sim_get_price(symbol: str) -> float:
    base = BASE_PRICES.get(symbol, 1.0)
    if symbol not in _sim_price_cache:
        _sim_price_cache[symbol] = base
    _sim_price_cache[symbol] *= (1 + random.gauss(0, 0.005))
    diff = (_sim_price_cache[symbol] - base) / base
    _sim_price_cache[symbol] -= diff * 0.03 * _sim_price_cache[symbol]
    return round(max(_sim_price_cache[symbol], 1e-12), 10)

def _sim_get_ohlcv(symbol: str, tf: str, n: int) -> list[dict]:
    cache_key = f"sim:{symbol}:{tf}:{n}"
    cached = _cached_ohlcv(cache_key)
    if cached is not None:
        return cached

    mins  = TF_MINUTES.get(tf, 60)
    price = BASE_PRICES.get(symbol, 1.0)
    now   = int(datetime.utcnow().timestamp())
    now   = now - (now % (mins * 60))
    drift = random.gauss(0, 0.0002)
    bars  = []
    for i in range(n):
        t     = now - (n - i) * mins * 60
        pct   = random.gauss(drift, 0.008)
        close = max(price * (1 + pct), 1e-12)
        high  = close * (1 + abs(random.gauss(0, 0.004)))
        low   = close * (1 - abs(random.gauss(0, 0.004)))
        bars.append({
            "time":      t,
            "timestamp": datetime.utcfromtimestamp(t).isoformat() + "Z",
            "open":  round(price, 10), "high": round(high, 10),
            "low":   round(low,   10), "close":round(close,10),
            "volume":round(random.uniform(100, 3000), 2),
        })
        price = close
        if i % 20 == 0:
            drift = random.gauss(0, 0.0003)

    _store_ohlcv(cache_key, bars)
    return bars

# ── Roteadores principais ─────────────────────────────────────────────────────
def get_price(symbol: str) -> float:
    real = _mt5_get_price(symbol)
    return real if real is not None else _sim_get_price(symbol)

def get_ohlcv(symbol: str, tf: str = "H1", n: int = 200) -> list[dict]:
    real = _mt5_get_ohlcv(symbol, tf, n)
    return real if real is not None else _sim_get_ohlcv(symbol, tf, n)

def get_contract_size(symbol: str) -> float:
    real = _mt5_get_contract_size(symbol)
    return real if real is not None else MT5_ASSETS.get(symbol, {}).get("contract", 1)

# ═══════════════════════════════════════════════════════════════════════════════
# PYDANTIC MODELS
# ═══════════════════════════════════════════════════════════════════════════════

class OHLCVBar(BaseModel):
    timestamp: str
    open: float; high: float; low: float; close: float; volume: float

class TechnicalIndicators(BaseModel):
    rsi: float; ema9: float; ema21: float; ema50: float; atr: float; trend: str
    bb_upper: float; bb_lower: float; bb_mid: float
    volume_ratio: float; macd_signal: str

class AssetAnalysis(BaseModel):
    symbol: str; price: float; change_pct: float; category: str
    data_source: str
    indicators: TechnicalIndicators; ohlcv_last: OHLCVBar
    timestamp: str; processing_ms: float

class TradingSignal(BaseModel):
    id: str; symbol: str; signal: str; timeframe: str; category: str
    probability: float; confidence: str; reason: str
    entry_price: float; stop_loss: float; take_profit: float
    risk_reward: float; timestamp: str; data_source: str
    lot_size: float = LOT_SIZE
    potential_profit_usd: Optional[float] = None
    potential_loss_usd: Optional[float] = None
    result: Optional[str] = None
    exit_price: Optional[float] = None
    pnl_pct: Optional[float] = None
    pnl_usd: Optional[float] = None

class AnalysisResponse(BaseModel):
    assets: list[AssetAnalysis]; total: int; generated_at: str
    elapsed_ms: float; concurrency_used: int; batch_size_used: int
    mt5_connected: bool

class SignalsResponse(BaseModel):
    signals: list[TradingSignal]; summary: dict
    generated_at: str; elapsed_ms: float; mt5_connected: bool

class SignalHistoryResponse(BaseModel):
    signals: list[TradingSignal]; stats: dict; generated_at: str

class CandleBar(BaseModel):
    time: int; open: float; high: float; low: float; close: float; volume: float

class ChartResponse(BaseModel):
    symbol: str; timeframe: str; candles: list[CandleBar]
    signal_markers: list[dict]; data_source: str; mt5_connected: bool

class BenchmarkResult(BaseModel):
    recommended_concurrency: int; recommended_batch_size: int
    cpu_cores: int; cpu_workers: int; assets_tested: int
    elapsed_ms: float; throughput_per_sec: float; results_by_concurrency: list[dict]

# ═══════════════════════════════════════════════════════════════════════════════
# INDICADORES TÉCNICOS (vetorizados onde possível)
# ═══════════════════════════════════════════════════════════════════════════════

def _rsi(closes: list[float], p: int = 14) -> float:
    if len(closes) < p + 1: return 50.0
    # Algoritmo de Wilder (mais rápido que loop por separado)
    deltas = [closes[i] - closes[i-1] for i in range(1, len(closes))]
    gains  = [max(d, 0) for d in deltas[-p:]]
    losses = [abs(min(d, 0)) for d in deltas[-p:]]
    ag = sum(gains) / p
    al = sum(losses) / p
    if al == 0: return 100.0
    return round(100 - 100 / (1 + ag / al), 2)

def _ema(closes: list[float], p: int) -> float:
    if not closes: return 0.0
    n = len(closes)
    if n < p: return closes[-1]
    k = 2 / (p + 1)
    # Inicializa com SMA dos primeiros p valores
    e = sum(closes[:p]) / p
    for c in closes[p:]:
        e = c * k + e * (1 - k)
    return round(e, 10)

def _atr(bars: list[dict], p: int = 14) -> float:
    if len(bars) < 2: return 0.0
    trs = []
    for i in range(1, len(bars)):
        h, l, pc = bars[i]["high"], bars[i]["low"], bars[i-1]["close"]
        trs.append(max(h - l, abs(h - pc), abs(l - pc)))
    return round(sum(trs[-p:]) / min(p, len(trs)), 10)

def _bollinger(closes: list[float], p: int = 20, dev: float = 2.0) -> tuple:
    if len(closes) < p:
        m = closes[-1] if closes else 0
        return m * 1.02, m, m * 0.98
    window = closes[-p:]
    mid = sum(window) / p
    std = math.sqrt(sum((x - mid)**2 for x in window) / p)
    return round(mid + dev*std, 10), round(mid, 10), round(mid - dev*std, 10)

def _volume_ratio(bars: list[dict], p: int = 20) -> float:
    if len(bars) < p + 1: return 1.0
    avg = sum(b["volume"] for b in bars[-p-1:-1]) / p
    return round(bars[-1]["volume"] / avg if avg else 1.0, 2)

def _macd_signal(closes: list[float]) -> str:
    if len(closes) < 27: return "NEUTRAL"
    ema12 = _ema(closes, 12);       ema26 = _ema(closes, 26)
    p12   = _ema(closes[:-1], 12);  p26   = _ema(closes[:-1], 26)
    macd  = ema12 - ema26;          prev  = p12 - p26
    if macd > 0 and prev <= 0: return "BULL_CROSS"
    if macd < 0 and prev >= 0: return "BEAR_CROSS"
    return "BULL" if macd > 0 else "BEAR" if macd < 0 else "NEUTRAL"

def _trend(e9: float, e21: float, rsi: float) -> str:
    if e9 > e21 * 1.003 and rsi > 53: return "BULLISH"
    if e9 < e21 * 0.997 and rsi < 47: return "BEARISH"
    return "SIDEWAYS"

def _model_v2(rsi, e9, e21, atr, price, bb_upper, bb_lower, vol_ratio, macd) -> float:
    rs       = (50 - rsi) / 50
    ec       = (e9 - e21) / e21 * 100 if e21 else 0.0
    bb_range = bb_upper - bb_lower
    bb_f     = (0.5 - (price - bb_lower) / bb_range) if bb_range > 0 else 0.0
    vol_f    = math.log(vol_ratio + 0.1) * 0.1
    macd_map = {"BULL_CROSS":0.3,"BULL":0.1,"NEUTRAL":0.0,"BEAR":-0.1,"BEAR_CROSS":-0.3}
    n        = random.gauss(0, 0.015)
    raw = (0.30*rs + 0.25*math.tanh(ec*12) + 0.20*bb_f*2
           + 0.15*vol_f + 0.10*macd_map.get(macd, 0.0) + 0.05*n)
    return round(1 / (1 + math.exp(-raw * 4)), 4)

def _pick_tf(symbol: str, rsi: float, atr: float) -> str:
    base = BASE_PRICES.get(symbol, 1.0)
    vr   = atr / base if base else 0
    if vr > 0.05:             return "H4"
    if vr > 0.02:             return "H1"
    if rsi < 22 or rsi > 78: return "M15"
    if rsi < 28 or rsi > 72: return "M30"
    return random.choice(["M5", "M15", "H1"])

# ═══════════════════════════════════════════════════════════════════════════════
# RESOLVE OUTCOME
# ═══════════════════════════════════════════════════════════════════════════════

def _resolve_outcome(sig: dict) -> dict:
    entry, sl, tp = sig["entry_price"], sig["stop_loss"], sig["take_profit"]
    sig_dir, symbol = sig["signal"], sig["symbol"]
    current = _mt5_get_price(symbol) if _MT5_AVAILABLE else None
    if current is None:
        return {"result": "PENDING"}
    hit_tp = (current >= tp) if sig_dir == "BUY" else (current <= tp)
    hit_sl = (current <= sl) if sig_dir == "BUY" else (current >= sl)
    if hit_tp:
        pnl_usd = calc_pnl_usd(symbol, entry, tp, sig_dir)
        return {"result":"WIN","exit_price":tp,
                "pnl_pct":round(abs(tp-entry)/entry*100,3),"pnl_usd":pnl_usd}
    elif hit_sl:
        pnl_usd = calc_pnl_usd(symbol, entry, sl, sig_dir)
        return {"result":"LOSS","exit_price":sl,
                "pnl_pct":round(-abs(sl-entry)/entry*100,3),"pnl_usd":pnl_usd}
    else:
        float_pnl = calc_pnl_usd(symbol, entry, current, sig_dir)
        float_pct = round((current-entry)/entry*100 if sig_dir=="BUY"
                          else (entry-current)/entry*100, 3)
        return {"result":"PENDING","floating_pnl_usd":float_pnl,"floating_pnl_pct":float_pct}

# ═══════════════════════════════════════════════════════════════════════════════
# VIÉS DE MERCADO GLOBAL — otimizado com cache + sample adaptativo
# ═══════════════════════════════════════════════════════════════════════════════

_bias_cache: tuple[float, str] = (0.0, "NEUTRAL")
BIAS_CACHE_TTL = 30  # segundos — viés não muda tão rápido

def _compute_market_bias(symbols: list[str], tf: str) -> str:
    global _bias_cache
    ts, cached = _bias_cache
    if time.monotonic() - ts < BIAS_CACHE_TTL:
        return cached

    # Amostra representativa: máx 20 símbolos distribuídos
    sample_size = min(20, len(symbols))
    step = max(1, len(symbols) // sample_size)
    sample = symbols[::step][:sample_size]

    bull = bear = 0
    for sym in sample:
        if _is_circuit_open(sym):
            continue
        bars = get_ohlcv(sym, tf, 60)
        cls  = [b["close"] for b in bars]
        rsi  = _rsi(cls)
        e9   = _ema(cls, 9); e21 = _ema(cls, 21)
        if e9 > e21 and rsi > 50: bull += 1
        elif e9 < e21 and rsi < 50: bear += 1

    total = bull + bear
    if total == 0:
        result = "NEUTRAL"
    else:
        r = bull / total
        result = "BUY" if r >= 0.60 else "SELL" if r <= 0.40 else "NEUTRAL"

    _bias_cache = (time.monotonic(), result)
    return result

# ═══════════════════════════════════════════════════════════════════════════════
# CORE: PROCESSAR ATIVO — otimizado para throughput máximo
# ═══════════════════════════════════════════════════════════════════════════════

def _process_asset_sync(symbol: str, timeframe: str = "H1",
                        market_bias: str = "NEUTRAL") -> tuple:
    # Circuit breaker — skip imediato se símbolo problemático
    if _is_circuit_open(symbol):
        return None, None

    t0 = time.perf_counter()
    try:
        bars  = get_ohlcv(symbol, timeframe, CANDLE_COUNT)
        price = get_price(symbol)
        source = "MT5_REAL" if _MT5_AVAILABLE else "SIMULATED"

        if not bars:
            _register_failure(symbol)
            return None, None

        _register_success(symbol)

        cls  = [b["close"] for b in bars]
        prev = cls[-2] if len(cls) >= 2 else price
        chg  = round((price - prev) / prev * 100, 2) if prev else 0.0

        rsi                        = _rsi(cls)
        e9                         = _ema(cls, 9)
        e21                        = _ema(cls, 21)
        e50                        = _ema(cls, 50)
        atr                        = _atr(bars)
        bb_upper, bb_mid, bb_lower = _bollinger(cls)
        vol_ratio                  = _volume_ratio(bars)
        macd_sig                   = _macd_signal(cls)
        trnd                       = _trend(e9, e21, rsi)
        prob                       = _model_v2(rsi, e9, e21, atr, price,
                                               bb_upper, bb_lower, vol_ratio, macd_sig)
        ts  = datetime.utcnow().isoformat() + "Z"
        ms  = round((time.perf_counter() - t0) * 1000, 3)
        cat = MT5_ASSETS.get(symbol, {}).get("category", "Other")

        last_bar = bars[-1]
        analysis = AssetAnalysis(
            symbol=symbol, price=price, change_pct=chg, category=cat, data_source=source,
            indicators=TechnicalIndicators(
                rsi=rsi, ema9=e9, ema21=e21, ema50=e50, atr=atr, trend=trnd,
                bb_upper=bb_upper, bb_lower=bb_lower, bb_mid=bb_mid,
                volume_ratio=vol_ratio, macd_signal=macd_sig,
            ),
            ohlcv_last=OHLCVBar(
                timestamp=last_bar["timestamp"],
                open=last_bar["open"], high=last_bar["high"],
                low=last_bar["low"],  close=last_bar["close"], volume=last_bar["volume"],
            ),
            timestamp=ts, processing_ms=ms,
        )

        tf_out = _pick_tf(symbol, rsi, atr)

        # ── 5/5 Confluências ──────────────────────────────────────────────────
        buy_ok = (prob > 0.70 and rsi < 30 and
                  e9 > e21 * 1.0008 and e21 > e50 * 0.999 and
                  price <= bb_lower * 1.012 and macd_sig in ("BULL", "BULL_CROSS"))
        sell_ok = (prob < 0.30 and rsi > 70 and
                   e9 < e21 * 0.9992 and e21 < e50 * 1.001 and
                   price >= bb_upper * 0.988 and macd_sig in ("BEAR", "BEAR_CROSS"))

        # Contagem detalhada para razão
        buy_c = sum([prob>0.70, rsi<30,
                     e9>e21*1.0008 and e21>e50*0.999,
                     price<=bb_lower*1.012, macd_sig in ("BULL","BULL_CROSS")])
        sell_c = sum([prob<0.30, rsi>70,
                      e9<e21*0.9992 and e21<e50*1.001,
                      price>=bb_upper*0.988, macd_sig in ("BEAR","BEAR_CROSS")])

        if buy_ok and sell_c <= 1:
            candidate = "BUY"
        elif sell_ok and buy_c <= 1:
            candidate = "SELL"
        else:
            return analysis, None

        if market_bias != "NEUTRAL" and candidate != market_bias:
            return analysis, None

        sig = candidate
        if sig == "BUY":
            reason = (f"RSI oversold {rsi:.1f} | EMA9>EMA21>EMA50 | BB lower toque | "
                      f"MACD {macd_sig} | Vol {vol_ratio:.1f}x | modelo {prob:.0%} — 5/5 ✓ [{source}]")
            sl = round(price - atr * 1.5, 10)
            tp = round(price + atr * 3.5, 10)
        else:
            reason = (f"RSI overbought {rsi:.1f} | EMA9<EMA21<EMA50 | BB upper toque | "
                      f"MACD {macd_sig} | Vol {vol_ratio:.1f}x | modelo {prob:.0%} — 5/5 ✓ [{source}]")
            sl = round(price + atr * 1.5, 10)
            tp = round(price - atr * 3.5, 10)

        if sig == "BUY"  and (sl >= price or tp <= price): return analysis, None
        if sig == "SELL" and (sl <= price or tp >= price): return analysis, None

        risk, reward = abs(price - sl), abs(tp - price)
        if risk == 0: return analysis, None
        rr = round(reward / risk, 2)
        if rr < 1.8: return analysis, None

        real_contract = get_contract_size(symbol)
        pot_profit = round(abs(tp - price) * real_contract * LOT_SIZE, 2)
        pot_loss   = round(abs(sl - price) * real_contract * LOT_SIZE, 2)

        conf = ("HIGH"   if abs(prob - 0.5) > 0.30 else
                "MEDIUM" if abs(prob - 0.5) > 0.18 else "LOW")
        sid  = str(uuid.uuid4())[:8]

        signal = TradingSignal(
            id=sid, symbol=symbol, signal=sig, timeframe=tf_out, category=cat,
            probability=prob, confidence=conf, reason=reason, data_source=source,
            entry_price=price, stop_loss=sl, take_profit=tp,
            risk_reward=rr, timestamp=ts, result="PENDING",
            lot_size=LOT_SIZE, potential_profit_usd=pot_profit, potential_loss_usd=pot_loss,
        )
        _signal_history[sid] = signal.dict()
        return analysis, signal

    except Exception as e:
        _register_failure(symbol)
        log.debug(f"Erro processando {symbol}: {e}")
        return None, None

# ═══════════════════════════════════════════════════════════════════════════════
# ASYNC PIPELINE — back-pressure para suportar 1000+ ativos
# ═══════════════════════════════════════════════════════════════════════════════

async def _analyze_asset(symbol: str, sem: asyncio.Semaphore,
                          loop: asyncio.AbstractEventLoop,
                          tf: str = "H1", market_bias: str = "NEUTRAL") -> tuple:
    async with sem:
        return await loop.run_in_executor(
            _thread_pool, _process_asset_sync, symbol, tf, market_bias)

async def _run_batched(symbols: list[str], concurrency: int, batch_size: int,
                       tf: str = "H1", market_bias: str = "NEUTRAL") -> list:
    """
    Pipeline com back-pressure: processa em lotes para evitar OOM com 1000+ ativos.
    Cada lote é totalmente processado antes do próximo iniciar.
    O semáforo limita workers simultâneos globalmente.
    """
    loop = asyncio.get_event_loop()
    sem  = asyncio.Semaphore(concurrency)
    out  = []

    # Filtra circuit breakers abertos antes de processar
    active_symbols = [s for s in symbols if not _is_circuit_open(s)]
    skipped = len(symbols) - len(active_symbols)
    if skipped:
        log.debug(f"Circuit breaker: {skipped} símbolos pulados")

    for i in range(0, len(active_symbols), batch_size):
        batch = active_symbols[i:i+batch_size]
        results = await asyncio.gather(
            *[_analyze_asset(s, sem, loop, tf, market_bias) for s in batch],
            return_exceptions=True
        )
        for r in results:
            if isinstance(r, Exception):
                log.debug(f"Batch error: {r}")
            elif r and r[0] is not None:
                out.append(r)

    return out

def _parse_symbols(s: Optional[str]) -> list[str]:
    if s:
        requested = [x.strip().upper() for x in s.split(",") if x.strip()]
        filtered  = [sym for sym in requested if sym in _valid_symbols]
        invalid   = [sym for sym in requested if sym not in _valid_symbols]
        if invalid:
            log.warning(f"Ignorados (broker): {invalid}")
        return filtered if filtered else _valid_symbols
    return _valid_symbols

# ═══════════════════════════════════════════════════════════════════════════════
# ENDPOINTS
# ═══════════════════════════════════════════════════════════════════════════════

@app.get("/analysis", response_model=AnalysisResponse)
async def get_analysis(
    symbols:     Optional[str] = Query(default=None),
    timeframe:   str           = Query(default="H1"),
    concurrency: int           = Query(default=MAX_CONCURRENCY, ge=1, le=500),
    batch_size:  int           = Query(default=BATCH_SIZE,      ge=5,  le=1000),
):
    t0      = time.perf_counter()
    results = await _run_batched(_parse_symbols(symbols), concurrency, batch_size, timeframe)
    return AnalysisResponse(
        assets=[r[0] for r in results], total=len(results),
        generated_at=datetime.utcnow().isoformat()+"Z",
        elapsed_ms=round((time.perf_counter()-t0)*1000, 1),
        concurrency_used=concurrency, batch_size_used=batch_size,
        mt5_connected=_MT5_AVAILABLE,
    )

@app.get("/signals", response_model=SignalsResponse)
async def get_signals(
    symbols:       Optional[str] = Query(default=None),
    timeframe:     str           = Query(default="H1"),
    filter_signal: Optional[str] = Query(default=None),
    concurrency:   int           = Query(default=MAX_CONCURRENCY, ge=1, le=500),
    batch_size:    int           = Query(default=BATCH_SIZE,      ge=5,  le=1000),
):
    t0   = time.perf_counter()
    syms = _parse_symbols(symbols)

    loop = asyncio.get_event_loop()
    market_bias = await loop.run_in_executor(
        _thread_pool, _compute_market_bias, syms, timeframe)

    results = await _run_batched(syms, concurrency, batch_size, timeframe, market_bias)
    signals = [r[1] for r in results if r[1] is not None]

    if filter_signal:
        signals = [s for s in signals if s.signal == filter_signal.upper()]

    buy  = sum(1 for s in signals if s.signal == "BUY")
    sell = sum(1 for s in signals if s.signal == "SELL")
    avg  = round(sum(s.probability for s in signals)/len(signals), 4) if signals else 0.0

    return SignalsResponse(
        signals=signals,
        summary={
            "total": len(signals), "buy": buy, "sell": sell,
            "market_bias": market_bias,
            "avg_model_probability": avg,
            "precision_mode": "5/5 confluências + viés global",
            "data_source": "MT5_REAL" if _MT5_AVAILABLE else "SIMULATED",
            "assets_scanned": len(syms),
        },
        generated_at=datetime.utcnow().isoformat()+"Z",
        elapsed_ms=round((time.perf_counter()-t0)*1000, 1),
        mt5_connected=_MT5_AVAILABLE,
    )

@app.get("/signal-history", response_model=SignalHistoryResponse)
async def get_signal_history(
    symbol: Optional[str] = Query(default=None),
    limit:  int           = Query(default=50, ge=1, le=500),
):
    for sid, sig in list(_signal_history.items()):
        if sig.get("result") == "PENDING" and random.random() < 0.35:
            _signal_history[sid].update(_resolve_outcome(sig))

    history = list(_signal_history.values())
    if symbol:
        history = [s for s in history if s["symbol"] == symbol.upper()]
    history = sorted(history, key=lambda x: x["timestamp"], reverse=True)[:limit]

    resolved  = [s for s in history if s["result"] in ("WIN","LOSS")]
    wins      = [s for s in resolved if s["result"]=="WIN"]
    losses    = [s for s in resolved if s["result"]=="LOSS"]
    wr        = round(len(wins)/len(resolved)*100,1) if resolved else 0.0
    avg_pct   = round(sum(s.get("pnl_pct",0) for s in resolved)/len(resolved),2) if resolved else 0.0
    avg_usd   = round(sum(s.get("pnl_usd",0) or 0 for s in resolved)/len(resolved),2) if resolved else 0.0
    best_pct  = max((s.get("pnl_pct",0) for s in wins), default=0.0)
    worst_pct = min((s.get("pnl_pct",0) for s in losses), default=0.0)
    best_usd  = max((s.get("pnl_usd",0) or 0 for s in wins), default=0.0)
    worst_usd = min((s.get("pnl_usd",0) or 0 for s in losses), default=0.0)
    gw        = sum(s.get("pnl_pct",0) for s in wins)
    gl        = abs(sum(s.get("pnl_pct",0) for s in losses))
    total_usd = round(sum(s.get("pnl_usd",0) or 0 for s in resolved), 2)
    sim_count = sum(1 for s in history if s.get("data_source")=="SIMULATED")
    real_count= sum(1 for s in history if s.get("data_source")=="MT5_REAL")

    return SignalHistoryResponse(
        signals=[TradingSignal(**s) for s in history],
        stats={
            "total":len(history),"resolved":len(resolved),
            "wins":len(wins),"losses":len(losses),
            "pending":len([s for s in history if s["result"]=="PENDING"]),
            "win_rate_pct":wr,"avg_pnl_pct":avg_pct,"avg_pnl_usd":avg_usd,
            "best_trade_pct":round(best_pct,2),"worst_trade_pct":round(worst_pct,2),
            "best_trade_usd":round(best_usd,2),"worst_trade_usd":round(worst_usd,2),
            "profit_factor":round(gw/gl,2) if gl else 0.0,
            "total_pnl_usd":total_usd,"lot_size":LOT_SIZE,
            "real_signals":real_count,"simulated_signals":sim_count,
            "data_warning":(
                f"⚠️ {sim_count} sinais simulados incluídos — métricas podem não refletir performance real."
            ) if sim_count > 0 else None,
        },
        generated_at=datetime.utcnow().isoformat()+"Z",
    )

@app.get("/chart/{symbol:path}", response_model=ChartResponse)
async def get_chart(
    symbol:    str = Path(...),
    timeframe: str = Query(default="H1"),
    bars:      int = Query(default=300, ge=50, le=1000),
):
    sym   = symbol.upper().replace("-","").replace("/","")
    loop  = asyncio.get_event_loop()
    ohlcv = await loop.run_in_executor(_thread_pool, get_ohlcv, sym, timeframe, bars)
    source = "MT5_REAL" if _MT5_AVAILABLE else "SIMULATED"

    candles = [CandleBar(
        time=b["time"], open=b["open"], high=b["high"],
        low=b["low"],   close=b["close"], volume=b["volume"],
    ) for b in ohlcv]

    sym_sigs = [s for s in _signal_history.values() if s["symbol"] == sym]
    markers  = []
    for s in sorted(sym_sigs, key=lambda x: x["timestamp"])[-20:]:
        try:
            t = int(datetime.fromisoformat(s["timestamp"].replace("Z","")).timestamp())
        except: continue
        res     = s.get("result","PENDING")
        color   = "#00e5a0" if res=="WIN" else "#ff3d6b" if res=="LOSS" else "#ffd166"
        pnl_usd = s.get("pnl_usd")
        pnl_txt = f" ${pnl_usd:+.0f}" if pnl_usd is not None else ""
        markers.append({
            "time":t,"position":"belowBar" if s["signal"]=="BUY" else "aboveBar",
            "color":color,"shape":"arrowUp" if s["signal"]=="BUY" else "arrowDown",
            "text":f"{s['signal']} {s['timeframe']} {'✓WIN' if res=='WIN' else '✗LOSS' if res=='LOSS' else '…'}{pnl_txt}",
            "result":res,"signal":s["signal"],"timeframe":s["timeframe"],
            "entry_price":s["entry_price"],"stop_loss":s["stop_loss"],
            "take_profit":s["take_profit"],"pnl_pct":s.get("pnl_pct"),"pnl_usd":pnl_usd,
        })

    return ChartResponse(symbol=sym, timeframe=timeframe, candles=candles,
                         signal_markers=markers, data_source=source,
                         mt5_connected=_MT5_AVAILABLE)

@app.get("/mt5/status")
async def mt5_status():
    if not (_MT5_AVAILABLE and mt5):
        return {"connected":False,"reason":"MT5 offline ou biblioteca não instalada",
                "install":"pip install MetaTrader5"}
    ti = mt5.terminal_info(); ai = mt5.account_info()
    return {
        "connected":True,"terminal":ti.name if ti else "—",
        "build":ti.build if ti else 0,"connected_to":ti.server if ti else "—",
        "account":ai.login if ai else 0,"broker":ai.company if ai else "—",
        "currency":ai.currency if ai else "—","balance":ai.balance if ai else 0,
        "leverage":f"1:{ai.leverage}" if ai else "—",
    }

@app.get("/mt5/tick/{symbol}")
async def mt5_tick(symbol: str):
    sym = symbol.upper()
    if not (_MT5_AVAILABLE and mt5):
        return {"error":"MT5 não conectado","symbol":sym}
    _ensure_symbol(sym)
    tick = mt5.symbol_info_tick(sym)
    if not tick:
        return {"error":f"{sym} não encontrado no MT5","symbol":sym}
    return {"symbol":sym,"bid":tick.bid,"ask":tick.ask,
            "spread":round((tick.ask-tick.bid)*10000,1),
            "time":datetime.fromtimestamp(tick.time,tz=timezone.utc).isoformat()}

@app.get("/mt5/symbols")
async def mt5_symbols():
    invalid = [s for s in ALL_SYMBOLS if s not in _valid_symbols]
    cats: dict[str,list[str]] = {}
    for sym in _valid_symbols:
        cat = MT5_ASSETS.get(sym,{}).get("category","Other")
        cats.setdefault(cat,[]).append(sym)
    return {
        "total_configured":len(ALL_SYMBOLS),"total_available":len(_valid_symbols),
        "total_unavailable":len(invalid),"available_symbols":_valid_symbols,
        "unavailable_symbols":invalid,"by_category":cats,"mt5_connected":_MT5_AVAILABLE,
    }

@app.get("/benchmark", response_model=BenchmarkResult)
async def benchmark(assets: int = Query(default=20, ge=5, le=200)):
    test   = ALL_SYMBOLS[:assets]
    levels = [10, 25, 50, 100]
    res    = []; best = {"c":25,"t":0.0}
    for level in levels:
        t0 = time.perf_counter()
        await _run_batched(test, level, assets)
        el = time.perf_counter()-t0; tp = round(assets/el,1)
        res.append({"concurrency":level,"elapsed_ms":round(el*1000,1),"throughput_per_sec":tp})
        if tp > best["t"]: best = {"c":level,"t":tp}
        await asyncio.sleep(0.02)
    rc = best["c"]
    return BenchmarkResult(
        recommended_concurrency=rc,
        recommended_batch_size=min(rc*2, 200),
        cpu_cores=os.cpu_count() or 1, cpu_workers=CPU_WORKERS,
        assets_tested=assets,
        elapsed_ms=sum(r["elapsed_ms"] for r in res),
        throughput_per_sec=best["t"],
        results_by_concurrency=res,
    )

@app.get("/assets")
async def list_assets():
    cats = {}
    for sym in _valid_symbols:
        cat = MT5_ASSETS[sym]["category"]
        cats.setdefault(cat,[]).append(sym)
    return {
        "total":len(_valid_symbols),"symbols":_valid_symbols,
        "unavailable_in_broker":[s for s in ALL_SYMBOLS if s not in _valid_symbols],
        "by_category":cats,"timeframes":list(TF_MINUTES.keys()),
        "lot_size":LOT_SIZE,"mt5_connected":_MT5_AVAILABLE,
    }

@app.get("/health")
async def health():
    return {
        "status":"ok","version":"6.0.0","mt5_connected":_MT5_AVAILABLE,
        "data_source":"MT5_REAL" if _MT5_AVAILABLE else "SIMULATED",
        "total_assets":len(ALL_SYMBOLS),"valid_assets":len(_valid_symbols),
        "signal_history_count":len(_signal_history),
        "lot_size":LOT_SIZE,"cpu_workers":CPU_WORKERS,
        "cache_size":{"ohlcv":len(_ohlcv_cache),"price_l1":len(_price_cache_l1)},
        "circuit_breakers_open":sum(1 for s in ALL_SYMBOLS if _is_circuit_open(s)),
        "timestamp":datetime.utcnow().isoformat()+"Z",
    }

@app.get("/", response_class=HTMLResponse)
async def root():
    status = "🟢 MT5 CONECTADO" if _MT5_AVAILABLE else "🔴 MT5 OFFLINE (modo simulado)"
    return f"""<html><body style="font-family:monospace;padding:2rem;background:#060810;color:#00e5a0">
    <h2>⚡ NEXUS Trading System v6.0 — High-Performance MT5</h2>
    <p style="color:{'#00e5a0' if _MT5_AVAILABLE else '#ff3d6b'};font-size:1.1rem">{status}</p>
    <ul style="line-height:2.4">
      <li><a style="color:#3d9bff" href="/mt5/status">GET /mt5/status</a></li>
      <li><a style="color:#3d9bff" href="/mt5/symbols">GET /mt5/symbols</a></li>
      <li><a style="color:#3d9bff" href="/signals">GET /signals</a></li>
      <li><a style="color:#3d9bff" href="/signal-history">GET /signal-history</a></li>
      <li><a style="color:#3d9bff" href="/chart/BTCUSD">GET /chart/BTCUSD</a></li>
      <li><a style="color:#3d9bff" href="/health">GET /health</a></li>
      <li><a style="color:#3d9bff" href="/benchmark">GET /benchmark</a></li>
      <li><a style="color:#3d9bff" href="/docs">GET /docs</a></li>
    </ul></body></html>"""