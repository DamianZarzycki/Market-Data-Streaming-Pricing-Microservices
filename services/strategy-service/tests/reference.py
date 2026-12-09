"""Pandas reference implementations used to cross-check strategy indicator behavior."""

import numpy as np
import pandas as pd

WAIT, FLAT, LONG = "WAIT", "FLAT", "LONG"

def simulate_trend(n=756, seed=5, vol=0.18):
    """Generate a piecewise-drift geometric price path for trend-following tests."""
    rng = np.random.default_rng(seed)
    drift = np.repeat([0.35, -0.30, 0.25], [n // 3, n // 3, n - 2 * (n // 3)])
    daily = drift / 252 + vol / np.sqrt(252) * rng.standard_normal(n)
    return 100 * np.exp(np.cumsum(daily))

def simulate_range(n=756, seed=17, theta=0.05, vol=0.012):
    """Generate a mean-reverting price path for range-bound strategy tests."""
    rng = np.random.default_rng(seed)
    x = np.zeros(n)
    for t in range(1, n):
        x[t] = x[t - 1] - theta * x[t - 1] + vol * rng.standard_normal()
    return 100 * np.exp(x)

def sma(price, n):
    """Return the simple moving average of `price` over `n` periods."""
    return price.rolling(n).mean() # ready from t = n - 1

def ema(price, span):
    """Return the exponential moving average of `price` for the given span."""
    out = price.ewm(span=span, adjust=False).mean() # ema[0] = price[0]
    out.iloc[: span - 1] = np.nan # ready from t = span - 1
    return out

def rolling_std(price, n):
    """Return the rolling sample standard deviation of `price` over `n` periods."""
    return price.rolling(n).std() # ddof = 1, ready from t = n - 1

def rsi(price, n):
    """Return Wilder-style RSI of `price` over `n` periods."""
    delta = price.diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)
    avg_gain = gain.ewm(alpha=1 / n, adjust=False).mean() # avg[1] = gain[1]
    avg_loss = loss.ewm(alpha=1 / n, adjust=False).mean()
    out = 100 - 100 / (1 + avg_gain / avg_loss)
    out[(avg_loss == 0) & (avg_gain > 0)] = 100.0
    out[(avg_loss == 0) & (avg_gain == 0)] = 50.0
    out.iloc[:n] = np.nan # ready from t = n
    return out

def donchian(price, n):
    """Return prior-window Donchian upper and lower channels for `price`."""
    upper = price.rolling(n).max().shift(1) # previous n bars, ready from t = n
    lower = price.rolling(n).min().shift(1)
    return upper, lower

def bollinger(price, n, k):
    """Return Bollinger mid, upper, and lower bands for `price`."""
    mid = sma(price, n)
    std = rolling_std(price, n)
    return mid, mid + k * std, mid - k * std

def _carry(enter, exit_, ready):
    """State machine: WAIT until ready, then LONG on `enter`, FLAT on `exit_`, else keep."""
    state, out = FLAT, []
    for t in range(len(ready)):
        if not ready.iloc[t]:
            out.append(WAIT)
            continue
        if enter.iloc[t]:
            state = LONG
        elif exit_.iloc[t]:
            state = FLAT
        out.append(state)
    return pd.Series(out, index=ready.index)

def sma_crossover(price, fast=20, slow=50):
    f, s = sma(price, fast), sma(price, slow)
    ready = s.notna()
    return _carry(f > s, f <= s, ready)
    
def ema_crossover(price, fast=12, slow=26):
    f, s = ema(price, fast), ema(price, slow)
    ready = s.notna()
    return _carry(f > s, f <= s, ready)

def donchian_breakout(price, window=20):
    upper, lower = donchian(price, window)
    ready = upper.notna()
    return _carry(price > upper, price < lower, ready)

def bollinger_reversion(price, window=20, k=2.0):
    mid, upper, lower = bollinger(price, window, k)
    ready = mid.notna()
    return _carry(price < lower, price > mid, ready)

def rsi_reversion(price, window=14, oversold=30, exit_at=50):
    r = rsi(price, window)
    ready = r.notna()
    return _carry(r < oversold, r > exit_at, ready)

STRATEGIES = {
"sma_crossover": sma_crossover,
"ema_crossover": ema_crossover,
"donchian_breakout": donchian_breakout,
"bollinger_reversion": bollinger_reversion,
"rsi_reversion": rsi_reversion,
}