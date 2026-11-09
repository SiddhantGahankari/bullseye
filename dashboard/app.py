"""Streamlit dashboard for market analysts: live features, history and risk.

Run with:
    streamlit run dashboard/app.py

Every sidebar setting and the open tab are kept in the page URL, so a view can be
bookmarked or shared as a link.
"""

import math
import os
import time
from datetime import UTC, datetime, timedelta

import altair as alt
import pandas as pd
import streamlit as st

from config.settings import DEFAULT_SYMBOLS
from dashboard.analytics import (
    add_metrics,
    drawdown_series,
    intraday_profile,
    log_returns,
    price_matrix,
    risk_summary,
)
from dashboard.client import ServingApiClient, ServingClientConfig
from dashboard.history import build_history_query, run_history_query

DEFAULT_API_URL = os.environ.get("BULLSEYE_SERVING_API_URL", "http://localhost:8000")
DEFAULT_WATCHLIST = ", ".join(DEFAULT_SYMBOLS)  # the symbols ingestion streams
HISTORY_LIMIT = 500  # snapshots kept per session for the live view
HISTORY_RANGES = {
    "15 min": timedelta(minutes=15),
    "1 hour": timedelta(hours=1),
    "6 hours": timedelta(hours=6),
    "1 day": timedelta(days=1),
    "7 days": timedelta(days=7),
}
URL = "query-params"  # widgets bound to the page URL
UP, DOWN = "#0f9d58", "#db4437"

FEATURE_LABELS = {
    "vwap": "VWAP",
    "mid_price": "Mid",
    "spread": "Spread ($)",
    "open_price": "Open",
    "high_price": "High",
    "low_price": "Low",
    "close_price": "Last",
    "volume": "Volume",
    "trade_count": "Trades",
    "quote_count": "Quotes",
    "trade_intensity": "Trades / s",
    "volume_intensity": "Shares / s",
    "spread_bps": "Spread (bps)",
    "range": "Range ($)",
    "range_bps": "Range (bps)",
    "range_position": "Pos. in Range %",
    "change_pct": "Change %",
    "vwap_dev_bps": "vs VWAP (bps)",
    "dollar_volume": "$ Volume",
    "avg_trade_size": "Avg Trade Size",
    "quote_trade_ratio": "Quotes / Trade",
    "freshness_s": "Data Age (s)",
    "return_pct": "Return %",
    "vol_window_pct": "Vol / Window %",
    "vol_annual_pct": "Ann. Vol % (est.)",
    "max_drawdown_pct": "Max Drawdown %",
    "beta": "Beta",
    "corr": "Correlation",
    "avg_spread_bps": "Avg Spread (bps)",
    "windows": "Windows",
    "first": "First",
    "last": "Last",
    "high": "High",
    "low": "Low",
}
PRICE_KEYS = ["open_price", "high_price", "low_price", "close_price", "vwap", "mid_price"]
STATUS_COLORS = alt.Scale(domain=["FRESH", "STALE", "MISSING"], range=[UP, "#f4b400", DOWN])
# Column order for the overview table: what an analyst scans first, then liquidity.
OVERVIEW_COLUMNS = [
    "symbol", "close_price", "change_pct", "vwap", "vwap_dev_bps", "spread_bps",
    "range_position", "range_bps", "dollar_volume", "volume", "trade_count",
    "avg_trade_size", "quote_trade_ratio", "trade_intensity", "freshness_s", "status", "alerts",
]

GLOSSARY = """
| Metric | Meaning |
|---|---|
| **Window** | Every value describes one aggregation window of trades and quotes, not a full session. |
| **Last / Change %** | Last is the most recent trade in the window. Change % compares it with the window's first trade (Open), so it is the move over roughly the last 1 to 5 minutes, not a daily change. |
| **VWAP / vs VWAP (bps)** | Volume-weighted average price; how far Last trades above (+) or below (-) it. |
| **Spread (bps)** | Bid-ask spread as basis points of the mid price. Lower means cheaper to trade. |
| **Range (bps) / Pos. in Range %** | High minus low as bps of mid; where Last sits in that range (0 = at the low, 100 = at the high). |
| **$ Volume** | VWAP x volume: the traded notional in the window. |
| **Avg Trade Size / Quotes per Trade** | Shares per trade; quote updates per trade (high values = heavy quoting, little trading). |
| **Data Age** | Seconds since the window ended. Above the staleness limit the row is STALE. |
| **Return %** | Change in Last from the first to the last window of the chosen period. |
| **Ann. Vol % (est.)** | Std. dev. of window log returns, scaled to a year of US trading hours (252 x 6.5 h). An estimate. |
| **Max Drawdown %** | Largest fall from a running peak during the period. |
| **Beta / Correlation** | Sensitivity and correlation of window returns to the chosen benchmark symbol. |
"""

# Neutral translucent colors so the page reads well in both light and dark themes.
CSS = """
<style>
.block-container {padding-top: 1.6rem; padding-bottom: 2rem;}
div[data-testid="stMetric"] {
    background: rgba(128,128,128,.07);
    border: 1px solid rgba(128,128,128,.2);
    border-radius: 10px; padding: 10px 14px;
}
/* shrink with the card and wrap instead of cutting values off with "..." */
div[data-testid="stMetricValue"] {font-size: clamp(1.0rem, 2vw, 1.65rem);}
div[data-testid="stMetricValue"] > div {white-space: normal; overflow: visible; text-overflow: clip; overflow-wrap: anywhere;}
div[data-testid="stMetricLabel"] p {font-size: .74rem; text-transform: uppercase; letter-spacing: .04em; opacity: .75;}
.bx-pill {display:inline-block; padding:3px 10px; border-radius:999px; font-size:.78rem; font-weight:600; margin-right:4px;}
.bx-ok {background:#0f9d5822; color:#0f9d58;} .bx-warn {background:#f4b40026; color:#b07d00;}
.bx-err {background:#db443722; color:#db4437;}
.bx-sub {opacity:.7; font-size:.9rem; margin-top:-.6rem;}
</style>
"""


# ---------------------------------------------------------------- formatting


def _missing(val) -> bool:
    return val is None or (isinstance(val, float) and math.isnan(val))


def format_currency(val: float | None) -> str:
    return "N/A" if _missing(val) else f"${val:,.2f}"


def format_number(val: int | float | None) -> str:
    return "N/A" if _missing(val) else f"{val:,}"


def format_compact(val: float | None, prefix: str = "") -> str:
    """1234567 -> 1.23M, for notional and volume figures."""
    if _missing(val):
        return "N/A"
    for size, unit in ((1e12, "T"), (1e9, "B"), (1e6, "M"), (1e3, "K")):
        if abs(val) >= size:
            return f"{prefix}{val / size:,.2f}{unit}"
    return f"{prefix}{val:,.0f}"


def _fmt(val, spec: str, suffix: str = "") -> str:
    return "N/A" if val is None or pd.isna(val) else f"{val:{spec}}{suffix}"


def pill(text: str, kind: str) -> str:
    return f'<span class="bx-pill bx-{kind}">{text}</span>'


def label(col: str) -> str:
    return FEATURE_LABELS.get(col) or col.replace("_", " ").title()


def numeric_columns(df: pd.DataFrame) -> list[str]:
    return [c for c in df.select_dtypes("number").columns if c != "feature_version"]


def pick(options: list[str], preferred: str) -> int:
    return options.index(preferred) if preferred in options else 0


def parse_symbols(raw: str) -> list[str]:
    """Split a comma separated list into unique upper-case symbols, at most 100."""
    return list(dict.fromkeys(s.strip().upper() for s in raw.split(",") if s.strip()))[:100]


def signed_color(val) -> str:
    if val is None or pd.isna(val) or val == 0:
        return ""
    return f"color: {UP if val > 0 else DOWN}; font-weight: 600"


# ---------------------------------------------------------------- data


def records_to_frame(results: dict[str, dict | None]) -> pd.DataFrame:
    """Flatten batch results into one numeric row per symbol."""
    rows = []
    for sym, rec in results.items():
        if rec is None:
            rows.append({"symbol": sym, "status": "MISSING"})
            continue
        row = {
            "symbol": sym,
            "status": "STALE" if rec.get("is_stale") else "FRESH",
            "freshness_s": rec.get("freshness_seconds"),
            "feature_timestamp": pd.to_datetime(
                rec.get("feature_timestamp"), utc=True, errors="coerce"
            ),
        }
        row.update(rec.get("values", {}))
        rows.append(row)
    return add_metrics(pd.DataFrame(rows))


def alert_reasons(
    df: pd.DataFrame, *, max_spread_bps: float, min_volume: float
) -> pd.Series:
    """Explain why each row needs attention, or "" when it is fine. A 0 limit is off."""

    def reasons(row: pd.Series) -> str:
        if row.get("status") == "MISSING":
            return "no data"
        out = []
        bps, vol = row.get("spread_bps"), row.get("volume")
        if max_spread_bps and pd.notna(bps) and bps > max_spread_bps:
            out.append(f"spread {bps:.1f} bps")
        if min_volume and pd.notna(vol) and vol < min_volume:
            out.append(f"volume {vol:,.0f}")
        return ", ".join(out)

    if df.empty:
        return pd.Series(dtype=str)
    return df.apply(reasons, axis=1).astype(str)


def record_history(df: pd.DataFrame) -> None:
    """Append a snapshot to the session's rolling history for time-series charts."""
    found = df[df["status"] != "MISSING"].copy()
    if found.empty:
        return
    found["captured_at"] = pd.Timestamp.now(tz=UTC)
    hist = st.session_state.get("history")
    hist = found if hist is None else pd.concat([hist, found], ignore_index=True)
    st.session_state["history"] = hist.tail(HISTORY_LIMIT * max(1, found["symbol"].nunique()))


@st.cache_resource(show_spinner=False)
def bigquery_client():
    """One BigQuery client per dashboard process, signed in with the viewer's ADC."""
    from storage.bigquery_store import create_bigquery_client
    from storage.settings import load_bigquery_settings

    settings = load_bigquery_settings()
    return create_bigquery_client(settings), settings


# shortcut: 60 s cache per (symbols, range, minute), so auto-refresh does not
# re-run (and re-bill) the same BigQuery scan every few seconds.
@st.cache_data(ttl=60, show_spinner="Querying BigQuery...")
def load_history(
    symbols: tuple[str, ...], start: datetime, end: datetime, group: str, version: int
) -> pd.DataFrame:
    client, settings = bigquery_client()
    query = build_history_query(
        project=settings.project,
        dataset=settings.dataset,
        symbols=list(symbols),
        start=start,
        end=end,
        feature_group=group,
        feature_version=version,
    )
    df = pd.DataFrame(run_history_query(client, query))
    if df.empty:
        return df
    df["feature_timestamp"] = pd.to_datetime(df["feature_timestamp"], utc=True)
    return add_metrics(df.sort_values("feature_timestamp"))


def fetch_history(
    symbols: list[str], span: str, opts: dict, quiet: bool = False
) -> pd.DataFrame | None:
    """History for the last `span`, or None after explaining why it is unavailable."""
    end = datetime.now(UTC).replace(second=0, microsecond=0) + timedelta(minutes=1)
    try:
        return load_history(
            tuple(symbols), end - HISTORY_RANGES[span], end, opts["group"], opts["version"]
        )
    except ImportError:
        msg = "Stored history needs the BigQuery client: run `uv sync --group bigquery` and restart."
    except ValueError as err:
        msg = (
            f"Stored history is not configured ({err}). Set `BIGQUERY_PROJECT` and "
            "`BIGQUERY_DATASET`, and sign in with `gcloud auth application-default login`."
        )
    except Exception as err:
        st.error(f"BigQuery query failed: {err}")
        return None
    (st.caption if quiet else st.info)(msg)
    return None


# ---------------------------------------------------------------- charts


def line_chart(data: pd.DataFrame, x: str, metric: str, x_title: str | None, rebase: bool):
    if rebase:
        data = data.copy()
        data[metric] = data.groupby("symbol")[metric].transform(
            lambda s: s / s.iloc[0] * 100 if s.iloc[0] else s
        )
    return (
        alt.Chart(data)
        .mark_line(point=alt.OverlayMarkDef(size=12))
        .encode(
            x=alt.X(f"{x}:T", title=x_title),
            y=alt.Y(
                f"{metric}:Q",
                title=label(metric) + (" (rebased to 100)" if rebase else ""),
                scale=alt.Scale(zero=False),
                axis=alt.Axis(format=",.4~f"),  # no long float tails on flat series
            ),
            color="symbol:N",
            tooltip=[
                "symbol",
                alt.Tooltip(f"{x}:T", format="%Y-%m-%d %H:%M:%S"),
                alt.Tooltip(f"{metric}:Q", title=label(metric), format=",.4f"),
            ],
        )
        .interactive()
    )


def price_chart(data: pd.DataFrame, overlays: list[str], height: int = 320):
    """Candles (wick low to high, body open to close) with optional VWAP and
    Bollinger bands, and a volume panel underneath on the same time axis."""
    data = data.sort_values("feature_timestamp").copy()
    # Pin the time axis to the data; otherwise the bar panel pads it by hours.
    span = [data["feature_timestamp"].min().isoformat(), data["feature_timestamp"].max().isoformat()]
    x = alt.X("feature_timestamp:T", title=None, scale=alt.Scale(domain=span, nice=False, padding=0))
    up = alt.condition("datum.close_price >= datum.open_price", alt.value(UP), alt.value(DOWN))
    tooltip = [
        alt.Tooltip("feature_timestamp:T", title="Window", format="%Y-%m-%d %H:%M:%S"),
        *(alt.Tooltip(f"{c}:Q", title=label(c), format="$,.4f") for c in PRICE_KEYS[:5] if c in data),
        alt.Tooltip("volume:Q", title="Volume", format=","),
    ]
    if "Bollinger bands" in overlays:
        roll = data["close_price"].rolling(20, min_periods=5)
        data["bb_mid"], sd = roll.mean(), roll.std()
        data["bb_hi"], data["bb_lo"] = data["bb_mid"] + 2 * sd, data["bb_mid"] - 2 * sd
    base = alt.Chart(data).encode(x=x)
    y = alt.Y("low_price:Q", title="USD", scale=alt.Scale(zero=False))
    layers = [
        base.mark_rule().encode(y=y, y2="high_price:Q", color=up, tooltip=tooltip),
        base.mark_bar(size=5).encode(y="open_price:Q", y2="close_price:Q", color=up, tooltip=tooltip),
    ]
    if "Bollinger bands" in overlays:
        layers.insert(0, base.mark_area(opacity=0.12, color="#3b82f6").encode(y="bb_lo:Q", y2="bb_hi:Q"))
        layers.append(
            base.mark_line(color="#3b82f6", strokeDash=[4, 3], strokeWidth=1).encode(y="bb_mid:Q")
        )
    if "VWAP" in overlays and "vwap" in data:
        layers.append(base.mark_line(color="#8b5cf6", strokeWidth=1.5).encode(y="vwap:Q"))
    price = alt.layer(*layers).properties(height=height)
    volume = (
        base.mark_bar(opacity=0.6)
        .encode(
            y=alt.Y("volume:Q", title="Volume", axis=alt.Axis(format="~s")),
            color=up,
            tooltip=tooltip,
        )
        .properties(height=80)
    )
    return alt.vconcat(price, volume, spacing=4).resolve_scale(x="shared").interactive(bind_y=False)


def market_map(df: pd.DataFrame):
    """Tiles per symbol, biggest $ volume first, colored by Change %."""
    tiles = df.sort_values("dollar_volume", ascending=False, na_position="last").reset_index(drop=True)
    cols = min(4, max(1, len(tiles)))
    tiles["col"], tiles["row"] = tiles.index % cols, tiles.index // cols
    tiles["text"] = tiles["symbol"] + "\n" + tiles["change_pct"].map(lambda v: _fmt(v, "+.2f", "%"))
    lim = max(0.05, float(tiles["change_pct"].abs().max() or 0))
    base = alt.Chart(tiles).encode(
        x=alt.X("col:O", axis=None),
        y=alt.Y("row:O", axis=None),
        tooltip=[
            "symbol",
            alt.Tooltip("close_price:Q", title="Last", format="$,.2f"),
            alt.Tooltip("change_pct:Q", title="Change %", format="+.2f"),
            alt.Tooltip("dollar_volume:Q", title="$ Volume", format="$,.0f"),
            alt.Tooltip("spread_bps:Q", title="Spread (bps)", format=".1f"),
        ],
    )
    rect = base.mark_rect(cornerRadius=6, stroke="white", strokeWidth=2).encode(
        color=alt.Color(
            "change_pct:Q",
            title="Change %",
            scale=alt.Scale(scheme="redyellowgreen", domain=[-lim, lim], domainMid=0),
        )
    )
    text = base.mark_text(fontWeight="bold", fontSize=12, color="black", lineBreak="\n").encode(text="text:N")
    return (rect + text).properties(height=64 * (int(tiles["row"].max()) + 1))


# ---------------------------------------------------------------- header


def api_status(client: ServingApiClient) -> tuple[str, str, float | None]:
    """Return (label, pill kind, round-trip ms) for the data feed."""
    try:
        start = time.perf_counter()
        ready = client.check_ready()  # /ready also proves the API is alive
        rtt = (time.perf_counter() - start) * 1000
        if ready.get("status") == "ready":
            return "Live data", "ok", rtt
        return "Data feed degraded", "warn", rtt
    except Exception:  # connection errors are shown, not raised
        return "Data feed offline", "err", None


def render_header(client: ServingApiClient) -> None:
    """Render top title and data feed status."""
    status, kind, rtt = api_status(client)
    left, right = st.columns([4, 1.4])
    with left:
        st.markdown("## Bullseye Market Monitor")
        st.markdown(
            '<div class="bx-sub">Real-time market microstructure: prices, liquidity and risk per trading window</div>',
            unsafe_allow_html=True,
        )
    with right:
        rtt_txt = f" ({rtt:.0f} ms)" if rtt is not None else ""
        st.markdown(
            f"<div style='text-align:right;margin-top:.9rem'>{pill(status + rtt_txt, kind)}<br>"
            f"<small style='opacity:.6'>Updated {datetime.now().strftime('%H:%M:%S')}</small></div>",
            unsafe_allow_html=True,
        )


# ---------------------------------------------------------------- tables


def styled_table(table: pd.DataFrame):
    """Highlight rows with alerts; color signed columns green (up) or red (down)."""
    styler = table.style
    if "alerts" in table:
        styler = styler.apply(
            lambda r: ["background-color: rgba(219,68,55,.14)" if r["alerts"] else ""] * len(r),
            axis=1,
        )
    signed = [c for c in ["change_pct", "vwap_dev_bps", "return_pct", "max_drawdown_pct"] if c in table]
    return styler.map(signed_color, subset=signed) if signed else styler


def column_config(cols) -> dict:
    money = PRICE_KEYS + ["spread", "range", "first", "last", "high", "low"]
    two_dp = [
        "change_pct", "vwap_dev_bps", "spread_bps", "range_bps", "range_position",
        "quote_trade_ratio", "trade_intensity", "volume_intensity", "freshness_s",
        "return_pct", "vol_window_pct", "vol_annual_pct", "max_drawdown_pct",
        "beta", "corr", "avg_spread_bps",
    ]
    whole = ["volume", "trade_count", "quote_count", "avg_trade_size", "windows"]
    cfg = {c: st.column_config.TextColumn(label(c)) for c in ["symbol", "status", "alerts"] if c in cols}
    cfg |= {c: st.column_config.NumberColumn(label(c), format="$%.2f") for c in money if c in cols}
    cfg |= {c: st.column_config.NumberColumn(label(c), format="%.2f") for c in two_dp if c in cols}
    cfg |= {c: st.column_config.NumberColumn(label(c), format="localized") for c in whole if c in cols}
    if "dollar_volume" in cols:
        cfg["dollar_volume"] = st.column_config.NumberColumn(label("dollar_volume"), format="compact")
    return cfg


def top_list(df: pd.DataFrame, col: str, title: str, ascending: bool, fmt) -> None:
    st.markdown(f"**{title}**")
    rows = df.dropna(subset=[col]).sort_values(col, ascending=ascending).head(5)
    if rows.empty:
        st.caption("No data")
        return
    st.dataframe(
        pd.DataFrame({"Symbol": rows["symbol"], label(col): rows[col].map(fmt)}),
        hide_index=True,
        width="stretch",
    )


# ---------------------------------------------------------------- overview


def tab_overview(client: ServingApiClient, opts: dict) -> None:
    symbols = opts["watchlist"]
    if not symbols:
        st.info("Add symbols to the watchlist in the sidebar.")
        return
    try:
        batch = client.get_features_batch(
            symbols,
            feature_group=opts["group"],
            feature_version=opts["version"],
            max_staleness_seconds=opts["staleness"],
        )
    except Exception as err:
        st.error(f"Could not load the watchlist: {err}")
        return

    df = records_to_frame(batch.get("results", {}))
    df["alerts"] = alert_reasons(df, **opts["limits"])
    record_history(df)
    live = df[df["status"] != "MISSING"]
    empty = pd.Series(dtype=float)
    chg = live.get("change_pct", empty)
    flagged = df[df["alerts"] != ""]

    k = st.columns(3) + st.columns(3)
    k[0].metric("Advancers / Decliners", f"{int((chg > 0).sum())} / {int((chg < 0).sum())}")
    k[1].metric("Avg Change %", _fmt(chg.mean(), "+.2f", "%"))
    k[2].metric("Total $ Volume", format_compact(live.get("dollar_volume", empty).sum(), "$"))
    k[3].metric("Median Spread", _fmt(live.get("spread_bps", empty).median(), ".1f", " bps"))
    k[4].metric("Avg vs VWAP", _fmt(live.get("vwap_dev_bps", empty).mean(), "+.1f", " bps"))
    k[5].metric("Need Attention", f"{len(flagged)} / {len(df)}")
    if not flagged.empty:
        st.warning(
            "  \n".join(f"**{r.symbol}**: {r.alerts}" for r in flagged.itertuples()),
            icon=":material/warning:",
        )

    if not live.empty and {"change_pct", "dollar_volume"} <= set(live):
        st.markdown("##### Market map")
        st.caption("Tile color: change in the latest window. Order: largest $ volume first.")
        st.altair_chart(market_map(live), width="stretch")

        st.markdown("##### Leaders")
        t = st.columns(4)
        with t[0]:
            top_list(live, "change_pct", "Top gainers", False, lambda v: f"{v:+.2f}%")
        with t[1]:
            top_list(live, "change_pct", "Top losers", True, lambda v: f"{v:+.2f}%")
        with t[2]:
            top_list(live, "dollar_volume", "Most active", False, lambda v: format_compact(v, "$"))
        with t[3]:
            top_list(live, "spread_bps", "Widest spreads", False, lambda v: f"{v:.1f} bps")

    # ---- filters
    st.markdown("##### Watchlist")
    num_cols = numeric_columns(df)
    sort_opts = ["symbol"] + num_cols
    with st.expander("Filters and sorting"):
        f1, f2, f3 = st.columns(3)
        status_sel = f1.multiselect(
            "Status", ["FRESH", "STALE", "MISSING"], default=["FRESH", "STALE", "MISSING"]
        )
        search = f2.text_input("Symbol contains", "").strip().upper()
        direction = f3.segmented_control("Direction", ["All", "Up", "Down"], default="All")
        r1, r2 = st.columns([1, 2])
        range_col = r1.selectbox(
            "Range filter on",
            ["(none)"] + num_cols,
            format_func=lambda c: c if c == "(none)" else label(c),
        )
        view = df[df["status"].isin(status_sel)]
        if search:
            view = view[view["symbol"].str.contains(search, regex=False)]
        if direction == "Up" and "change_pct" in view:
            view = view[view["change_pct"] > 0]
        elif direction == "Down" and "change_pct" in view:
            view = view[view["change_pct"] < 0]
        if range_col != "(none)" and df[range_col].notna().any():
            lo, hi = float(df[range_col].min()), float(df[range_col].max())
            if lo < hi:
                with r2:
                    sel = st.slider(label(range_col), lo, hi, (lo, hi))
                view = view[view[range_col].between(*sel)]
        s1, s2, s3, s4 = st.columns(4)
        sort_col = s1.selectbox(
            "Sort by", sort_opts, index=pick(sort_opts, "dollar_volume"), format_func=label
        )
        descending = s2.toggle("Descending", value=sort_col != "symbol")
        only_alerts = s3.toggle("Only alerts")
        top_n = s4.number_input("Show top N (0 = all)", min_value=0, value=0, step=1)
        if only_alerts:
            view = view[view["alerts"] != ""]
        view = view.sort_values(sort_col, ascending=not descending, na_position="last")
        if top_n:
            view = view.head(int(top_n))

    st.caption(
        f"Showing {len(view)} of {len(df)} symbols. Green / red: up / down. "
        "Highlighted rows have alerts. Definitions are at the bottom of the page."
    )
    ordered = [c for c in OVERVIEW_COLUMNS if c in view]
    rest = [c for c in view if c not in OVERVIEW_COLUMNS and c != "feature_timestamp"]
    table = view[ordered + rest]
    st.dataframe(
        styled_table(table),
        hide_index=True,
        width="stretch",
        column_config=column_config(table.columns),
    )
    st.download_button("Download CSV", view.to_csv(index=False), "bullseye_watchlist.csv", "text/csv")

    # ---- comparison charts
    plot_df = view[view["status"] != "MISSING"]
    if plot_df.empty or not num_cols:
        return
    st.markdown("##### Compare symbols")
    kind = st.segmented_control(
        "Chart", ["Bar", "Scatter", "Heatmap", "Price vs VWAP", "Data status"], default="Bar"
    )
    if kind == "Bar":
        metric = st.selectbox("Metric", num_cols, index=pick(num_cols, "change_pct"), format_func=label)
        chart = (
            alt.Chart(plot_df)
            .mark_bar(cornerRadiusEnd=4)
            .encode(
                x=alt.X("symbol:N", sort="-y", title=None),
                y=alt.Y(f"{metric}:Q", title=label(metric)),
                color=alt.condition(f"datum.{metric} >= 0", alt.value(UP), alt.value(DOWN)),
                tooltip=["symbol", alt.Tooltip(f"{metric}:Q", title=label(metric), format=",.4f")],
            )
        )
    elif kind == "Scatter":
        a, b, c = st.columns(3)
        x = a.selectbox("X axis", num_cols, index=pick(num_cols, "spread_bps"), format_func=label)
        y = b.selectbox("Y axis", num_cols, index=pick(num_cols, "change_pct"), format_func=label)
        size_opts = ["(none)"] + num_cols
        size = c.selectbox(
            "Bubble size",
            size_opts,
            index=pick(size_opts, "dollar_volume"),
            format_func=lambda v: v if v == "(none)" else label(v),
        )
        base = alt.Chart(plot_df).encode(
            x=alt.X(f"{x}:Q", title=label(x), scale=alt.Scale(zero=False)),
            y=alt.Y(f"{y}:Q", title=label(y), scale=alt.Scale(zero=False)),
            tooltip=[
                "symbol",
                alt.Tooltip(f"{x}:Q", title=label(x), format=",.4f"),
                alt.Tooltip(f"{y}:Q", title=label(y), format=",.4f"),
            ],
        )
        enc = {"size": alt.Size(f"{size}:Q", title=label(size))} if size != "(none)" else {}
        chart = base.mark_circle(opacity=0.75).encode(color="symbol:N", **enc) + base.mark_text(
            dy=-14
        ).encode(text="symbol")
    elif kind == "Heatmap":
        metrics = st.multiselect(
            "Metrics",
            num_cols,
            default=[
                c
                for c in ["change_pct", "vwap_dev_bps", "spread_bps", "range_bps", "dollar_volume", "quote_trade_ratio"]
                if c in num_cols
            ],
            format_func=label,
        )
        if not metrics:
            return
        long = plot_df.melt(id_vars="symbol", value_vars=metrics, var_name="metric")
        # normalize per metric so different units share one color scale
        long["score"] = long.groupby("metric")["value"].transform(
            lambda s: (s - s.min()) / ((s.max() - s.min()) or 1)
        )
        long["metric"] = long["metric"].map(label)
        chart = (
            alt.Chart(long)
            .mark_rect()
            .encode(
                x=alt.X("metric:N", title=None, sort=None),
                y=alt.Y("symbol:N", title=None),
                color=alt.Color("score:Q", scale=alt.Scale(scheme="blues"), title="Relative"),
                tooltip=["symbol", "metric", alt.Tooltip("value:Q", format=",.4f")],
            )
        )
        st.caption("Colors are scaled per metric (0 = lowest symbol, 1 = highest).")
    elif kind == "Price vs VWAP":
        if "vwap_dev_bps" not in plot_df:
            st.caption("Needs Last and VWAP.")
            return
        chart = (
            alt.Chart(plot_df)
            .mark_bar(cornerRadiusEnd=4)
            .encode(
                y=alt.Y("symbol:N", sort="-x", title=None),
                x=alt.X("vwap_dev_bps:Q", title="Last vs VWAP (bps)"),
                color=alt.condition("datum.vwap_dev_bps >= 0", alt.value(UP), alt.value(DOWN)),
                tooltip=[
                    "symbol",
                    alt.Tooltip("close_price:Q", title="Last", format="$,.2f"),
                    alt.Tooltip("vwap:Q", title="VWAP", format="$,.2f"),
                    alt.Tooltip("vwap_dev_bps:Q", title="vs VWAP (bps)", format="+.1f"),
                ],
            )
        )
        st.caption("Right of zero: trading above VWAP (buyers paying up). Left: below VWAP.")
    else:
        counts_df = view["status"].value_counts().rename_axis("status").reset_index(name="count")
        chart = (
            alt.Chart(counts_df)
            .mark_arc(innerRadius=60)
            .encode(
                theta="count:Q",
                color=alt.Color("status:N", scale=STATUS_COLORS),
                tooltip=["status", "count"],
            )
        )
    st.altair_chart(chart, width="stretch")


# ---------------------------------------------------------------- symbol detail


def pick_symbol(opts: dict) -> str:
    """The symbol picker. It sits outside the live fragments, so a new pick
    redraws both the live values and the stored-history chart."""
    symbol = st.selectbox(
        "Symbol",
        opts["watchlist"],
        accept_new_options=True,
        key="symbol",
        bind=URL,
        help="Pick from the watchlist or type any other ticker",
    )
    return (symbol or "").strip().upper()


def tab_symbol(client: ServingApiClient, opts: dict, symbol: str) -> None:
    if not symbol:
        st.info("Pick or type a symbol.")
        return
    try:
        record = client.get_features(
            symbol,
            feature_group=opts["group"],
            feature_version=opts["version"],
            max_staleness=opts["staleness"],
        )
    except Exception as err:
        st.error(f"Could not load {symbol}: {err}")
        return
    if record is None:
        st.info(f"No data currently available for **{symbol}**.")
        return

    values = record.get("values", {})
    df = records_to_frame({symbol: record})
    row = df.iloc[0]
    g = row.get
    alerts = alert_reasons(df, **opts["limits"]).iloc[0]
    status = pill("STALE", "warn") if record.get("is_stale") else pill("FRESH", "ok")
    c2 = st.container()
    if alerts:
        status += pill(f"Alert: {alerts}", "err")
    ts = pd.to_datetime(record.get("feature_timestamp"), utc=True, errors="coerce")
    ts_txt = ts.tz_convert("America/New_York").strftime("%Y-%m-%d %H:%M:%S ET") if pd.notna(ts) else "N/A"
    c2.markdown(
        f"<div>{status} &nbsp;Window ending {ts_txt}, "
        f"data age {record.get('freshness_seconds', 0):.1f}s</div>",
        unsafe_allow_html=True,
    )

    st.markdown("##### Price")
    m = st.columns(4)
    m[0].metric("Last", format_currency(values.get("close_price")), delta=_fmt(g("change_pct"), "+.2f", "%"))
    m[1].metric(
        "VWAP",
        format_currency(values.get("vwap")),
        delta=_fmt(g("vwap_dev_bps"), "+.1f", " bps"),
        help="Delta: how far Last trades above (+) or below (-) VWAP.",
        delta_color="off",
    )
    m[2].metric("Mid", format_currency(values.get("mid_price")))
    m[3].metric(
        "Window Range",
        format_currency(g("range")),
        delta=_fmt(g("range_bps"), ".0f", " bps"),
        help=f"Low {format_currency(values.get('low_price'))}, high {format_currency(values.get('high_price'))}.",
        delta_color="off",
    )
    st.markdown("##### Liquidity and activity")
    m = st.columns(4)
    m[0].metric(
        "Spread",
        format_currency(values.get("spread")),
        delta=_fmt(g("spread_bps"), ".1f", " bps"),
        delta_color="off",
    )
    m[1].metric("$ Volume", format_compact(g("dollar_volume"), "$"))
    m[2].metric("Volume", format_number(values.get("volume")))
    m[3].metric("Trades", format_number(values.get("trade_count")))
    m = st.columns(4)
    m[0].metric("Avg Trade Size", _fmt(g("avg_trade_size"), ",.0f", " sh"))
    m[1].metric("Quotes / Trade", _fmt(g("quote_trade_ratio"), ".2f"))
    m[2].metric("Trades / s", _fmt(values.get("trade_intensity"), ".2f"))
    m[3].metric("Shares / s", _fmt(values.get("volume_intensity"), ",.1f"))

    left, right = st.columns([3, 2])
    with left:
        st.markdown("##### Price levels in window")
        prices = pd.DataFrame(
            [{"level": label(k), "price": values[k]} for k in PRICE_KEYS if values.get(k) is not None]
        )
        if not prices.empty:
            lo, hi = prices["price"].min(), prices["price"].max()
            pad = max((hi - lo) * 0.3, hi * 0.0005)
            st.altair_chart(
                alt.Chart(prices)
                .mark_circle(size=160, opacity=1)
                .encode(
                    y=alt.Y("level:N", sort=None, title=None),
                    x=alt.X("price:Q", scale=alt.Scale(domain=[lo - pad, hi + pad]), title="USD"),
                    color=alt.Color("level:N", legend=None),
                    tooltip=["level", alt.Tooltip("price:Q", format="$,.4f")],
                ),
                width="stretch",
            )
        pos = g("range_position")
        if pd.notna(pos):
            st.markdown(f"**Last is at {pos:.0f}% of the window range** (0 = low, 100 = high)")
            st.progress(min(max(pos / 100, 0.0), 1.0))
    with right:
        st.markdown("##### All values")
        table = pd.DataFrame(
            [
                {"Metric": label(k), "Value": round(float(v), 6)}
                for k, v in row.items()
                if isinstance(v, (int, float)) and not isinstance(v, bool) and pd.notna(v)
            ]
        )
        st.dataframe(table, hide_index=True, width="stretch", height=330)

    with st.expander("Raw API response"):
        st.json(record)


def symbol_history(opts: dict, symbol: str) -> None:
    """Last hour from BigQuery. Its own slow fragment, so a BigQuery query (a
    second or more) never holds up the live values above it."""
    if not symbol:
        return
    st.markdown("##### Last hour")
    hist = fetch_history([symbol], "1 hour", opts, quiet=True)
    if hist is not None and not hist.empty and {"open_price", "close_price"} <= set(hist):
        # Thousands of 2 s windows per hour: keep about 360 points so the chart stays quick.
        step = max(1, len(hist) // 360)
        st.altair_chart(
            price_chart(hist.iloc[::step], ["VWAP"], height=240), width="stretch"
        )
    elif hist is not None:
        st.caption(f"No stored windows for {symbol} in the last hour.")


# ---------------------------------------------------------------- history and analytics


def history_price(df: pd.DataFrame, symbols: list[str]) -> None:
    a, b, c = st.columns([1.2, 2, 2])
    view = a.segmented_control("View", ["Candles", "Lines"], default="Candles", key="hist_view")
    if view == "Lines":
        cols = numeric_columns(df)
        metric = b.selectbox(
            "Metric", cols, index=pick(cols, "close_price"), format_func=label, key="hist_metric"
        )
        rebase = c.toggle(
            "Rebase to 100", value=len(symbols) > 1, key="hist_rebase", help="Compare relative moves"
        )
        data = df[["feature_timestamp", "symbol", metric]].dropna()
        st.altair_chart(
            line_chart(data, "feature_timestamp", metric, None, rebase), width="stretch"
        )
        return
    sym = b.selectbox("Symbol", symbols, key="candle_sym")
    overlays = c.pills(
        "Overlays",
        ["VWAP", "Bollinger bands"],
        selection_mode="multi",
        default=["VWAP"],
        key="overlays",
        help="Bollinger bands: 20-window mean of Last, plus and minus 2 standard deviations.",
    )
    data = df[df["symbol"] == sym]
    if not {"open_price", "high_price", "low_price", "close_price"} <= set(data):
        st.warning("Candles need open, high, low and close, which this feature group lacks.")
        return
    st.altair_chart(price_chart(data, overlays or []), width="stretch")


def history_risk(df: pd.DataFrame, symbols: list[str]) -> None:
    bench = st.selectbox(
        "Benchmark for beta and correlation",
        symbols,
        key="bench",
        help="Add an index ETF such as SPY or QQQ to the watchlist to use it here.",
    )
    summary = risk_summary(df, benchmark=bench)
    if summary.empty:
        st.info("Not enough data for statistics.")
        return
    st.dataframe(
        styled_table(summary),
        hide_index=True,
        width="stretch",
        column_config=column_config(summary.columns),
    )
    prices = price_matrix(df)

    def melt(frame: pd.DataFrame, name: str) -> pd.DataFrame:
        return frame.reset_index().melt(
            id_vars="feature_timestamp", var_name="symbol", value_name=name
        ).dropna()

    left, right = st.columns(2)
    with left:
        st.markdown("##### Cumulative return")
        cum = melt((prices / prices.bfill().iloc[0] - 1) * 100, "return_pct")
        st.altair_chart(
            alt.Chart(cum)
            .mark_line()
            .encode(
                x=alt.X("feature_timestamp:T", title=None),
                y=alt.Y("return_pct:Q", title="Return %"),
                color="symbol:N",
                tooltip=[
                    "symbol",
                    alt.Tooltip("feature_timestamp:T", format="%Y-%m-%d %H:%M"),
                    alt.Tooltip("return_pct:Q", title="Return %", format="+.2f"),
                ],
            )
            .interactive(),
            width="stretch",
        )
    with right:
        st.markdown("##### Drawdown from peak")
        dd = melt(drawdown_series(prices), "drawdown_pct")
        st.altair_chart(
            alt.Chart(dd)
            .mark_area(opacity=0.3, line=True)
            .encode(
                x=alt.X("feature_timestamp:T", title=None),
                y=alt.Y("drawdown_pct:Q", title="Drawdown %", stack=None),
                color="symbol:N",
                tooltip=[
                    "symbol",
                    alt.Tooltip("feature_timestamp:T", format="%Y-%m-%d %H:%M"),
                    alt.Tooltip("drawdown_pct:Q", title="Drawdown %", format=".2f"),
                ],
            )
            .interactive(),
            width="stretch",
        )
    st.markdown("##### Distribution of window returns")
    rets = melt(log_returns(prices) * 10_000, "ret_bps")
    st.altair_chart(
        alt.Chart(rets)
        .mark_bar(opacity=0.55)
        .encode(
            x=alt.X("ret_bps:Q", bin=alt.Bin(maxbins=40), title="Window return (bps)"),
            y=alt.Y("count():Q", title="Windows", stack=None),
            color="symbol:N",
            tooltip=["symbol", "count()"],
        ),
        width="stretch",
    )
    st.caption("Wider, fatter-tailed distributions mean a more volatile symbol.")


def history_correlation(df: pd.DataFrame, symbols: list[str]) -> None:
    if len(symbols) < 2:
        st.info("Pick at least two symbols to compare.")
        return
    corr = log_returns(price_matrix(df)).corr()
    long = corr.rename_axis(index="a", columns="b").stack().rename("corr").reset_index()
    base = alt.Chart(long).encode(x=alt.X("a:N", title=None), y=alt.Y("b:N", title=None))
    st.markdown("##### Correlation of window returns")
    st.altair_chart(
        (
            base.mark_rect().encode(
                color=alt.Color(
                    "corr:Q", scale=alt.Scale(scheme="redblue", domain=[-1, 1]), title="Corr"
                ),
                tooltip=["a", "b", alt.Tooltip("corr:Q", format=".2f")],
            )
            + base.mark_text(fontSize=12).encode(text=alt.Text("corr:Q", format=".2f"))
        ).properties(height=max(220, 45 * len(corr))),
        width="stretch",
    )
    st.caption(
        "1 = always move together, 0 = unrelated, -1 = move opposite. "
        "Useful for diversification and pair ideas."
    )


def history_liquidity(df: pd.DataFrame) -> None:
    left, right = st.columns(2)
    with left:
        if "spread_bps" in df:
            st.markdown("##### Spread over time")
            st.altair_chart(
                line_chart(df, "feature_timestamp", "spread_bps", None, False),
                width="stretch",
            )
    with right:
        if "dollar_volume" in df:
            st.markdown("##### $ Volume per window")
            st.altair_chart(
                alt.Chart(df)
                .mark_bar()
                .encode(
                    x=alt.X("feature_timestamp:T", title=None),
                    y=alt.Y("dollar_volume:Q", title="$ Volume", axis=alt.Axis(format="$~s")),
                    color="symbol:N",
                    tooltip=[
                        "symbol",
                        alt.Tooltip("feature_timestamp:T", format="%Y-%m-%d %H:%M"),
                        alt.Tooltip("dollar_volume:Q", title="$ Volume", format="$,.0f"),
                    ],
                )
                .interactive(bind_y=False),
                width="stretch",
            )
    prof = intraday_profile(df)
    metrics = [c for c in ["volume", "spread_bps"] if c in prof]
    if prof.empty or not metrics:
        return
    st.markdown("##### Intraday profile (New York time)")
    for col, metric in zip(st.columns(len(metrics)), metrics, strict=True):
        with col:
            st.altair_chart(
                alt.Chart(prof)
                .mark_line(point=True)
                .encode(
                    x=alt.X("hour:O", title="Hour"),
                    y=alt.Y(f"{metric}:Q", title=f"Avg {label(metric)}"),
                    color="symbol:N",
                    tooltip=["symbol", "hour", alt.Tooltip(f"{metric}:Q", format=",.2f")],
                ),
                width="stretch",
            )
    st.caption(
        "Averages per hour of day over the chosen period: when each symbol is most "
        "liquid and cheapest to trade."
    )


def monitor_session() -> None:
    hist = st.session_state.get("history")
    if hist is None or hist.empty:
        st.info(
            "No snapshots yet. Each Overview refresh is recorded here. "
            "Turn on **Auto-refresh** in the sidebar to build a live time series."
        )
        return
    num_cols = numeric_columns(hist)
    a, b, c = st.columns([2, 3, 1])
    metric = a.selectbox(
        "Metric", num_cols, index=pick(num_cols, "close_price"), format_func=label, key="mon_metric"
    )
    syms = sorted(hist["symbol"].unique())
    chosen = b.multiselect("Symbols", syms, default=syms[:5], key="mon_syms")
    rebase = c.toggle("Rebase to 100", key="mon_rebase", help="Compare relative moves")
    data = hist[hist["symbol"].isin(chosen)][["captured_at", "symbol", metric]].dropna()
    if data.empty:
        st.warning("No data for this selection.")
        return
    st.altair_chart(
        line_chart(data, "captured_at", metric, "Captured at", rebase), width="stretch"
    )
    summary = data.groupby("symbol")[metric].agg(["count", "min", "mean", "max", "std"]).reset_index()
    st.dataframe(summary, hide_index=True, width="stretch")
    d1, d2 = st.columns([1, 4])
    d1.download_button("Download CSV", hist.to_csv(index=False), "bullseye_session.csv", "text/csv")
    if d2.button("Clear snapshots"):
        st.session_state.pop("history", None)
        st.rerun()


def tab_history(opts: dict, live) -> None:
    source = st.segmented_control(
        "Source",
        ["Stored history", "Live snapshots"],
        default="Stored history",
        key="source",
        help="Stored: every window saved in BigQuery. Live snapshots: taken while this page is open.",
    )
    if source == "Live snapshots":
        live(monitor_session)()
        return
    a, b = st.columns([4, 1.3])
    symbols = a.multiselect(
        "Symbols", opts["watchlist"], default=opts["watchlist"][:4], key="hist_syms"
    )
    span = b.selectbox("Period", list(HISTORY_RANGES), index=1, key="range", bind=URL)
    if not symbols:
        st.info("Pick at least one symbol.")
        return
    df = fetch_history(symbols, span, opts)
    if df is None:
        return
    if df.empty:
        st.info(f"No stored windows for {', '.join(symbols)} in the last {span}.")
        return
    st.caption(f"{len(df):,} windows from BigQuery over the last {span}, cached for up to a minute.")
    price, risk, corr, liq = st.tabs(["Price", "Returns and risk", "Correlation", "Liquidity"])
    with price:
        history_price(df, symbols)
    with risk:
        history_risk(df, symbols)
    with corr:
        history_correlation(df, symbols)
    with liq:
        history_liquidity(df)
    st.download_button(
        "Download history CSV", df.to_csv(index=False), "bullseye_history.csv", "text/csv"
    )


# ---------------------------------------------------------------- main


def sidebar() -> dict:
    """Render the sidebar. Every setting is bound to the URL under its key."""
    with st.sidebar:
        st.markdown("### Watchlist")
        watchlist = st.text_area(
            "Symbols (comma separated, max 100)",
            value=DEFAULT_WATCHLIST,
            key="watch",
            bind=URL,
            height=80,
        )
        st.markdown("### Alerts")
        st.caption("Symbols over a limit are flagged. 0 turns a check off.")
        max_bps = st.number_input(
            "Max spread (bps)", min_value=0.0, value=5.0, step=0.5, key="max_bps", bind=URL
        )
        min_vol = st.number_input(
            "Min volume", min_value=0, value=0, step=1000, key="min_vol", bind=URL
        )
        staleness = st.number_input(
            "Mark STALE after (s, 0 = never)",
            min_value=0.0,
            value=15.0,
            step=5.0,
            key="stale",
            bind=URL,
        )
        st.markdown("### Refresh")
        auto = st.toggle("Auto-refresh", value=True, key="auto", bind=URL)
        interval = st.select_slider(
            "Interval",
            # strings, because values read back from the URL arrive as text
            options=["1s", "2s", "5s", "10s", "15s", "30s", "60s"],
            value="2s",
            disabled=not auto,
            key="every",
            bind=URL,
        )
        if st.button("Refresh now", width="stretch"):
            st.rerun()
        with st.expander("Advanced (engineering)"):
            api_url = st.text_input("Serving API URL", value=DEFAULT_API_URL, key="api", bind=URL)
            timeout = st.slider(
                "Request timeout (s)", 1.0, 15.0, 3.0, 0.5, key="timeout", bind=URL
            )
            group = st.text_input(
                "Feature group", value="market_microstructure", key="group", bind=URL
            )
            version = st.number_input(
                "Feature version", min_value=1, value=1, step=1, key="ver", bind=URL
            )
    return {
        "api_url": api_url,
        "timeout": timeout,
        "watchlist": parse_symbols(watchlist),
        "group": group.strip(),
        "version": int(version),
        "staleness": staleness or None,
        "limits": {"max_spread_bps": max_bps, "min_volume": min_vol},
        "every": int(interval[:-1]) if auto else None,
    }


def api_client(base_url: str, timeout: float) -> ServingApiClient:
    """One client per browser session, so its HTTP connection is kept alive and
    reused on every refresh instead of reconnecting each time."""
    key = (base_url, timeout)
    cached = st.session_state.get("_api_client")
    if cached is None or cached[0] != key:
        config = ServingClientConfig(base_url=base_url, timeout_seconds=timeout)
        cached = (key, ServingApiClient(config))
        st.session_state["_api_client"] = cached
    return cached[1]


def main() -> None:
    st.set_page_config(page_title="Bullseye Market Monitor", layout="wide")
    st.markdown(CSS, unsafe_allow_html=True)
    opts = sidebar()
    client = api_client(opts["api_url"], opts["timeout"])

    # Live sections are fragments: on auto-refresh only they rerun, not the whole page.
    def live(fn):
        return st.fragment(fn, run_every=opts["every"])

    # BigQuery-backed sections refresh once a minute at most (the query cache's TTL).
    def slow(fn):
        return st.fragment(fn, run_every=60 if opts["every"] else None)

    live(render_header)(client)
    tabs = st.tabs(["Overview", "Symbol detail", "History and analytics"], key="tab", bind=URL)
    # Only the open tab runs. Streamlit otherwise runs every tab's code (and its
    # API calls, BigQuery queries and charts) on each refresh, hidden or not.
    if tabs[0].open:
        with tabs[0]:
            live(tab_overview)(client, opts)
    if tabs[1].open:
        with tabs[1]:
            symbol = pick_symbol(opts)
            live(tab_symbol)(client, opts, symbol)
            slow(symbol_history)(opts, symbol)
    if tabs[2].open:
        with tabs[2]:
            tab_history(opts, live)
    with st.expander("Metric definitions"):
        st.markdown(GLOSSARY)


if __name__ == "__main__":
    main()
