"""Streamlit dashboard for market analysts: live features, history and risk.

Run with:
    streamlit run dashboard/app.py

Every sidebar setting and the open tab are kept in the page URL, so a view can be
bookmarked or shared as a link.
"""

import math
import os
from datetime import datetime

import altair as alt
import pandas as pd
import streamlit as st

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


def render_header(client: ServingApiClient) -> None:
    """Render top title and service health banner."""
    st.set_page_config(
        page_title="Bullseye Feature Dashboard",
        layout="wide",
    )
    st.title("Bullseye Real-Time Feature Dashboard")

    col1, col2 = st.columns([3, 1])
    with col1:
        st.caption("Low-latency market microstructure features served from Google Cloud Bigtable")

    with col2:
        try:
            health = client.check_health()
            ready = client.check_ready()
            if ready.get("status") == "ready":
                st.success("API Online: Ready")
            else:
                details = ready.get("details", "Degraded")
                st.warning(f"Warning: {details}")
        except Exception as err:
            st.error(f"API Offline: {err}")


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
        client.check_health()
        ready = client.check_ready()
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
        use_container_width=True,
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
        st.altair_chart(market_map(live), use_container_width=True)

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
        use_container_width=True,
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
    st.altair_chart(chart, use_container_width=True)


# ---------------------------------------------------------------- symbol detail


def tab_symbol(client: ServingApiClient, opts: dict) -> None:
    c1, c2 = st.columns([2, 5])
    symbol = c1.selectbox(
        "Symbol",
        opts["watchlist"],
        accept_new_options=True,
        key="symbol",
        bind=URL,
        help="Pick from the watchlist or type any other ticker",
    )
    symbol = (symbol or "").strip().upper()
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
    freshness = record.get("freshness_seconds", 0.0)
    is_stale = record.get("is_stale", False)

    st.subheader(f"Symbol: {symbol}")

    # Metadata row
    meta_cols = st.columns(4)
    meta_cols[0].metric("Feature Group", f"{record.get('feature_group')} (v{record.get('feature_version')})")
    meta_cols[1].metric("Feature Timestamp", record.get("feature_timestamp", "")[:19])
    meta_cols[2].metric("Available At", record.get("available_at", "")[:19])
    freshness_label = f"{freshness:.1f}s" + (" (STALE)" if is_stale else "")
    meta_cols[3].metric("Data Freshness", freshness_label, delta=None)

    st.markdown("---")

    # Metrics row 1: VWAP, Volume, Trades, Quotes
    row1 = st.columns(4)
    row1[0].metric("VWAP", format_currency(values.get("vwap")))
    row1[1].metric("Total Volume", format_number(values.get("volume")))
    row1[2].metric("Trade Count", format_number(values.get("trade_count")))
    row1[3].metric("Quote Count", format_number(values.get("quote_count")))

    # Metrics row 2: Prices & Order Book (Open, Close, Mid, Spread)
    row2 = st.columns(4)
    row2[0].metric("Open Price", format_currency(values.get("open_price")))
    row2[1].metric("Close Price", format_currency(values.get("close_price")))
    row2[2].metric("Mid Price", format_currency(values.get("mid_price")))
    row2[3].metric("Bid-Ask Spread", format_currency(values.get("spread")))

    # Metrics row 3: Intensities & Extrema
    row3 = st.columns(4)
    t_int = values.get("trade_intensity")
    v_int = values.get("volume_intensity")
    row3[0].metric("Trade Intensity", f"{t_int:.2f} trades/s" if t_int is not None else "N/A")
    row3[1].metric("Volume Intensity", f"{v_int:.2f} units/s" if v_int is not None else "N/A")
    row3[2].metric("High Price", format_currency(values.get("high_price")))
    row3[3].metric("Low Price", format_currency(values.get("low_price")))


def main() -> None:
    api_url = st.sidebar.text_input("Serving API URL", value=DEFAULT_API_URL)
    client = ServingApiClient(ServingClientConfig(base_url=api_url))

    render_header(client)

    st.sidebar.markdown("### Feature Lookup")
    lookup_mode = st.sidebar.radio("Mode", ["Single Symbol", "Batch Portfolio"])

    if lookup_mode == "Single Symbol":
        symbol_input = st.sidebar.text_input("Stock Symbol", value="AAPL").strip().upper()
        max_staleness = st.sidebar.number_input(
            "Max Staleness (seconds, 0 for none)", min_value=0.0, value=60.0
        )
        refresh_btn = st.sidebar.button("Refresh")

        if symbol_input:
            staleness_arg = max_staleness if max_staleness > 0 else None
            try:
                record = client.get_features(
                    symbol_input,
                    max_staleness=staleness_arg,
                )
                if record is not None:
                    render_feature_card(record)
                else:
                    st.info(f"No features currently available for {symbol_input}.")
            except Exception as err:
                st.error(f"Error: Failed to fetch features: {err}")

    else:
        symbols_raw = st.sidebar.text_area("Symbols (comma separated)", value="AAPL, MSFT, GOOG, TSLA")
        batch_refresh = st.sidebar.button("Refresh Batch")
        symbol_list = [s.strip().upper() for s in symbols_raw.split(",") if s.strip()]

        if symbol_list:
            try:
                batch_data = client.get_features_batch(symbol_list)
                results = batch_data.get("results", {})

                st.subheader(f"Portfolio Summary ({batch_data.get('found_count')}/{len(symbol_list)} symbols)")

                table_rows = []
                for sym, rec in results.items():
                    if rec is not None:
                        vals = rec.get("values", {})
                        table_rows.append({
                            "Symbol": sym,
                            "VWAP": format_currency(vals.get("vwap")),
                            "Volume": format_number(vals.get("volume")),
                            "Mid Price": format_currency(vals.get("mid_price")),
                            "Spread": format_currency(vals.get("spread")),
                            "Trades": format_number(vals.get("trade_count")),
                            "Freshness": f"{rec.get('freshness_seconds'):.1f}s",
                            "Status": "STALE" if rec.get("is_stale") else "FRESH",
                        })
                    else:
                        table_rows.append({
                            "Symbol": sym,
                            "VWAP": "N/A",
                            "Volume": "N/A",
                            "Mid Price": "N/A",
                            "Spread": "N/A",
                            "Trades": "N/A",
                            "Freshness": "N/A",
                            "Status": "MISSING",
                        })

                st.dataframe(table_rows, use_container_width=True)

            except Exception as err:
                st.error(f"Error: Batch lookup failed: {err}")


if __name__ == "__main__":
    main()
