"""Streamlit dashboard for visualizing Bullseye real-time market features and health.

Run with:
    streamlit run dashboard/app.py
"""

import os
from datetime import datetime

import streamlit as st

from dashboard.client import ServingApiClient, ServingClientConfig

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
    return f"${val:.2f}" if val is not None else "N/A"


def format_number(val: int | float | None) -> str:
    return f"{val:,}" if val is not None else "N/A"


def render_feature_card(record: dict) -> None:
    """Display core feature values in structured metrics cards."""
    symbol = record.get("symbol", "UNKNOWN")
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
