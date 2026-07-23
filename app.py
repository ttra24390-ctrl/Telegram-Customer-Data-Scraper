from __future__ import annotations

import asyncio
import io
from datetime import datetime

import gspread
import pandas as pd
import streamlit as st
from google.oauth2.service_account import Credentials

from config import load_config
from scraper import ScraperRunner


st.set_page_config(page_title="Telegram Customer Data Scraper", layout="wide")

st.markdown(
    """
    <style>
        .stApp {
            background: #f4faf6;
            color: #10352a;
        }
        .block-container {
            padding-top: 2rem;
            padding-bottom: 2rem;
            max-width: 1480px;
        }
        .stSidebar {
            background: linear-gradient(180deg, #e8f6ed 0%, #f7fbf8 100%);
            color: #0f3b2f;
        }
        [data-testid="stSidebar"] > div {
            background: linear-gradient(180deg, #e8f6ed 0%, #f7fbf8 100%);
        }
        [data-testid="stSidebarContent"] {
            padding-top: 1rem;
        }
        .stTitle, .stHeader, .stSubheader, .stCaption, .stMarkdown, .stDataFrame, .stMetric, .stTabs {
            color: #0b3a2d !important;
        }
        .stTitle {
            font-size: 2rem;
            font-weight: 800;
            letter-spacing: -0.03em;
        }
        .stCaption {
            color: #4f6c61 !important;
            margin-top: 0.15rem;
            margin-bottom: 1.25rem;
        }
        .stDataFrame {
            background: #ffffff;
            color: #10241b;
            border: 1px solid #dbece2;
            border-radius: 14px;
            overflow: hidden;
            box-shadow: 0 8px 24px rgba(8, 43, 31, 0.06);
        }
        .stDataFrame [data-testid="stDataFrameResizableWrapper"] {
            border-radius: 14px;
        }
        [data-testid="metric-container"] {
            background: #ffffff;
            border: 1px solid #d3e9da;
            border-radius: 14px;
            padding: 0.9rem 1rem;
            box-shadow: 0 8px 20px rgba(8, 43, 31, 0.05);
        }
        [data-testid="metric-container"] > div {
            background: transparent;
        }
        .stButton > button,
        .stDownloadButton > button {
            background: #0b3a2d;
            color: #ffffff;
            border: 1px solid #0b3a2d;
            border-radius: 10px;
            font-weight: 700;
            box-shadow: 0 4px 12px rgba(11, 58, 45, 0.18);
        }
        .stButton > button:hover,
        .stDownloadButton > button:hover {
            background: #0d4c3a;
            color: #ffffff;
            border-color: #0d4c3a;
        }
        .stButton > button:focus,
        .stDownloadButton > button:focus {
            box-shadow: 0 0 0 0.2rem rgba(11, 58, 45, 0.18);
        }
        .stAlert, .stInfo, .stWarning, .stSuccess, .stError {
            border-radius: 12px;
        }
        .stTextInput > div > div > input,
        .stDateInput > div > div > div,
        .stSelectbox > div > div,
        .stMultiSelect > div > div,
        .stNumberInput > div > div > input {
            background: rgba(255, 255, 255, 0.98);
            color: #0b2f24;
            border-radius: 10px;
        }
        .stCode {
            background: #0d2c23;
            color: #f1fff8;
            border-radius: 12px;
        }
        .stSidebar .stButton > button {
            background: #0b3a2d;
            color: #ffffff;
            border: 1px solid #0b3a2d;
        }
        .stSidebar .stButton > button:hover {
            background: #0d4c3a;
            color: #ffffff;
        }
        .stSidebar .stTextInput > div > div > input,
        .stSidebar .stDateInput > div > div > div,
        .stSidebar .stSelectbox > div > div,
        .stSidebar .stMultiSelect > div > div {
            background: rgba(255, 255, 255, 0.98);
            color: #0b2f24;
        }
        .stSidebar label {
            color: #10352a !important;
        }
        .stSidebar .stMarkdown {
            color: #10352a !important;
        }
        [data-testid="stSidebarNav"] {
            display: none;
        }
        section[data-testid="stSidebar"] .block-container {
            padding-top: 0.5rem;
        }
        section[data-testid="stSidebar"] .stHeader {
            padding: 0.3rem 0 0.6rem 0;
            border-bottom: 1px solid rgba(11, 58, 45, 0.12);
            margin-bottom: 0.8rem;
        }
    </style>
    """,
    unsafe_allow_html=True,
)


@st.cache_data(show_spinner=False)
def load_sheet_rows_from_google(config) -> pd.DataFrame:
    try:
        credentials = Credentials.from_service_account_info(
            config.google.service_account_info,
            scopes=["https://www.googleapis.com/auth/spreadsheets"],
        )
        client = gspread.authorize(credentials)
        sheet = client.open_by_key(config.google.sheet_id).worksheet(config.google.worksheet_name)
        rows = sheet.get_all_records()
        if not rows:
            return pd.DataFrame()

        df = pd.DataFrame(rows)
        if "Message_Date" in df.columns:
            df["Message_Date"] = pd.to_datetime(df["Message_Date"], errors="coerce")
        return df
    except Exception as exc:
        st.warning(f"Unable to load saved Google Sheets data: {exc}")
        return pd.DataFrame()


def export_dataframe_to_excel(df: pd.DataFrame, file_name: str) -> bytes:
    excel_buffer = io.BytesIO()
    df.to_excel(excel_buffer, index=False, engine="openpyxl")
    return excel_buffer.getvalue()


def ensure_state() -> None:
    if "results" not in st.session_state:
        st.session_state.results = pd.DataFrame()
    if "logs" not in st.session_state:
        st.session_state.logs = []
    if "stats" not in st.session_state:
        st.session_state.stats = None
    if "stop_requested" not in st.session_state:
        st.session_state.stop_requested = False


def render_app() -> None:
    ensure_state()
    st.title("Telegram Customer Data Scraper")
    st.caption("A cleaner, easier-to-use dashboard for Telegram extraction, Google Sheets sync, and filtered Excel downloads.")
    st.markdown(
        """
        <div style="padding: 0.25rem 0 1.1rem 0;">
            <span style="color:#4f6c61; font-size:0.95rem;">
                Use the left panel to set the date window, channels, and run mode. Results and saved exports are shown below in a clearer, scan-friendly layout.
            </span>
        </div>
        """,
        unsafe_allow_html=True,
    )

    try:
        config = load_config()
    except Exception as exc:
        st.error(f"Secrets configuration error: {exc}")
        st.info("Add your required values to .streamlit/secrets.toml before running the app.")
        return

    target_channels = config.targets or []
    if not target_channels:
        st.warning("No target channels were defined in Streamlit Secrets. Add [app] target_channels in .streamlit/secrets.toml.")

    sidebar = st.sidebar
    sidebar.markdown(
        """
        <div style="padding: 0.3rem 0 0.8rem 0; margin-bottom: 0.4rem;">
            <div style="font-size:1.15rem; font-weight:800; color:#0b3a2d;">Scrape Settings</div>
        </div>
        """,
        unsafe_allow_html=True,
    )
    min_date = sidebar.datetime_input("MIN_DATE", value=datetime(2026, 7, 21, 20, 0, 0), key="min_date")
    now = sidebar.datetime_input("NOW", value=datetime(2026, 7, 22, 19, 0, 0), key="now")
    sidebar.caption("Timezone: Asia/Phnom_Penh")

    selected_channels = sidebar.multiselect(
        "Telegram channels / branches",
        options=target_channels,
        default=target_channels,
        help="Select the Telegram channels to scrape.",
    )

    testing_mode = sidebar.checkbox("Testing mode", value=True, help="Use safe limited delays and an expanded scan window.")
    start_button = sidebar.button("🚀 Start Scraping", use_container_width=True)
    stop_button = sidebar.button("🛑 Stop", use_container_width=True)

    if stop_button:
        st.session_state.stop_requested = True
        st.warning("Stop requested. The current batch will stop as soon as the next safe checkpoint is reached.")

    if start_button:
        if not selected_channels:
            st.error("Please choose at least one Telegram channel.")
            return

        st.session_state.stop_requested = False
        st.session_state.logs = []
        st.session_state.results = pd.DataFrame()
        st.session_state.stats = None

        def log_callback(message: str) -> None:
            st.session_state.logs.append(message)

        runner = ScraperRunner(
            config=config,
            target_channels=selected_channels,
            min_date=min_date,
            now=now,
            testing_mode=testing_mode,
            on_log=log_callback,
        )

        with st.spinner("Scraping Telegram channels..."):
            try:
                result = asyncio.run(runner.run())
                st.session_state.results = result.dataframe
                st.session_state.logs = result.logs
                st.session_state.stats = result.stats
                st.success("Scraping finished successfully.")
            except Exception as exc:
                st.error(f"Scraping failed: {exc}")
                st.session_state.logs.append(f"ERROR: {exc}")
                st.session_state.results = pd.DataFrame()

    stats = st.session_state.stats
    stats_col1, stats_col2, stats_col3, stats_col4 = st.columns(4)
    stats_col1.metric("Channels processed", len(selected_channels))
    stats_col2.metric("Telegram messages fetched", stats.message_count if stats else 0)
    stats_col3.metric("Customer records found", stats.records_found if stats else 0)
    stats_col4.metric("API request count", stats.request_count if stats else 0)

    skip_col1, skip_col2, skip_col3, skip_col4 = st.columns(4)
    skip_col1.metric("Skipped too old", stats.skipped_too_old if stats else 0)
    skip_col2.metric("Skipped too new", stats.skipped_too_new if stats else 0)
    skip_col3.metric("Skipped no text", stats.skipped_no_text if stats else 0)
    skip_col4.metric("Skipped no structured fields", stats.skipped_no_structured if stats else 0)

    log_area = st.container()
    with log_area:
        if st.session_state.logs:
            st.subheader("Live progress / logs")
            st.code("\n".join(st.session_state.logs[-40:]), language="text")
        else:
            st.info("Run the scraper to see progress logs here.")

    if isinstance(st.session_state.results, pd.DataFrame):
        st.subheader("Scraped output")
        if st.session_state.results.empty:
            st.warning("No rows were returned from the scraper.")
        else:
            st.dataframe(st.session_state.results, use_container_width=True, hide_index=True)
            st.download_button(
                label="Download current scrape Excel",
                data=export_dataframe_to_excel(st.session_state.results, "telegram_customer_data.xlsx"),
                file_name="telegram_customer_data.xlsx",
                mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            )

    st.subheader("Saved Google Sheet data")
    sheet_df = load_sheet_rows_from_google(config)
    if sheet_df.empty:
        st.info("No saved rows were found in the configured Google Sheet yet.")
    else:
        available_dates = []
        if "Message_Date" in sheet_df.columns:
            available_dates = sorted(
                pd.to_datetime(sheet_df["Message_Date"], errors="coerce")
                .dropna()
                .dt.strftime("%Y-%m-%d")
                .unique()
                .tolist()
            )

        col1, col2, col3 = st.columns(3)
        with col1:
            min_date_filter = st.date_input(
                "From date",
                min_value=pd.to_datetime(available_dates[0], errors="coerce").date() if available_dates else None,
                max_value=pd.to_datetime(available_dates[-1], errors="coerce").date() if available_dates else None,
                value=pd.to_datetime(available_dates[0], errors="coerce").date() if available_dates else None,
            )
        with col2:
            max_date_filter = st.date_input(
                "To date",
                min_value=pd.to_datetime(available_dates[0], errors="coerce").date() if available_dates else None,
                max_value=pd.to_datetime(available_dates[-1], errors="coerce").date() if available_dates else None,
                value=pd.to_datetime(available_dates[-1], errors="coerce").date() if available_dates else None,
            )
        with col3:
            search_term = st.text_input(
                "Search channel / sender / customer",
                placeholder="Try a branch name, sender, or customer name",
            )

        if "Message_Date" in sheet_df.columns and available_dates:
            filtered_sheet_df = sheet_df[
                sheet_df["Message_Date"].between(
                    pd.Timestamp(min_date_filter),
                    pd.Timestamp(max_date_filter) + pd.Timedelta(days=1),
                )
            ].copy()
            file_name = f"telegram_customer_data_{min_date_filter}_{max_date_filter}.xlsx"
        else:
            filtered_sheet_df = sheet_df.copy()
            file_name = "telegram_customer_data_all_dates.xlsx"

        if not available_dates:
            filtered_sheet_df = sheet_df.copy()

        if search_term.strip():
            search_mask = filtered_sheet_df.astype(str).apply(
                lambda col: col.str.contains(search_term.strip(), case=False, na=False)
            ).any(axis=1)
            filtered_sheet_df = filtered_sheet_df.loc[search_mask].copy()

        if "Message_Date" in filtered_sheet_df.columns:
            filtered_sheet_df = filtered_sheet_df.sort_values("Message_Date", ascending=False)

        display_df = filtered_sheet_df.copy()

        st.caption(f"Showing {len(display_df)} rows")
        st.dataframe(display_df, use_container_width=True, hide_index=True)

        if "Message_Date" in display_df.columns:
            with st.expander("Date summary"):
                date_summary = (
                    display_df["Message_Date"]
                    .dropna()
                    .dt.strftime("%Y-%m-%d")
                    .value_counts()
                    .sort_index()
                )
                st.dataframe(date_summary.rename("Rows"), use_container_width=True)

        if not display_df.empty:
            st.download_button(
                label=f"Download filtered table Excel",
                data=export_dataframe_to_excel(display_df, file_name),
                file_name=file_name,
                mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            )


if __name__ == "__main__":
    render_app()