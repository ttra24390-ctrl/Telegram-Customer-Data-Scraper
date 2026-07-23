from __future__ import annotations

import asyncio
import random
import re
import time
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Callable

import gspread
import pandas as pd
import pytz
from google.oauth2.service_account import Credentials
from telethon import TelegramClient
from telethon.errors import FloodWaitError, RPCError
from telethon.sessions import StringSession
from telethon.tl.functions.messages import GetHistoryRequest
from telethon.tl.types import PeerChannel, PeerChat, PeerUser

from config import AppConfig, decode_session_base64

GOOGLE_SHEET_SCOPES = [
    "https://www.googleapis.com/auth/spreadsheets",
]

CAMBODIA_TZ = pytz.timezone("Asia/Phnom_Penh")
LOCATION_MATCH_WINDOW_MINUTES = 15

FIELD_ORDER = [
    "Name", "Tel", "Business", "Purpose", "Bank", "Amount", "Interest",
    "Loan Type", "Tenure", "Maturity", "Status", "Potential H/M/L", "Potential Product",
    "Remark",
]

SHEET_COLUMNS = [
    "Source_Channel", "Sender_ID", "Sender_Name", "Name", "Tel", "Business",
    "Purpose", "Bank", "Amount", "Interest", "Loan_Type", "Tenure", "Maturity",
    "Status", "Potential_Level", "Potential_Product", "Remark", "Message_Date", "Latitude",
    "Longitude", "Raw_Text", "Has_Image", "Has_Location",
]

FIELD_LABEL_ALIASES = {
    "name": "Name",
    "tel": "Tel",
    "telephone": "Tel",
    "business": "Business",
    "purpose": "Purpose",
    "bank": "Bank",
    "amount": "Amount",
    "interest": "Interest",
    "loan type": "Loan Type",
    "tenure": "Tenure",
    "maturity": "Maturity",
    "status": "Status",
    "potential": "Potential H/M/L",
    "potential h/m/l": "Potential H/M/L",
    "potential level": "Potential H/M/L",
    "potential product": "Potential Product",
    "remark": "Remark",
    "remarks": "Remark",
}

LABEL_PATTERN = (
    r"Potential\s*Product|Potential\s*H/M/L|Potential\s*Level|Loan\s*Type|"
    r"Telephone|Tel|Business|Purpose|Bank|Amount|Interest|Tenure|Maturity|Status|"
    r"Name|Remarks?|Potential"
)
LABEL_SEPARATOR_PATTERN = r"\s*[:：\-–—]\s*"
LABEL_LINE_RE = re.compile(
    rf"^\s*(?:[-*•]\s*)?(?P<label>{LABEL_PATTERN})\s*{LABEL_SEPARATOR_PATTERN}\s*(?P<value>.*)$",
    re.IGNORECASE,
)
INLINE_LABEL_RE = re.compile(
    rf"(?<!^)(?<!\n)\s+(?=(?:{LABEL_PATTERN})\s*{LABEL_SEPARATOR_PATTERN})",
    re.IGNORECASE,
)
ONLY_LABEL_RE = re.compile(
    rf"^(?:{LABEL_PATTERN})\s*{LABEL_SEPARATOR_PATTERN}?\s*$",
    re.IGNORECASE,
)


@dataclass
class ScrapeStats:
    request_count: int = 0
    message_count: int = 0
    channel_count: int = 0
    skipped_too_old: int = 0
    skipped_too_new: int = 0
    skipped_no_text: int = 0
    skipped_no_structured: int = 0
    records_found: int = 0
    started_at: float = 0.0
    elapsed_seconds: float = 0.0


@dataclass
class ScrapeResult:
    dataframe: pd.DataFrame
    stats: ScrapeStats
    logs: list[str]


class ScraperRunner:
    def __init__(
        self,
        config: AppConfig,
        target_channels: list[str],
        min_date: datetime,
        now: datetime,
        testing_mode: bool,
        on_log: Callable[[str], None] | None = None,
    ):
        self.config = config
        self.target_channels = target_channels
        self.min_date = min_date
        self.now = now
        self.testing_mode = testing_mode
        self.on_log = on_log or (lambda msg: None)
        self.logs: list[str] = []
        self.sender_cache: dict[str, str] = {}
        self.request_count = 0
        self.message_count = 0
        self.stop_requested = False
        self.history_limit = 100
        self.max_requests_per_run = 1000000
        self.max_messages = 1000000
        self.delay_min = 4.0 if testing_mode else 2.0
        self.delay_max = 8.0 if testing_mode else 4.0
        self.entity_delay_min = 1.5 if testing_mode else 0.5
        self.entity_delay_max = 2.5 if testing_mode else 1.0
        self.stats = ScrapeStats(started_at=time.time())

    def log(self, message: str) -> None:
        self.logs.append(message)
        self.on_log(message)

    def can_continue(self) -> bool:
        if self.stop_requested:
            return False
        if self.request_count >= self.max_requests_per_run:
            return False
        if self.message_count >= self.max_messages:
            return False
        return True

    async def testing_delay(self, delay_min: float | None = None, delay_max: float | None = None) -> None:
        delay = random.uniform(delay_min or self.delay_min, delay_max or self.delay_max)
        await asyncio.sleep(delay)

    def get_sender_id(self, from_id) -> str:
        if isinstance(from_id, PeerUser):
            return str(from_id.user_id)
        if isinstance(from_id, PeerChannel):
            return str(from_id.channel_id)
        if isinstance(from_id, PeerChat):
            return str(from_id.chat_id)
        return str(from_id)

    async def get_sender_info(self, client, from_id):
        sender_id = self.get_sender_id(from_id)
        if sender_id in self.sender_cache:
            return sender_id, self.sender_cache[sender_id]

        try:
            sender = await client.get_entity(from_id)
            self.request_count += 1
            first = getattr(sender, "first_name", "") or ""
            last = getattr(sender, "last_name", "") or ""
            sender_name = (first + " " + last).strip() or getattr(sender, "username", f"ID:{sender_id}")
            self.sender_cache[sender_id] = sender_name
            await asyncio.sleep(random.uniform(self.entity_delay_min, self.entity_delay_max))
            return sender_id, sender_name
        except Exception:
            sender_name = f"ID:{sender_id}"
            self.sender_cache[sender_id] = sender_name
            return sender_id, sender_name

    def normalize_field_label(self, label):
        cleaned = re.sub(r"\s+", " ", str(label or "").strip().lower())
        return FIELD_LABEL_ALIASES.get(cleaned)

    def prepare_structured_text(self, text):
        normalized = str(text or "").replace("\r\n", "\n").replace("\r", "\n")
        normalized = re.sub(r"[\u200b\u200c\u200d\ufeff]", "", normalized)
        return INLINE_LABEL_RE.sub("\n", normalized)

    def clean_extracted_value(self, value):
        cleaned = re.sub(r"\s+", " ", str(value or "").strip())
        if not cleaned:
            return ""
        if ONLY_LABEL_RE.match(cleaned):
            return ""
        lower_cleaned = cleaned.lower()
        for alias in FIELD_LABEL_ALIASES.keys():
            if lower_cleaned == alias:
                return ""
        return cleaned

    def extract_info_from_text(self, text):
        data = {field: "" for field in FIELD_ORDER}
        normalized_text = self.prepare_structured_text(text)
        current_key = None
        current_value_lines = []

        for raw_line in normalized_text.splitlines():
            line = raw_line.rstrip()
            if not line.strip():
                if current_key is not None:
                    current_value_lines.append("")
                continue

            match = LABEL_LINE_RE.match(line)
            if match:
                if current_key is not None:
                    data[current_key] = self.clean_extracted_value("\n".join(current_value_lines))
                current_key = self.normalize_field_label(match.group("label"))
                current_value_lines = [match.group("value") or ""] if current_key else []
                continue

            if current_key is not None:
                if not ONLY_LABEL_RE.match(line.strip()):
                    current_value_lines.append(line.strip())
                continue

        if current_key is not None:
            data[current_key] = self.clean_extracted_value("\n".join(current_value_lines))

        return data

    def has_structured_fields(self, text):
        normalized_text = self.prepare_structured_text(text)
        return any(LABEL_LINE_RE.match(raw_line.strip()) for raw_line in normalized_text.splitlines())

    def extract_geo_from_message(self, msg):
        media = getattr(msg, "media", None)
        if not media:
            return None, None
        geo = getattr(media, "geo", None)
        if geo and hasattr(geo, "lat") and hasattr(geo, "long"):
            return geo.lat, geo.long
        return None, None

    def sanitize_dataframe_for_sheets(self, df):
        df = df.copy()
        df = df.replace([float("inf"), float("-inf")], "")
        df = df.astype(object)
        df = df.where(pd.notnull(df), "")
        return df

    def normalize_sheet_column(self, column):
        alias_key = re.sub(r"[^a-z0-9]+", "_", str(column or "").strip().lower()).strip("_")
        COLUMN_ALIASES = {re.sub(r"[^a-z0-9]+", "_", str(c or "").strip().lower()).strip("_"): c for c in SHEET_COLUMNS}
        COLUMN_ALIASES.update({
            "telephone": "Tel",
            "potential": "Potential_Level",
            "potential_h_m_l": "Potential_Level",
            "potential_level": "Potential_Level",
        })
        return COLUMN_ALIASES.get(alias_key, "")

    def align_to_sheet_columns(self, df):
        aligned = pd.DataFrame(index=df.index)
        for col_index, original_column in enumerate(df.columns):
            target_column = self.normalize_sheet_column(original_column)
            if not target_column:
                continue
            values = df.iloc[:, col_index]
            if target_column in aligned.columns:
                current_has_value = aligned[target_column].astype(str).str.strip() != ""
                aligned[target_column] = aligned[target_column].where(current_has_value, values)
            else:
                aligned[target_column] = values
        return aligned.reindex(columns=SHEET_COLUMNS, fill_value="")

    def pop_best_candidate(self, candidates, target_dt, max_gap_minutes):
        if not candidates:
            return None
        best_idx = None
        best_gap = None
        for idx, item in enumerate(candidates):
            gap = abs((item["date"] - target_dt).total_seconds())
            if gap <= max_gap_minutes * 60:
                if best_gap is None or gap < best_gap:
                    best_gap = gap
                    best_idx = idx
        if best_idx is None:
            return None
        return candidates.pop(best_idx)

    async def scrape_single_target(self, client, target_url):
        messages_data = []
        offset_id = 0
        all_messages = []
        batch_count = 0
        pending_text_records = defaultdict(list)
        pending_location_messages = defaultdict(list)

        try:
            entity = await client.get_entity(target_url)
            self.request_count += 1
            source_channel_name = getattr(entity, "title", target_url)
            self.log(f"Starting scrape for: {source_channel_name}")
            await self.testing_delay()

            min_date_tz = CAMBODIA_TZ.localize(self.min_date)
            now_tz = CAMBODIA_TZ.localize(self.now)
            self.log(f"Filter from {min_date_tz.strftime('%Y-%m-%d %H:%M:%S')} to {now_tz.strftime('%Y-%m-%d %H:%M:%S')}")

            while self.can_continue():
                try:
                    history = await client(
                        GetHistoryRequest(
                            peer=entity,
                            limit=self.history_limit,
                            offset_id=offset_id,
                            offset_date=None,
                            max_id=0,
                            min_id=0,
                            add_offset=0,
                            hash=0,
                        )
                    )
                    self.request_count += 1
                except FloodWaitError as e:
                    wait_time = e.seconds + random.randint(5, 15)
                    self.log(f"FloodWait: waiting {wait_time}s.")
                    await asyncio.sleep(wait_time)
                    continue
                except RPCError as e:
                    self.log(f"RPC Error: {e}")
                    await asyncio.sleep(20)
                    continue

                messages = history.messages
                if not messages:
                    self.log("No more messages.")
                    break

                all_messages.extend(messages)
                self.message_count += len(messages)
                offset_id = messages[-1].id
                batch_count += 1

                for msg in messages:
                    if not self.can_continue():
                        break
                    if not getattr(msg, "date", None):
                        continue

                    msg_date_tz = msg.date.astimezone(CAMBODIA_TZ)
                    if msg_date_tz < min_date_tz:
                        self.stats.skipped_too_old += 1
                        continue
                    if msg_date_tz > now_tz:
                        self.stats.skipped_too_new += 1
                        continue

                    sender_id, sender_name = None, None
                    if getattr(msg, "from_id", None):
                        sender_id, sender_name = await self.get_sender_info(client, msg.from_id)

                    raw_text = msg.message or getattr(msg, "caption", "") or ""
                    text = raw_text.strip()
                    lat, lon = self.extract_geo_from_message(msg)
                    has_location = lat is not None and lon is not None
                    has_media = bool(getattr(msg, "media", None))

                    if has_location and not text:
                        if sender_id:
                            matched_text = self.pop_best_candidate(
                                pending_text_records.get(sender_id, []),
                                msg_date_tz,
                                LOCATION_MATCH_WINDOW_MINUTES,
                            )
                            if matched_text is not None:
                                idx = matched_text["record_index"]
                                messages_data[idx]["Latitude"] = lat
                                messages_data[idx]["Longitude"] = lon
                                messages_data[idx]["Has_Location"] = True
                            else:
                                pending_location_messages[sender_id].append({"date": msg_date_tz, "lat": lat, "lon": lon})
                        continue

                    if not text:
                        self.stats.skipped_no_text += 1
                        continue

                    if not self.has_structured_fields(text):
                        self.stats.skipped_no_structured += 1
                        continue

                    extracted = self.extract_info_from_text(text)
                    customer_data = {
                        "Source_Channel": source_channel_name,
                        "Sender_ID": sender_id or "",
                        "Sender_Name": sender_name or "",
                        "Name": extracted.get("Name", ""),
                        "Tel": extracted.get("Tel", ""),
                        "Business": extracted.get("Business", ""),
                        "Purpose": extracted.get("Purpose", ""),
                        "Bank": extracted.get("Bank", ""),
                        "Amount": extracted.get("Amount", ""),
                        "Interest": extracted.get("Interest", ""),
                        "Loan_Type": extracted.get("Loan Type", ""),
                        "Tenure": extracted.get("Tenure", ""),
                        "Maturity": extracted.get("Maturity", ""),
                        "Status": extracted.get("Status", ""),
                        "Potential_Level": extracted.get("Potential H/M/L", ""),
                        "Potential_Product": extracted.get("Potential Product", ""),
                        "Remark": extracted.get("Remark", ""),
                        "Message_Date": msg_date_tz.strftime("%Y-%m-%d %H:%M:%S"),
                        "Latitude": "",
                        "Longitude": "",
                        "Raw_Text": raw_text,
                        "Has_Image": bool(has_media and not has_location),
                        "Has_Location": False,
                    }

                    if has_location:
                        customer_data["Latitude"] = lat
                        customer_data["Longitude"] = lon
                        customer_data["Has_Location"] = True
                    elif sender_id:
                        matched_location = self.pop_best_candidate(
                            pending_location_messages.get(sender_id, []),
                            msg_date_tz,
                            LOCATION_MATCH_WINDOW_MINUTES,
                        )
                        if matched_location is not None:
                            customer_data["Latitude"] = matched_location["lat"]
                            customer_data["Longitude"] = matched_location["lon"]
                            customer_data["Has_Location"] = True

                    messages_data.append(customer_data)
                    if sender_id and not customer_data["Has_Location"]:
                        pending_text_records[sender_id].append({
                            "date": msg_date_tz,
                            "record_index": len(messages_data) - 1,
                        })

                self.log(f"Batch {batch_count}: {len(messages_data)} records so far")
                if messages[-1].date.astimezone(CAMBODIA_TZ) < min_date_tz:
                    break
                await self.testing_delay()

            self.log(f"Done: {len(all_messages)} messages → {len(messages_data)} customer records")
            self.stats.records_found += len(messages_data)
            return messages_data
        except Exception as e:
            self.log(f"Scraping failed for {target_url}: {e}")
            return messages_data

    def _google_credentials(self):
        return Credentials.from_service_account_info(
            self.config.google.service_account_info,
            scopes=GOOGLE_SHEET_SCOPES,
        )

    def push_to_google_sheet(self, all_data):
        if not all_data:
            self.log("No data to push to Google Sheets.")
            return

        df = pd.DataFrame(all_data)
        df = self.align_to_sheet_columns(df)
        df = self.sanitize_dataframe_for_sheets(df)

        try:
            client = gspread.authorize(self._google_credentials())
            sheet = client.open_by_key(self.config.google.sheet_id).worksheet(self.config.google.worksheet_name)
            existing_values = sheet.get_all_values()

            if len(existing_values) > 1:
                existing_header = existing_values[0]
                existing_rows = [
                    (row + [""] * len(existing_header))[: len(existing_header)]
                    for row in existing_values[1:]
                    if any(str(cell).strip() for cell in row)
                ]
                existing_df = pd.DataFrame(existing_rows, columns=existing_header)
                existing_df = self.align_to_sheet_columns(existing_df)
                combined_df = pd.concat([existing_df, df], ignore_index=True)
                combined_df.drop_duplicates(subset=["Sender_Name", "Message_Date"], keep="last", inplace=True)
            else:
                combined_df = df.copy()

            combined_df = self.align_to_sheet_columns(combined_df)
            combined_df = self.sanitize_dataframe_for_sheets(combined_df)
            sheet.clear()
            sheet.update([SHEET_COLUMNS] + combined_df[SHEET_COLUMNS].values.tolist(), value_input_option="RAW")
            self.log(f"Pushed {len(df)} rows to Google Sheets.")
        except Exception as exc:
            self.log(f"Failed to push data to Google Sheets: {exc}")

    async def run(self):
        all_data = []
        self.log("Starting Telegram scraper")
        self.log(f"Testing mode: {self.testing_mode}")

        session_string = self.config.telegram.session_string
        session_path = decode_session_base64(self.config.telegram.session_base64)

        if session_string:
            session = StringSession(session_string)
            self.log("Using Telegram session_string from secrets.")
        elif session_path:
            session = session_path
            self.log(f"Using persisted Telegram session file: {session_path}")
        else:
            raise ValueError(
                "No valid Telegram session is available. Configure telegram.session_string "
                "or a Base64-encoded Telethon .session file in telegram.session_base64."
            )

        async with TelegramClient(session, self.config.telegram.api_id, self.config.telegram.api_hash) as client:
            await client.start(phone=self.config.telegram.phone_number)
            if not await client.is_user_authorized():
                raise RuntimeError("Telegram authorization failed. Verify the session or one-time login flow.")

            for target_url in self.target_channels:
                if not self.can_continue():
                    self.log("Stop requested or limit reached.")
                    break
                channel_data = await self.scrape_single_target(client, target_url)
                all_data.extend(channel_data)

        self.stats.request_count = self.request_count
        self.stats.message_count = self.message_count
        self.stats.channel_count = len(self.target_channels)
        self.stats.elapsed_seconds = time.time() - self.stats.started_at
        self.stats.records_found = len(all_data)
        self.push_to_google_sheet(all_data)

        dataframe = pd.DataFrame(all_data)
        if not dataframe.empty:
            dataframe = self.align_to_sheet_columns(dataframe)
            dataframe = self.sanitize_dataframe_for_sheets(dataframe)

        return ScrapeResult(dataframe=dataframe, stats=self.stats, logs=self.logs)
