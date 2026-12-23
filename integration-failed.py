import datetime
import json
import logging
import os
import time
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

import requests
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("tb-integration-monitor")


@dataclass
class Config:
    tb_url: str
    tb_user: str
    tb_pass: str
    integration_id: str
    tenant_id: str
    report_interval: int
    cooldown_seconds: int

    telegram_bot_token: str
    telegram_chat_id: str

    wa_api_url: str
    wa_api_key: str
    wa_sender: str
    wa_recipient: str

    @classmethod
    def from_env(cls) -> "Config":
        interval = int(
            os.getenv(
                "REPORT_INTERVAL_SECONDS",
                os.getenv("COOLDOWN_SECONDS", "600"),
            )
        )
        return cls(
            tb_url=os.environ["TB_URL"].strip().rstrip("/"),
            tb_user=os.environ["TB_USER"].strip(),
            tb_pass=os.environ["TB_PASS"],
            integration_id=os.environ["TB_INTEGRATION_ID"].strip(),
            tenant_id=os.environ["TB_TENANT_ID"].strip(),
            report_interval=interval,
            cooldown_seconds=int(os.getenv("COOLDOWN_SECONDS", str(interval))),
            telegram_bot_token=os.getenv("TELEGRAM_BOT_TOKEN", "").strip(),
            telegram_chat_id=os.getenv("TELEGRAM_CHAT_ID", "").strip(),
            wa_api_url=os.getenv("WA_API_URL", "").strip(),
            wa_api_key=os.getenv("WA_API_KEY", "").strip(),
            wa_sender=os.getenv("WA_SENDER", "").strip(),
            wa_recipient=os.getenv("WA_RECIPIENT", "").strip(),
        )


def get_today_range_ms() -> Tuple[int, int]:
    now_local = datetime.datetime.now().astimezone()
    start_local = now_local.replace(hour=0, minute=0, second=0, microsecond=0)
    end_local = now_local.replace(hour=23, minute=59, second=59, microsecond=999000)
    return int(start_local.timestamp() * 1000), int(end_local.timestamp() * 1000)


class ThingsBoardClient:
    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self.session = requests.Session()
        self.token: Optional[str] = None
        self.refresh_token: Optional[str] = None
        self.token_acquired_at: float = 0.0
        self.token_ttl: float = 7200.0

    def login(self) -> None:
        url = f"{self.cfg.tb_url}/api/auth/login"
        payload = {"username": self.cfg.tb_user, "password": self.cfg.tb_pass}
        resp = self.session.post(url, json=payload, timeout=15)
        resp.raise_for_status()
        data = resp.json()
        self.token = data["token"]
        self.refresh_token = data.get("refreshToken")
        self.token_acquired_at = time.monotonic()
        logger.info("Authenticated with ThingsBoard successfully.")

    def _is_token_stale(self) -> bool:
        if not self.token:
            return True
        return (time.monotonic() - self.token_acquired_at) >= self.token_ttl

    def _auth_headers(self) -> Dict[str, str]:
        if self._is_token_stale():
            self.login()
        return {
            "Authorization": f"Bearer {self.token}",
            "Content-Type": "application/json",
            "Accept": "application/json",
        }

    def get_integration_events(
        self, page_size: int = 10, page: int = 0
    ) -> Tuple[List[Dict[str, Any]], int, bool, int, int]:
        start_ms, end_ms = get_today_range_ms()

        url = f"{self.cfg.tb_url}/api/events/INTEGRATION/{self.cfg.integration_id}"
        params = {
            "pageSize": page_size,
            "page": page,
            "sortProperty": "createdTime",
            "sortOrder": "DESC",
            "startTime": start_ms,
            "endTime": end_ms,
            "tenantId": self.cfg.tenant_id,
        }
        body = {"eventType": "DEBUG_INTEGRATION"}

        resp = self.session.post(
            url,
            params=params,
            headers=self._auth_headers(),
            json=body,
            timeout=20,
        )

        if resp.status_code in (401, 403):
            logger.warning("Token rejected (%s). Re-authenticating...", resp.status_code)
            self.login()
            resp = self.session.post(
                url,
                params=params,
                headers=self._auth_headers(),
                json=body,
                timeout=20,
            )

        if not resp.ok:
            logger.error("Events API %s: %s", resp.status_code, resp.text[:500])
            resp.raise_for_status()

        payload = resp.json()
        data = payload.get("data", [])
        total_elements = int(payload.get("totalElements", len(data)))
        has_next = bool(payload.get("hasNext", False))
        return data, total_elements, has_next, start_ms, end_ms


def format_event_time(created_time_ms: int) -> str:
    dt = datetime.datetime.fromtimestamp(
        created_time_ms / 1000.0, tz=datetime.timezone.utc
    ).astimezone()
    return dt.strftime("%Y-%m-%d %H:%M:%S %Z")


def extract_error_events(events: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    return [
        ev
        for ev in events
        if str((ev.get("body") or {}).get("status", "")).upper() == "ERROR"
    ]


def build_alert_message(cfg: Config, event: Dict[str, Any], total_errors: int) -> str:
    created_ms = int(event.get("createdTime", 0))
    time_str = format_event_time(created_ms) if created_ms else "unknown"
    body = event.get("body") or {}

    raw_message = body.get("message")
    if raw_message is None or str(raw_message).strip() == "":
        message_str = "-"
    elif isinstance(raw_message, (dict, list)):
        message_str = json.dumps(raw_message, ensure_ascii=False)
    else:
        message_str = str(raw_message)

    error_msg = body.get("error") or "Unknown error"

    return (
        "⚠️ ThingsBoard TTC - Integration ERROR⚠️\n"
        "Integration Name : TTC INTEGRATION\n"
        f"Integration ID : {cfg.integration_id}\n"
        f"Message        : {message_str}\n"
        f"Latest Time    : {time_str}\n"
        f"Total Error    : {total_errors}\n"
        f"Error          : {error_msg}"
    )


def send_telegram(cfg: Config, text: str) -> None:
    if not cfg.telegram_bot_token or not cfg.telegram_chat_id:
        return
    url = f"https://api.telegram.org/bot{cfg.telegram_bot_token}/sendMessage"
    resp = requests.post(
        url,
        json={"chat_id": cfg.telegram_chat_id, "text": text},
        timeout=15,
    )
    resp.raise_for_status()
    logger.info("Sent Telegram alert to chat_id=%s", cfg.telegram_chat_id)


def normalize_phone(phone: str) -> str:
    digits = "".join(ch for ch in phone if ch.isdigit())
    if digits.startswith("0"):
        return "62" + digits[1:]
    return digits


def normalize_target(target: str) -> str:
    t = target.strip()
    if "@g.us" in t:
        return t
    return normalize_phone(t)


def send_whatsapp(cfg: Config, text: str) -> None:
    if not cfg.wa_api_url or not cfg.wa_recipient:
        return

    targets = [normalize_target(t) for t in cfg.wa_recipient.split(",") if t.strip()]
    headers = {"Authorization": cfg.wa_api_key}
    payload = {
        "target": ",".join(targets),
        "message": text,
        "countryCode": "62",
    }

    resp = requests.post(cfg.wa_api_url, headers=headers, data=payload, timeout=15)
    resp.raise_for_status()

    try:
        res_json = resp.json()
    except ValueError:
        res_json = resp.text

    logger.info("Fonnte response: %s", res_json)
    if isinstance(res_json, dict) and res_json.get("status") is False:
        raise RuntimeError(f"Fonnte send failed: {res_json}")

    logger.info("Sent WhatsApp alert from=%s to=%s", cfg.wa_sender, ",".join(targets))


def dispatch_notifications(cfg: Config, event: Dict[str, Any], total_errors: int) -> None:
    text = build_alert_message(cfg, event, total_errors)
    for channel_name, fn in [
        ("Telegram", lambda: send_telegram(cfg, text)),
        ("WhatsApp", lambda: send_whatsapp(cfg, text)),
    ]:
        try:
            fn()
        except Exception as exc:
            logger.error("Failed to send %s notification: %s", channel_name, exc)


def run_service(cfg: Config) -> None:
    client = ThingsBoardClient(cfg)
    client.login()

    logger.info(
        "Starting ThingsBoard error monitor (report_interval=%ss, tenant=%s)...",
        cfg.report_interval,
        cfg.tenant_id,
    )

    while True:
        cycle_start = time.monotonic()
        try:
            events, total_elements, has_next, start_ms, end_ms = client.get_integration_events(
                page_size=10, page=0
            )

            # Jika debug event kosong (data == [] dan totalElements == 0), tidak perlu kirim notif
            if not events and total_elements == 0:
                print(f"[debug event] : empty (range={start_ms}..{end_ms}). Skipping notification.")
            else:
                error_events = extract_error_events(events)
                total_error = total_elements if (has_next or total_elements > 0) else len(error_events)

                if error_events and total_error > 0:
                    latest_error = max(
                        error_events, key=lambda e: int(e.get("createdTime", 0))
                    )
                    print(f"[total error] : {total_error}")
                    dispatch_notifications(cfg, latest_error, total_error)
                else:
                    print(f"[total error] : 0 (range={start_ms}..{end_ms}). Skipping notification.")

        except requests.RequestException as exc:
            logger.error("HTTP/Network error while polling ThingsBoard: %s", exc)
        except Exception as exc:
            logger.exception("Unexpected error in monitor loop: %s", exc)

        elapsed = time.monotonic() - cycle_start
        sleep_for = max(1.0, cfg.report_interval - elapsed)
        time.sleep(sleep_for)


if __name__ == "__main__":
    config = Config.from_env()
    run_service(config)