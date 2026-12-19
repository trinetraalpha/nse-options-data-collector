"""
Upstox OAuth2 & Pre-Market Token Validator / Refresh Helper.

Upstox standard OAuth access tokens expire daily around 03:30 AM IST.
This module provides:
  - Pre-market token validation against /v2/user/profile with optional webhook/Telegram alert
  - OAuth2 dialog URL generator (--login-url)
  - Authorization code exchange (--exchange-code) that updates .env atomically
"""

import argparse
import os
import sys
import tempfile
from pathlib import Path
from urllib.parse import urlencode

import requests

from config import INDICES, ROOT_DIR, UPSTOX_V2_BASE, UPSTOX_V3_BASE, load_env
from utils.logger import get_logger

log = get_logger("upstox_auth")


def send_alert(message: str) -> None:
    """Dispatch non-fatal operational alerts via ALERT_WEBHOOK_URL or Telegram if configured."""
    webhook = os.environ.get("ALERT_WEBHOOK_URL", "").strip()
    if webhook:
        try:
            requests.post(webhook, json={"text": message}, timeout=5)
        except Exception as exc:
            log.warning("Webhook alert failed: %s", exc)

    tg_token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    tg_chat = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
    if tg_token and tg_chat:
        try:
            requests.post(
                f"https://api.telegram.org/bot{tg_token}/sendMessage",
                json={"chat_id": tg_chat, "text": message},
                timeout=5,
            )
        except Exception as exc:
            log.warning("Telegram alert failed: %s", exc)


def build_login_url(
    api_key: str | None = None,
    redirect_uri: str | None = None,
    state: str = "upstox_collector",
) -> str:
    """Construct the Upstox OAuth2 authorization URL for interactive browser login."""
    key = api_key or os.environ.get("UPSTOX_API_KEY", "").strip()
    redir = redirect_uri or os.environ.get("UPSTOX_REDIRECT_URI", "").strip()
    if not key or not redir:
        raise ValueError("UPSTOX_API_KEY and UPSTOX_REDIRECT_URI must be set.")
    qs = urlencode({"response_type": "code", "client_id": key, "redirect_uri": redir, "state": state})
    return f"{UPSTOX_V2_BASE}/login/authorization/dialog?{qs}"


def update_env_token(new_token: str, env_path: Path | None = None) -> Path:
    """Atomically write or update UPSTOX_ACCESS_TOKEN in .env."""
    target = env_path or (ROOT_DIR / ".env")
    lines = []
    found = False
    if target.is_file():
        with open(target, "r", encoding="utf-8") as f:
            for line in f:
                if line.strip().startswith("UPSTOX_ACCESS_TOKEN="):
                    lines.append(f"UPSTOX_ACCESS_TOKEN={new_token}\n")
                    found = True
                else:
                    lines.append(line)
    if not found:
        if lines and not lines[-1].endswith("\n"):
            lines[-1] += "\n"
        lines.append(f"UPSTOX_ACCESS_TOKEN={new_token}\n")

    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_name = None
    try:
        with tempfile.NamedTemporaryFile("w", dir=str(target.parent), delete=False, encoding="utf-8") as tf:
            tf.writelines(lines)
            tmp_name = tf.name
        os.replace(tmp_name, target)
    except Exception:
        if tmp_name and os.path.exists(tmp_name):
            os.remove(tmp_name)
        raise
    os.environ["UPSTOX_ACCESS_TOKEN"] = new_token
    return target


def exchange_code_for_token(
    auth_code: str,
    api_key: str | None = None,
    api_secret: str | None = None,
    redirect_uri: str | None = None,
    save_to_env: bool = True,
) -> str:
    """Exchange an OAuth authorization code for a fresh Upstox access_token."""
    key = api_key or os.environ.get("UPSTOX_API_KEY", "").strip()
    secret = api_secret or os.environ.get("UPSTOX_API_SECRET", "").strip()
    redir = redirect_uri or os.environ.get("UPSTOX_REDIRECT_URI", "").strip()
    if not key or not secret or not redir:
        raise ValueError("UPSTOX_API_KEY, UPSTOX_API_SECRET, and UPSTOX_REDIRECT_URI must be set.")

    resp = requests.post(
        f"{UPSTOX_V2_BASE}/login/authorization/token",
        headers={"Accept": "application/json", "Content-Type": "application/x-www-form-urlencoded"},
        data={
            "code": auth_code.strip(),
            "client_id": key,
            "client_secret": secret,
            "redirect_uri": redir,
            "grant_type": "authorization_code",
        },
        timeout=15,
    )
    if resp.status_code != 200:
        raise RuntimeError(f"Token exchange failed (HTTP {resp.status_code}): {resp.text}")
    payload = resp.json()
    token = payload.get("access_token")
    if not token:
        raise RuntimeError(f"No access_token in response: {payload}")
    if save_to_env:
        env_file = update_env_token(token)
        log.info("Updated UPSTOX_ACCESS_TOKEN in %s", env_file)
    return token


def verify_access_token(token: str | None = None, alert_on_failure: bool = True) -> tuple[bool, str]:
    """
    Validate UPSTOX_ACCESS_TOKEN via /v3/market-quote/ltp (Nifty 50).
    Uses a Market Data endpoint rather than /v2/user/profile so long-lived
    read-only Analytics Tokens work without requiring a whitelisted Static IP.
    Returns (is_valid, detail_message). Fires alert on 401/missing token.
    """
    tok = (token or os.environ.get("UPSTOX_ACCESS_TOKEN", "")).strip()
    if not tok or tok == "your_upstox_access_token":
        msg = "UPSTOX_ACCESS_TOKEN is missing or placeholder in .env. Generate a new token before market open."
        log.error(msg)
        if alert_on_failure:
            send_alert(f"[Upstox Collector Auth Alert] {msg}")
        return False, msg

    try:
        resp = requests.get(
            f"{UPSTOX_V3_BASE}/market-quote/ltp",
            params={"instrument_key": INDICES["NIFTY"]},
            headers={"Authorization": f"Bearer {tok}", "Accept": "application/json"},
            timeout=10,
        )
        if resp.status_code == 200 and resp.json().get("status") == "success":
            return True, "Token valid for Upstox Market Data v3 (Analytics or OAuth)"
        if resp.status_code == 401:
            msg = (
                "Upstox access token expired or invalid (HTTP 401). "
                "Refresh your Analytics Token or daily OAuth token in .env."
            )
            log.error(msg)
            if alert_on_failure:
                send_alert(f"[Upstox Collector Auth Alert] {msg}")
            return False, msg
        msg = f"Unexpected auth check response: HTTP {resp.status_code} ({resp.text[:200]})"
        log.warning(msg)
        return False, msg
    except requests.RequestException as exc:
        msg = f"Network error verifying Upstox token: {exc}"
        log.warning(msg)
        return False, msg


def main() -> int:
    load_env()
    parser = argparse.ArgumentParser(description="Upstox v3 Auth & Token Helper")
    parser.add_argument("--check", action="store_true", help="Verify current UPSTOX_ACCESS_TOKEN")
    parser.add_argument("--login-url", action="store_true", help="Print OAuth login URL")
    parser.add_argument("--exchange-code", type=str, help="Exchange auth code and save token to .env")
    args = parser.parse_args()

    if args.login_url:
        print(build_login_url())
        return 0
    if args.exchange_code:
        exchange_code_for_token(args.exchange_code)
        ok, msg = verify_access_token(alert_on_failure=False)
        print(msg)
        return 0 if ok else 1

    ok, msg = verify_access_token(alert_on_failure=True)
    print(msg)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
