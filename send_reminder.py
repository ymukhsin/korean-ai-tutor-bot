"""Send the 'turn the laptop on' reminder email for the HaruSori README task.

Credential handling:
- SMTP_USER / EMAIL_TO are fixed (the user's own Gmail address).
- The Gmail App Password is stored DPAPI-encrypted (current Windows user) in
  `.smtp_cred.txt` next to this script, decrypted via PowerShell's
  ConvertFrom-SecureString. It is never written to source or git.

Usage:
    python send_reminder.py [--subject "..."] [--body "..."]
"""

import os
import smtplib
import ssl
import subprocess
import sys
from email.message import EmailMessage

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CRED_FILE = os.path.join(BASE_DIR, ".smtp_cred.txt")
SMTP_USER = "ymukhsinjon@gmail.com"
EMAIL_TO = "ymukhsinjon@gmail.com"
SMTP_HOST = "smtp.gmail.com"
SMTP_PORT = 587


def _load_app_password() -> str:
    if not os.path.exists(CRED_FILE):
        raise FileNotFoundError(f"Missing credential file: {CRED_FILE}")
    ps = (
        "$enc = Get-Content -LiteralPath '" + CRED_FILE.replace("'", "''") + "' -Raw; "
        "$s = ConvertTo-SecureString $enc; "
        "[Runtime.InteropServices.Marshal]::PtrToStringAuto("
        "[Runtime.InteropServices.Marshal]::SecureStringToBSTR($s))"
    )
    result = subprocess.run(
        ["powershell", "-NoProfile", "-NonInteractive", "-Command", ps],
        capture_output=True,
        text=True,
        timeout=30,
    )
    if result.returncode != 0 or not result.stdout.strip():
        raise RuntimeError(f"Failed to decrypt credential: {result.stderr.strip()[:200]}")
    return result.stdout.strip()


def send_reminder(subject: str, body: str) -> None:
    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = SMTP_USER
    msg["To"] = EMAIL_TO
    msg.set_content(body)

    password = _load_app_password()
    ctx = ssl.create_default_context()
    with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=25) as server:
        server.ehlo()
        server.starttls(context=ctx)
        server.ehlo()
        server.login(SMTP_USER, password)
        server.send_message(msg)


def main() -> int:
    subject = "HaruSori: 19:00 KST README refresh — turn the laptop on"
    body = (
        "Hi! This is your HaruSori reminder.\n\n"
        "It's time for the scheduled README.md UX refresh (19:00 KST).\n"
        "Turn the laptop on / open DeepSeek Harness so the scheduled task can run "
        "and commit+push the README update.\n\n"
        "-- HaruSori desktop agent"
    )
    args = sys.argv[1:]
    if "--subject" in args:
        subject = args[args.index("--subject") + 1]
    if "--body" in args:
        body = args[args.index("--body") + 1]
    try:
        send_reminder(subject, body)
        print("REMINDER_SENT")
        return 0
    except Exception as exc:
        print(f"REMINDER_FAILED: {type(exc).__name__}: {exc}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
