"""Build and send the daily pipeline summary (Telegram + Slack).

Usage (from scripts/daily-pipeline.sh):
    python -m yaci_s3.notify --report logs/run-1.json --report logs/run-2.json \
        --step "DRep profile=1,696 profiles" --duration "7m 4s"

Several --report files (one per retry attempt) are merged: the latest state
of each partition wins; expected/pending/errors come from the last report.
"""

import html
import json
import logging
import os
import re
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Tuple

import click
import requests

from .quality import epoch_at

logger = logging.getLogger("yaci_s3.notify")

TELEGRAM_LIMIT = 4000  # Telegram hard limit is 4096 characters per message


def merge_reports(reports: List[dict]) -> dict:
    details: Dict[Tuple[str, str], dict] = {}
    for rep in reports:
        for s in rep.get("summaries", []):
            for d in s.get("details", []):
                details[(d["exporter"], d["partition"])] = d
    last = reports[-1] if reports else {}
    return {
        "started_at": reports[0].get("started_at") if reports else None,
        "finished_at": last.get("finished_at"),
        "attempts": len(reports),
        "details": list(details.values()),
        "expected": last.get("expected", []),
        "errors": [(s["exporter"], s["error"]) for s in last.get("summaries", []) if "error" in s],
        "dry_run": last.get("dry_run", False),
    }


def _e(text) -> str:
    return html.escape(str(text), quote=False)


def _sort_key(d: dict):
    # daily tables first (by date), then epoch tables (by epoch)
    is_epoch = d.get("partition_type") == "epoch"
    return (is_epoch, d["partition"].zfill(10), d["exporter"])


def _label(d: dict) -> str:
    if d.get("partition_type") == "epoch":
        return f"<b>{_e(d['exporter'])}</b> epoch {_e(d['partition'])}"
    return f"<b>{_e(d['exporter'])}</b> {_e(d['partition'])}"


def build_message(merged: dict, steps: List[Tuple[str, str]], duration: Optional[str] = None,
                  now: Optional[datetime] = None) -> str:
    now = now or datetime.now(timezone.utc)
    details = sorted(merged["details"], key=_sort_key)
    uploaded = [d for d in details if d["status"] in ("uploaded", "dry_run")]
    held = [d for d in details if d["status"] == "held"]
    failed = [d for d in details if d["status"] == "upload_failed"]
    held_keys = {(d["exporter"], d["partition"]) for d in held + failed}
    missing = [e for e in merged["expected"]
               if e["state"] != "uploaded" and (e["exporter"], e["partition"]) not in held_keys]
    errors = merged["errors"]

    if errors or failed:
        icon, headline = "❌", "Pipeline errors: some data was NOT uploaded"
    elif held or missing:
        icon, headline = "⚠️", "Data incomplete: some partitions were NOT uploaded"
    elif uploaded:
        icon, headline = "✅", "All new data verified and uploaded"
    else:
        icon, headline = "✅", "Up to date, nothing new to upload"

    day = (now - timedelta(days=1))
    day_start = day.replace(hour=0, minute=0, second=0, microsecond=0)
    e0, e1 = epoch_at(day_start), epoch_at(day_start + timedelta(hours=23, minutes=59))
    epoch_txt = f"epoch {e0}" if e0 == e1 else f"epochs {e0}–{e1}"

    lines = [f"{icon} <b>Cardano → S3 daily upload</b>", _e(headline)]
    run_txt = f"Run {now:%d %b %H:%M} UTC"
    if duration:
        run_txt += f" ({_e(duration)})"
    if merged.get("attempts", 1) > 1:
        run_txt += f", {merged['attempts']} attempts"
    lines.append(f"{run_txt} · data day {day:%d %b %Y} ({epoch_txt})")
    if merged.get("dry_run"):
        lines.append("<i>DRY RUN: nothing was written to S3</i>")

    if uploaded:
        lines += ["", f"<b>📦 Uploaded to S3 ({len(uploaded)})</b>"]
        for d in uploaded:
            check = " · Koios ✓" if d.get("verified") else ""
            forced = " · replaced existing file" if d.get("forced") else ""
            lines.append(f"✅ {_label(d)}: {_e(d.get('summary') or '')}{check}{forced}")
            for w in d.get("warnings", []):
                lines.append(f"    ⚠️ {_e(w)}")

    if held or failed:
        lines += ["", f"<b>⛔ Held back, NOT uploaded ({len(held) + len(failed)})</b>"]
        for d in held:
            lines.append(f"⛔ {_label(d)}: {_e('; '.join(d.get('reasons', [])) or 'failed checks')}")
        for d in failed:
            lines.append(f"⛔ {_label(d)}: S3 upload failed after retries")
        lines.append("<i>Held partitions are retried automatically on the next run.</i>")

    if missing:
        lines += ["", f"<b>⚠️ Expected but not in S3 ({len(missing)})</b>"]
        for m in missing:
            reason = m.get("reason") or m["state"].replace("_", " ")
            lines.append(f"⚠️ {_label(m)}: {_e(reason)}")

    if errors:
        lines += ["", f"<b>❌ Errors ({len(errors)})</b>"]
        for name, err in errors:
            lines.append(f"❌ <b>{_e(name)}</b>: {_e(err)[:300]}")

    if steps:
        lines += ["", "<b>Other steps</b>"]
        for k, v in steps:
            lines.append(f"• {_e(k)}: {_e(v)}")

    return "\n".join(lines)


def _chunks(text: str, limit: int = TELEGRAM_LIMIT) -> List[str]:
    chunks, cur = [], ""
    for line in text.split("\n"):
        if len(cur) + len(line) + 1 > limit and cur:
            chunks.append(cur)
            cur = ""
        cur += (line if not cur else "\n" + line)
    if cur:
        chunks.append(cur)
    return chunks


def html_to_slack(text: str) -> str:
    text = re.sub(r"</?b>", "*", text)
    text = re.sub(r"</?i>", "_", text)
    text = re.sub(r"<[^>]+>", "", text)
    return html.unescape(text)


def send(text: str) -> bool:
    ok = True
    token, chat = os.getenv("TELEGRAM_BOT_TOKEN"), os.getenv("TELEGRAM_CHAT_ID")
    if token and chat:
        for chunk in _chunks(text):
            try:
                r = requests.post(f"https://api.telegram.org/bot{token}/sendMessage", timeout=30, json={
                    "chat_id": chat, "text": chunk, "parse_mode": "HTML",
                    "disable_web_page_preview": True,
                })
                if r.status_code != 200:
                    ok = False
                    logger.error("Telegram send failed: HTTP %s %s", r.status_code, r.text[:200])
            except requests.RequestException as e:
                ok = False
                logger.error("Telegram send failed: %s", e)
    webhook = os.getenv("SLACK_WEBHOOK_URL")
    if webhook:
        try:
            r = requests.post(webhook, json={"text": html_to_slack(text)}, timeout=30)
            if r.status_code != 200:
                ok = False
                logger.error("Slack send failed: HTTP %s", r.status_code)
        except requests.RequestException as e:
            ok = False
            logger.error("Slack send failed: %s", e)
    return ok


@click.command("yaci-s3-notify")
@click.option("--report", "reports", multiple=True, type=click.Path(exists=True, dir_okay=False),
              help="JSON report from `yaci_s3.cli --report-file` (repeatable, in attempt order)")
@click.option("--step", "steps", multiple=True, help='Extra line, "Name=value" (repeatable)')
@click.option("--duration", default=None, help="Total pipeline duration to show")
@click.option("--print-only", is_flag=True, help="Print the message, do not send it")
def main(reports, steps, duration, print_only):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
    loaded = []
    for path in reports:
        try:
            with open(path) as f:
                loaded.append(json.load(f))
        except (OSError, ValueError) as e:
            logger.error("Cannot read report %s: %s", path, e)
    merged = merge_reports(loaded)
    if not loaded:
        merged["errors"].append(("dune upload", "no run report was produced (the upload step crashed?)"))
    parsed_steps = [tuple(s.split("=", 1)) if "=" in s else (s, "") for s in steps]
    text = build_message(merged, parsed_steps, duration)
    print(text)
    if not print_only:
        send(text)


if __name__ == "__main__":
    main()
