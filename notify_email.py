#!/usr/bin/env python3
"""
Email a report after a live publish: whether it succeeded and, if so, a
table of companies whose job listings changed.

Compares the listing in git commit OLD_REF (what was live before this run)
with the freshly generated index.html.

Settings come from the environment (never put them in this file):
    SMTP_USER      Google Workspace account that sends the mail
    SMTP_PASSWORD  an App Password for that account
    NOTIFY_TO      recipients, comma-separated

Examples:
    python notify_email.py --status success --old-ref HEAD --dry-run
    python notify_email.py --status failure --log publish.log
"""

import argparse
import html
import os
import smtplib
import subprocess
import sys
from collections import Counter
from datetime import datetime
from email.message import EmailMessage
from zoneinfo import ZoneInfo

SMTP_HOST = "smtp.gmail.com"
SMTP_PORT = 465
PAGE_URL = "https://www.massrobotics.org/massrobotics-resident-startups/"


def parse_listing(page_html):
    """{company name: Counter of (link or title, title)} from a listing page.
    A Counter, because some boards list the same posting twice."""
    # Imported here so a failure email still goes out if setup broke
    # before the dependencies were installed.
    from bs4 import BeautifulSoup
    soup = BeautifulSoup(page_html or "", "lxml")
    companies = {}
    for co in soup.select(".company"):
        img = co.select_one("img.company-logo")
        name_el = co.select_one(".company-name")
        name = (img.get("alt") if img and img.get("alt") else
                name_el.get_text(" ", strip=True).removesuffix(" career page")
                if name_el else "?")
        jobs = Counter()
        for li in co.select("ul.jobs li:not(.jobs-head)"):
            t = li.select_one(".job-title")
            if not t:
                continue
            title = t.get_text(" ", strip=True)
            jobs[(t.get("href") or title, title)] += 1
        companies[name] = jobs
    return companies


def diff_listings(old, new):
    """Rows of (company, added titles, removed titles, now count), sorted."""
    rows = []
    for name in sorted(set(old) | set(new), key=str.lower):
        o, n = old.get(name, Counter()), new.get(name, Counter())
        added = [title for _, title in (n - o).elements()]
        removed = [title for _, title in (o - n).elements()]
        if added or removed:
            rows.append((name, added, removed, n.total()))
    return rows


def total(listing):
    return sum(j.total() for j in listing.values())


def render_success(old, new, rows, run_url):
    old_n, new_n = total(old), total(new)
    esc = html.escape
    parts = [
        f"<p>The jobs page was updated successfully: "
        f"<b>{new_n} jobs</b> from {sum(1 for j in new.values() if j)} companies "
        f"(was {old_n}).</p>",
        f'<p><a href="{PAGE_URL}">View the page</a></p>',
    ]
    if not rows:
        parts.append("<p>No company's listings changed since the last update.</p>")
    else:
        cell = 'style="border:1px solid #ccc;padding:4px 8px;text-align:{}"'
        head = "".join(f"<th {cell.format(a)}>{h}</th>" for h, a in
                       [("Company", "left"), ("Added", "right"),
                        ("Removed", "right"), ("Jobs now", "right")])
        body = "".join(
            f"<tr><td {cell.format('left')}>{esc(name)}</td>"
            f"<td {cell.format('right')}>{'+' + str(len(a)) if a else ''}</td>"
            f"<td {cell.format('right')}>{'−' + str(len(r)) if r else ''}</td>"
            f"<td {cell.format('right')}>{now}</td></tr>"
            for name, a, r, now in rows)
        parts.append(f'<table style="border-collapse:collapse">'
                     f"<tr>{head}</tr>{body}</table>")
        details = []
        for name, a, r, _ in rows:
            items = ([f"<li>+ {esc(t)}</li>" for t in a] +
                     [f'<li style="color:#888">− {esc(t)}</li>' for t in r])
            details.append(f"<p><b>{esc(name)}</b></p><ul>{''.join(items)}</ul>")
        parts.append("<h3>Details</h3>" + "".join(details))
    parts.append(f'<p style="color:#888">Run log: <a href="{run_url}">{run_url}</a></p>')
    return "".join(parts)


def render_failure(log_text, run_url):
    tail = "\n".join(log_text.strip().splitlines()[-25:]) if log_text else ""
    return (
        "<p><b>The jobs page was NOT updated.</b> The live page still shows "
        "the previous listing.</p>"
        + (f"<pre>{html.escape(tail)}</pre>" if tail else "")
        + f'<p>Run log: <a href="{run_url}">{run_url}</a></p>'
    )


def git_show(ref, path):
    r = subprocess.run(["git", "show", f"{ref}:{path}"],
                       capture_output=True, text=True)
    return r.stdout if r.returncode == 0 else ""


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--status", required=True, choices=["success", "failure"])
    ap.add_argument("--old-ref", default="HEAD",
                    help="git commit holding the previously published listing")
    ap.add_argument("--new-file", default="index.html")
    ap.add_argument("--log", help="log file to quote in a failure email")
    ap.add_argument("--test", action="store_true",
                    help='mark the subject "[TEST]"')
    ap.add_argument("--dry-run", action="store_true",
                    help="write the email to email_preview.html; send nothing")
    args = ap.parse_args()

    server = os.environ.get("GITHUB_SERVER_URL", "https://github.com")
    repo = os.environ.get("GITHUB_REPOSITORY", "")
    run_id = os.environ.get("GITHUB_RUN_ID", "")
    run_url = f"{server}/{repo}/actions/runs/{run_id}" if repo else "(local run)"
    today = f"{datetime.now(ZoneInfo('America/New_York')):%b %-d}"

    if args.status == "success":
        old = parse_listing(git_show(args.old_ref, "index.html"))
        with open(args.new_file, encoding="utf-8") as f:
            new = parse_listing(f.read())
        rows = diff_listings(old, new)
        added = sum(len(a) for _, a, _, _ in rows)
        removed = sum(len(r) for _, _, r, _ in rows)
        subject = (f"Jobs page updated {today}: {total(new)} jobs "
                   f"(+{added} / −{removed})")
        body = render_success(old, new, rows, run_url)
    else:
        log_text = ""
        if args.log and os.path.exists(args.log):
            with open(args.log, encoding="utf-8", errors="replace") as f:
                log_text = f.read()
        subject = f"Jobs page update FAILED {today}"
        body = render_failure(log_text, run_url)

    if args.test:
        subject = "[TEST] " + subject

    if args.dry_run:
        with open("email_preview.html", "w", encoding="utf-8") as f:
            f.write(f"<h2>{html.escape(subject)}</h2>{body}")
        print(f"Subject: {subject}\nDry run: wrote email_preview.html")
        return

    user = os.environ.get("SMTP_USER")
    password = os.environ.get("SMTP_PASSWORD")
    to = [a.strip() for a in os.environ.get("NOTIFY_TO", "").split(",") if a.strip()]
    if not (user and password and to):
        sys.exit("Set SMTP_USER, SMTP_PASSWORD and NOTIFY_TO in the environment.")

    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = f"MassRobotics Jobs Bot <{user}>"
    msg["To"] = ", ".join(to)
    msg.set_content("This report is in HTML; view it in an email client "
                    f"that shows HTML.\n\n{run_url}")
    msg.add_alternative(f"<html><body>{body}</body></html>", subtype="html")
    with smtplib.SMTP_SSL(SMTP_HOST, SMTP_PORT, timeout=60) as smtp:
        smtp.login(user, password)
        smtp.send_message(msg)
    print(f"Sent: {subject} → {len(to)} recipient(s)")


if __name__ == "__main__":
    main()
