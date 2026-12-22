#!/usr/bin/env python3
"""
Publish the generated jobs listing (index.html) to the MassRobotics
WordPress page, replacing the page's whole content.

Credentials come from the environment (never put them in this file):
    WP_USER          WordPress username of the dedicated publishing account
    WP_APP_PASSWORD  an Application Password for that user
                     (WordPress → Users → Profile → Application Passwords)

Examples:
    python publish_wordpress.py --dry-run          # build fragment, no upload
    python publish_wordpress.py --create-draft     # upload to a new draft page
    python publish_wordpress.py --page-id 12345    # update a test page
    python publish_wordpress.py                    # update the live page

Safety check: the upload is refused if the new listing has far fewer jobs
than the page currently shows (e.g. a scrape that half-failed), unless
--force is given.
"""

import argparse
import os
import re
import sys

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

SITE = "https://www.massrobotics.org"
LIVE_PAGE_ID = 11589  # https://www.massrobotics.org/massrobotics-resident-startups/
SOURCE_FILE = "index.html"
FRAGMENT_FILE = "wp_fragment.html"
TIMEOUT = 60

# The site's firewall blocks the default python-requests User-Agent.
HTTP = requests.Session()
HTTP.headers["User-Agent"] = "MassRoboticsJobsPublisher/1.0"

# The site sometimes times out briefly (e.g. a 504 on 2026-12-21 failed a
# whole run). Retry server errors and dropped connections up to 4 times,
# waiting 0s, 20s, 40s, then 80s before each retry. POST is included:
# re-sending the same page content is harmless (with --create-draft it
# could leave a duplicate draft).
HTTP.mount("https://", HTTPAdapter(max_retries=Retry(
    total=4,
    backoff_factor=10,
    status_forcelist=(429, 500, 502, 503, 504),
    allowed_methods=frozenset({"GET", "POST"}),
    raise_on_status=False,  # hand the last response back to raise_for_status
)))

COUNT_RE = re.compile(r'class="hero-count">\s*(\d+)\s+jobs')


def build_fragment(html):
    """
    Turn the full standalone page into content WordPress can hold: keep the
    font link, styles, body markup and scripts; drop <html>/<head>/<body>,
    <meta> and <title> (WordPress supplies those). Wrapped as one Custom HTML
    block so the block editor shows it as such.
    """
    head = re.search(r"<head>(.*?)</head>", html, re.S | re.I)
    body = re.search(r"<body[^>]*>(.*)</body>", html, re.S | re.I)
    if not head or not body:
        raise ValueError(f"{SOURCE_FILE} doesn't look like a full HTML page")
    head_html = re.sub(r"<meta[^>]*>\s*|<title>.*?</title>\s*", "",
                       head.group(1), flags=re.S | re.I)
    inner = head_html.strip() + "\n" + body.group(1).strip()
    return f"<!-- wp:html -->\n{inner}\n<!-- /wp:html -->\n"


def job_count(html):
    m = COUNT_RE.search(html or "")
    return int(m.group(1)) if m else None


def live_job_count(page_id):
    """Job count currently shown on the page (public read, no login)."""
    r = HTTP.get(f"{SITE}/wp-json/wp/v2/pages/{page_id}",
                     params={"_fields": "content"}, timeout=TIMEOUT)
    r.raise_for_status()
    return job_count(r.json()["content"]["rendered"])


def auth():
    user = os.environ.get("WP_USER")
    password = os.environ.get("WP_APP_PASSWORD")
    if not user or not password:
        sys.exit("Set WP_USER and WP_APP_PASSWORD in the environment.")
    return (user, password)


def upload(path, payload):
    r = HTTP.post(f"{SITE}/wp-json/wp/v2/{path}", json=payload,
                      auth=auth(), params={"context": "edit"}, timeout=TIMEOUT)
    if r.status_code in (401, 403):
        sys.exit(f"WordPress refused the login ({r.status_code}): {r.text[:300]}\n"
                 "Check WP_USER / WP_APP_PASSWORD and that the account can "
                 "edit pages. Some security plugins also block API logins.")
    r.raise_for_status()
    page = r.json()
    raw = page.get("content", {}).get("raw", "")
    # Accounts without the "unfiltered HTML" permission have <style> and
    # <script> silently stripped — the page would publish but look broken.
    if "<style>" not in raw or "<script>" not in raw:
        sys.exit("Uploaded, but WordPress stripped the <style>/<script> parts. "
                 "The account needs the unfiltered_html capability "
                 "(Administrator on a single site). Restore the page from "
                 "its Revisions in WordPress.")
    return page


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    target = ap.add_mutually_exclusive_group()
    target.add_argument("--page-id", type=int, default=LIVE_PAGE_ID,
                        help=f"page to replace (default: live page {LIVE_PAGE_ID})")
    target.add_argument("--create-draft", action="store_true",
                        help="create a new draft page instead (for testing)")
    ap.add_argument("--dry-run", action="store_true",
                    help=f"only write {FRAGMENT_FILE}; upload nothing")
    ap.add_argument("--min-ratio", type=float, default=0.6,
                    help="refuse if new job count < this fraction of the "
                         "page's current count (default 0.6)")
    ap.add_argument("--force", action="store_true",
                    help="skip the job-count safety check")
    args = ap.parse_args()

    with open(SOURCE_FILE, encoding="utf-8") as f:
        html = f.read()
    fragment = build_fragment(html)
    with open(FRAGMENT_FILE, "w", encoding="utf-8") as f:
        f.write(fragment)

    new_count = job_count(html)
    print(f"New listing: {new_count} jobs ({len(fragment):,} bytes) → {FRAGMENT_FILE}")
    if not new_count:
        sys.exit("No job count found in the new listing; refusing to publish.")

    if not args.create_draft and not args.force:
        old_count = live_job_count(args.page_id)
        print(f"Page {args.page_id} currently shows: {old_count} jobs")
        if old_count and new_count < old_count * args.min_ratio:
            sys.exit(f"Refusing to publish: {new_count} jobs is under "
                     f"{args.min_ratio:.0%} of the current {old_count}. "
                     "Check the scraper output, or rerun with --force.")

    if args.dry_run:
        print("Dry run: nothing uploaded.")
        return

    if args.create_draft:
        page = upload("pages", {"title": "Resident Jobs (test draft)",
                                "status": "draft", "content": fragment})
        print(f"Created draft page {page['id']}. Preview it while logged in:\n"
              f"  {SITE}/?page_id={page['id']}&preview=true")
    else:
        page = upload(f"pages/{args.page_id}", {"content": fragment})
        print(f"Updated page {page['id']}: {page['link']}")


if __name__ == "__main__":
    main()
