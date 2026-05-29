#!/usr/bin/env python3
"""
download_papers.py — Resolve and download open-access PDFs for the papers
listed in research_papers.csv.

The CSV has no DOIs/URLs, so each paper is resolved to an open-access PDF by
querying free metadata APIs, in order (short-circuiting on first real PDF):

    1. OpenAlex         (api.openalex.org)            -- title -> DOI + ranked OA pdfs
    2. arXiv            (export.arxiv.org)            -- title -> arXiv pdf
    3. Semantic Scholar (api.semanticscholar.org)     -- title -> openAccessPdf
    4. Unpaywall        (api.unpaywall.org)           -- DOI -> OA pdf (needs email)

State is tracked in a download log (logs/download_log.csv) keyed by a stable
slug of the title, so the script is fully resumable: re-running skips papers
already marked "downloaded". Paywalled papers with no OA copy are recorded as
"no_oa_pdf" together with their DOI / landing page so they can be fetched
manually.

PDFs are filed under papers/<Topic Group>/<slug>.pdf (use --flat for one folder).

Usage:
    python scripts/download_papers.py                  # download all pending
    python scripts/download_papers.py --limit 5        # try first 5 pending (test)
    python scripts/download_papers.py --retry errors   # re-attempt failed ones
    python scripts/download_papers.py --retry all      # re-attempt everything not downloaded
    python scripts/download_papers.py --flat           # all PDFs in one folder

Only third-party dependency: requests  (pip install -r scripts/requirements.txt)
"""

import argparse
import csv
import os
import re
import signal
import sys
import time
import xml.etree.ElementTree as ET
from contextlib import contextmanager
from datetime import datetime, timezone
from difflib import SequenceMatcher

try:
    import requests
except ImportError:
    sys.exit("Missing dependency 'requests'. Run: pip install -r scripts/requirements.txt")

# --------------------------------------------------------------------------- #
# Paths (default relative to project root = parent of this script's folder)
# --------------------------------------------------------------------------- #
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(SCRIPT_DIR)
DEFAULT_CSV = os.path.join(ROOT, "research_papers.csv")
DEFAULT_PAPERS = os.path.join(ROOT, "papers")
DEFAULT_LOG = os.path.join(ROOT, "logs", "download_log.csv")
DEFAULT_EMAIL = "voducnhat242006@gmail.com"  # used for OpenAlex polite pool + Unpaywall

USER_AGENT = "ScheduleLearn-ResearchBot/1.0 (mailto:{email})"

LOG_FIELDS = [
    "id", "title", "year", "venue", "topic_group", "status", "source",
    "doi", "pdf_url", "landing_url", "file", "attempts", "last_attempt", "message",
]

# status values: downloaded | no_oa_pdf | not_found | error
MATCH_THRESHOLD = 0.62  # min title similarity to trust a metadata match


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def slugify(text, maxlen=80):
    text = text.lower()
    text = re.sub(r"[^a-z0-9]+", "-", text).strip("-")
    return text[:maxlen].rstrip("-")


def norm(text):
    """Aggressive normalisation for fuzzy title comparison."""
    return re.sub(r"[^a-z0-9]+", " ", text.lower()).strip()


def similar(a, b):
    return SequenceMatcher(None, norm(a), norm(b)).ratio()


def clean_title(title):
    """Drop trailing parenthetical acronyms like '(SAKT)' / '(DKVMN)' that the
    CSV appends but that publishers/arXiv do not use in the real title — they
    hurt both search queries and similarity scoring."""
    t = re.sub(r"\s*\([^)]*\)\s*$", "", title).strip()
    return t or title


# Rank PDF hosts: open repositories first, paywalled publishers last (they
# usually 403 a direct PDF GET anyway).
_GOOD_HOSTS = ("arxiv.org", "aclanthology.org", "papers.nips.cc", "neurips.cc",
               "proceedings.mlr.press", "ojs.aaai.org", "mdpi.com",
               "frontiersin.org", "ncbi.nlm.nih.gov", "openreview.net",
               "educationaldatamining.org", "semanticscholar.org", ".edu/")
_BAD_HOSTS = ("dl.acm.org", "ieeexplore.ieee.org", "link.springer.com",
              "sciencedirect.com", "onlinelibrary.wiley.com")


def host_rank(url):
    u = (url or "").lower()
    if any(g in u for g in _GOOD_HOSTS):
        return 0
    if any(b in u for b in _BAD_HOSTS):
        return 2
    return 1


def dedup_ranked(urls):
    """Unique, order-preserving, OA-hosts-first."""
    seen, out = set(), []
    for u in urls:
        if u and u not in seen:
            seen.add(u)
            out.append(u)
    return sorted(out, key=host_rank)


_LAST_CALL = {}  # host -> monotonic timestamp, for per-host throttling


def throttle(key, min_interval):
    """Sleep so that calls tagged `key` are at least `min_interval`s apart."""
    last = _LAST_CALL.get(key, 0.0)
    wait = min_interval - (time.monotonic() - last)
    if wait > 0:
        time.sleep(wait)
    _LAST_CALL[key] = time.monotonic()


def make_session(email):
    s = requests.Session()
    s.headers.update({"User-Agent": USER_AGENT.format(email=email)})
    return s


class HardTimeout(Exception):
    pass


@contextmanager
def deadline(seconds):
    """Hard wall-clock timeout (SIGALRM). Bounds even DNS/connect hangs that the
    requests `timeout=` does NOT cover. No-op on platforms without SIGALRM."""
    if not hasattr(signal, "SIGALRM"):
        yield
        return

    def _handler(signum, frame):
        raise HardTimeout(f"hard timeout after {seconds:.0f}s")

    old = signal.signal(signal.SIGALRM, _handler)
    signal.setitimer(signal.ITIMER_REAL, max(1.0, seconds))
    try:
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, old)


# --------------------------------------------------------------------------- #
# Metadata resolvers
# --------------------------------------------------------------------------- #
def openalex_lookup(session, title, email, timeout):
    """Return dict(doi, pdf_url, landing_url, matched_title) or None."""
    try:
        with deadline(timeout + 5):
            r = session.get(
                "https://api.openalex.org/works",
                params={"search": title, "per_page": 5, "mailto": email},
                timeout=timeout,
            )
            r.raise_for_status()
            results = r.json().get("results", [])
    except Exception:
        return None

    ct = clean_title(title)
    best, best_score = None, 0.0
    for w in results:
        cand = w.get("display_name") or w.get("title") or ""
        score = max(similar(title, cand), similar(ct, cand))
        if score > best_score:
            best, best_score = w, score
    if not best or best_score < MATCH_THRESHOLD:
        return None

    doi = best.get("doi")
    if doi:
        doi = doi.replace("https://doi.org/", "")

    # Collect every PDF candidate from all location fields. Also derive an
    # arXiv PDF from any landing page pointing at arxiv.org/abs (OpenAlex often
    # lists the abstract page but not the PDF url for preprints).
    candidates, landing_url = [], None
    locs = []
    for key in ("best_oa_location", "primary_location"):
        if best.get(key):
            locs.append(best[key])
    locs.extend(best.get("locations") or [])
    for loc in locs:
        if not loc:
            continue
        if loc.get("pdf_url"):
            candidates.append(loc["pdf_url"])
        lp = loc.get("landing_page_url")
        if lp:
            if not landing_url:
                landing_url = lp
            if "arxiv.org/abs/" in lp:
                candidates.append(lp)  # normalize_pdf_url turns abs -> pdf
    oa = best.get("open_access") or {}
    if oa.get("oa_url"):
        candidates.append(oa["oa_url"])

    return {
        "doi": doi,
        "pdf_urls": dedup_ranked(candidates),
        "landing_url": landing_url,
        "matched_title": best.get("display_name"),
        "score": round(best_score, 3),
    }


def _arxiv_query(session, search_query, timeout):
    """One throttled arXiv API call with 429 backoff. Returns parsed root or None."""
    for attempt in range(3):
        throttle("arxiv", 3.0)  # arXiv rate-limit etiquette
        try:
            with deadline(timeout + 5):
                r = session.get(
                    "http://export.arxiv.org/api/query",
                    params={"search_query": search_query, "max_results": 5},
                    timeout=timeout,
                )
            if r.status_code == 429:
                time.sleep(3 * (attempt + 1))  # back off and retry
                continue
            r.raise_for_status()
        except Exception:
            return None
        try:
            return ET.fromstring(r.text)
        except ET.ParseError:
            return None
    return None


def arxiv_lookup(session, title, timeout):
    """Return a direct arXiv PDF url or None.

    Tries a title phrase search first, then a relaxed all-fields search, and
    confirms each candidate with a similarity check against the cleaned title.
    """
    ns = {"a": "http://www.w3.org/2005/Atom"}
    ct = clean_title(title)
    queries = [f'ti:"{ct}"', f'all:{ct}']  # strict phrase, then relaxed
    for q in queries:
        root = _arxiv_query(session, q, timeout)
        if root is None:
            continue
        for entry in root.findall("a:entry", ns):
            cand = (entry.findtext("a:title", default="", namespaces=ns) or "").strip()
            if max(similar(title, cand), similar(ct, cand)) < MATCH_THRESHOLD:
                continue
            eid = (entry.findtext("a:id", default="", namespaces=ns) or "").strip()
            m = re.search(r"arxiv\.org/abs/([^\s]+)$", eid)
            if m:
                return f"https://arxiv.org/pdf/{m.group(1)}"
            for link in entry.findall("a:link", ns):
                if link.get("title") == "pdf" and link.get("href"):
                    return link.get("href")
    return None


def semantic_scholar_lookup(session, title, timeout):
    """Return an open-access PDF url via Semantic Scholar, or None.

    Heavily rate-limited without an API key, so it is throttled and best-effort
    (429 -> None). Often finds OA copies (arXiv, author pages) OpenAlex misses.
    """
    ct = clean_title(title)
    throttle("s2", 1.2)
    try:
        with deadline(timeout + 5):
            r = session.get(
                "https://api.semanticscholar.org/graph/v1/paper/search",
                params={"query": ct, "limit": 3,
                        "fields": "title,openAccessPdf,externalIds"},
                timeout=timeout,
            )
        if r.status_code != 200:
            return None
        data = r.json().get("data") or []
    except Exception:
        return None

    for p in data:
        cand = p.get("title") or ""
        if max(similar(title, cand), similar(ct, cand)) < MATCH_THRESHOLD:
            continue
        oa = (p.get("openAccessPdf") or {}).get("url")
        if oa:
            return oa
        arx = (p.get("externalIds") or {}).get("ArXiv")
        if arx:
            return f"https://arxiv.org/pdf/{arx}"
    return None


def unpaywall_lookup(session, doi, email, timeout):
    """Return an OA PDF url via Unpaywall, or None."""
    if not doi:
        return None
    try:
        with deadline(timeout + 5):
            r = session.get(
                f"https://api.unpaywall.org/v2/{doi}",
                params={"email": email},
                timeout=timeout,
            )
            if r.status_code != 200:
                return None
            data = r.json()
    except Exception:
        return None
    loc = data.get("best_oa_location") or {}
    return loc.get("url_for_pdf") or loc.get("url")


# --------------------------------------------------------------------------- #
# Download
# --------------------------------------------------------------------------- #
def normalize_pdf_url(url):
    if not url:
        return url
    # arXiv abs page -> pdf
    url = re.sub(r"arxiv\.org/abs/", "arxiv.org/pdf/", url)
    return url


RETRYABLE = {429, 500, 502, 503, 504}  # transient; OA hosts (e.g. AAAI OJS) flap


def download_pdf(session, url, dest, timeout, retries=2):
    """Download url to dest if it is a real PDF. Return (ok, message).

    Retries transient HTTP errors (429/5xx) with backoff so flaky-but-open
    hosts like ojs.aaai.org succeed on a later attempt.
    """
    url = normalize_pdf_url(url)
    r = None
    for attempt in range(retries + 1):
        try:
            with deadline(timeout + 5):
                r = session.get(url, timeout=timeout, allow_redirects=True)
            if r.status_code in RETRYABLE and attempt < retries:
                time.sleep(2 * (attempt + 1))
                continue
            r.raise_for_status()
            break
        except Exception as e:
            if attempt < retries and isinstance(e, (requests.Timeout, HardTimeout)):
                time.sleep(2 * (attempt + 1))
                continue
            return False, f"fetch failed: {e}"

    content = r.content
    # Accept a %PDF header at (or very near) the start; reject HTML error pages.
    if b"%PDF-" not in content[:1024]:
        ctype = r.headers.get("Content-Type", "")
        return False, f"not a pdf (content-type={ctype}, {len(content)} bytes)"

    os.makedirs(os.path.dirname(dest), exist_ok=True)
    with open(dest, "wb") as f:
        f.write(content)
    return True, f"{len(content)} bytes"


# --------------------------------------------------------------------------- #
# Log persistence
# --------------------------------------------------------------------------- #
def load_log(path):
    log = {}
    if os.path.exists(path):
        with open(path, newline="", encoding="utf-8") as f:
            for row in csv.DictReader(f):
                log[row["id"]] = row
    return log


def save_log(path, log):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=LOG_FIELDS)
        w.writeheader()
        for row in log.values():
            w.writerow({k: row.get(k, "") for k in LOG_FIELDS})
    os.replace(tmp, path)  # atomic


# --------------------------------------------------------------------------- #
# Main
# --------------------------------------------------------------------------- #
def load_papers(csv_path):
    papers = []
    with open(csv_path, newline="", encoding="utf-8") as f:
        for i, row in enumerate(csv.DictReader(f), start=1):
            title = (row.get("Title") or "").strip()
            if not title:
                continue
            papers.append({
                "id": f"{i:03d}-{slugify(title)}",
                "title": title,
                "year": (row.get("Year") or "").strip(),
                "venue": (row.get("Venue") or "").strip(),
                "topic_group": (row.get("Topic Group") or "").strip(),
            })
    return papers


def should_process(entry, retry):
    if entry is None:
        return True
    status = entry.get("status", "")
    if status == "downloaded":
        return False
    if retry == "all":
        return True
    if retry == "errors":
        return status in ("error", "not_found", "no_oa_pdf")
    return False  # retry == none: only process papers never attempted (no entry)


def resolve_and_download(session, paper, args):
    """Try to resolve + download a single paper. Return a log row dict.

    Sources are tried in order (OpenAlex -> arXiv -> Semantic Scholar ->
    Unpaywall) and we short-circuit on the first source that yields a real
    PDF, so slow fallbacks are only hit when the earlier ones came up empty.
    """
    title = paper["title"]
    base = {
        "id": paper["id"], "title": title, "year": paper["year"],
        "venue": paper["venue"], "topic_group": paper["topic_group"],
        "doi": "", "pdf_url": "", "landing_url": "", "file": "",
        "last_attempt": now_iso(),
    }

    folder = args.papers_dir if args.flat else os.path.join(
        args.papers_dir, slugify(paper["topic_group"] or "_unsorted"))
    dest = os.path.join(folder, paper["id"] + ".pdf")

    def try_download(source, url):
        ok, msg = download_pdf(session, url, dest, args.timeout)
        if ok:
            base.update(status="downloaded", source=source, pdf_url=url,
                        file=os.path.relpath(dest, ROOT), message=msg)
        return ok, msg

    last_msg = "no OA pdf located"
    found_meta = False

    def note(url):  # remember the first candidate url for the log
        if url and not base["pdf_url"]:
            base["pdf_url"] = url

    # 1. OpenAlex (title -> DOI + ranked OA pdf candidates).
    meta = openalex_lookup(session, title, args.email, args.timeout)
    doi = None
    if meta:
        found_meta = True
        doi = meta.get("doi")
        base["doi"] = doi or ""
        base["landing_url"] = meta.get("landing_url") or ""
        for url in meta.get("pdf_urls", []):
            note(url)
            ok, msg = try_download("openalex", url)
            if ok:
                return base
            last_msg = f"openalex: {msg}"

    # 2. arXiv title search.
    arxiv_url = arxiv_lookup(session, title, args.timeout)
    if arxiv_url:
        found_meta = True
        note(arxiv_url)
        ok, msg = try_download("arxiv", arxiv_url)
        if ok:
            return base
        last_msg = f"arxiv: {msg}"

    # 3. Semantic Scholar (often has OA copies OpenAlex misses).
    if not args.no_semantic_scholar:
        s2_url = semantic_scholar_lookup(session, title, args.timeout)
        if s2_url:
            found_meta = True
            note(s2_url)
            ok, msg = try_download("semantic_scholar", s2_url)
            if ok:
                return base
            last_msg = f"semantic_scholar: {msg}"

    # 4. Unpaywall by DOI (last resort).
    up_url = unpaywall_lookup(session, doi, args.email, args.timeout)
    if up_url:
        note(up_url)
        ok, msg = try_download("unpaywall", up_url)
        if ok:
            return base
        last_msg = f"unpaywall: {msg}"

    if not found_meta:
        base.update(status="not_found", source="",
                    message="no metadata match in OpenAlex/arXiv/S2")
    else:
        base.update(status="no_oa_pdf", source="", message=last_msg)
    return base


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--csv", default=DEFAULT_CSV)
    ap.add_argument("--papers-dir", default=DEFAULT_PAPERS)
    ap.add_argument("--log", default=DEFAULT_LOG)
    ap.add_argument("--email", default=DEFAULT_EMAIL,
                    help="contact email for OpenAlex polite pool + Unpaywall")
    ap.add_argument("--delay", type=float, default=1.0,
                    help="seconds to sleep between papers (be polite to APIs)")
    ap.add_argument("--timeout", type=float, default=30.0)
    ap.add_argument("--limit", type=int, default=0,
                    help="process at most N pending papers (0 = no limit)")
    ap.add_argument("--retry", choices=["none", "errors", "all"], default="none",
                    help="none: only untried papers; errors: re-try failed; all: re-try everything not downloaded")
    ap.add_argument("--flat", action="store_true",
                    help="put all PDFs in one folder instead of per-topic subfolders")
    ap.add_argument("--no-semantic-scholar", action="store_true",
                    help="skip the Semantic Scholar fallback resolver")
    args = ap.parse_args()

    papers = load_papers(args.csv)
    log = load_log(args.log)
    session = make_session(args.email)

    todo = [p for p in papers if should_process(log.get(p["id"]), args.retry)]
    if args.limit > 0:
        todo = todo[:args.limit]

    print(f"{len(papers)} papers in CSV | {len(log)} logged | {len(todo)} to process "
          f"(retry={args.retry})\n")

    counts = {}
    for n, paper in enumerate(todo, start=1):
        print(f"[{n}/{len(todo)}] {paper['title'][:70]}")
        prev = log.get(paper["id"]) or {}
        try:
            prev_attempts = int(prev.get("attempts") or 0)
        except ValueError:
            prev_attempts = 0
        row = resolve_and_download(session, paper, args)
        row["attempts"] = prev_attempts + 1
        log[paper["id"]] = row
        counts[row["status"]] = counts.get(row["status"], 0) + 1
        flag = {"downloaded": "OK ", "no_oa_pdf": "PAY", "not_found": "??? ",
                "error": "ERR"}.get(row["status"], "   ")
        print(f"      -> {flag} {row['status']}  {row.get('source','')}  {row['message']}")
        save_log(args.log, log)  # persist after every paper (resumable)
        if n < len(todo):
            time.sleep(args.delay)

    # final summary across the whole log
    print("\n=== run summary ===")
    for k in sorted(counts):
        print(f"  {counts[k]:>3}  {k}")
    overall = {}
    for r in log.values():
        overall[r["status"]] = overall.get(r["status"], 0) + 1
    print("=== overall log ===")
    for k in sorted(overall):
        print(f"  {overall[k]:>3}  {k}")
    print(f"\nLog: {args.log}")
    print(f"PDFs: {args.papers_dir}")


if __name__ == "__main__":
    main()
