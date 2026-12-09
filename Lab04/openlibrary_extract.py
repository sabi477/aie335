"""Lab 04 - batch ingestion from a REST API (Open Library) into the raw zone."""
import argparse                                 # --subject, --max-authors (Exercise E4)
import csv                                      # writes the manifest
import json                                     # writes the answer as JSON
import time                                     # pauses between requests
from datetime import date, datetime, timezone   # today's date and the extraction time
from pathlib import Path                        # file paths that work on every system

import requests                                 # HTTP requests

BASE_URL = "https://openlibrary.org"
SUBJECT = "programming"
SUBJECT_URL = f"{BASE_URL}/subjects/{SUBJECT}.json?published_in=2022-2026"
HEADERS = {"User-Agent": "AIE335-Lab04 (Akdeniz University course lab)"}
PAUSE = 1.0              # seconds before each request: Open Library asks for at most one per second
MAX_AUTHORS = 25         # in class: the first 25 authors; at home: None, for all of them
RAW = Path(__file__).parent / "raw"             # this lab's raw zone
REQUESTS = [0]           # how many requests were sent (E1)


def fetch(url: str, params: dict | None = None, attempts: int = 4) -> dict:
    """One polite GET, parsed from JSON. Retries timeouts, 429 and 5xx - never a 404."""
    for attempt in range(attempts):
        time.sleep(PAUSE)                       # be polite: one request per second
        try:
            REQUESTS[0] += 1
            r = requests.get(url, params=params, headers=HEADERS, timeout=30)
        except (requests.Timeout, requests.ConnectionError) as err:
            problem = type(err).__name__        # the network failed: worth another try
        else:
            if r.status_code == 429 or r.status_code >= 500:
                problem = f"status {r.status_code}"     # busy or broken server: try again
            else:
                r.raise_for_status()            # any other error (a 404): stop, retrying won't help
                return r.json()
        wait = 2 ** attempt                     # back-off: 1, 2, 4, 8 seconds
        print(f"  {problem} - retrying in {wait} s")
        time.sleep(wait)
    raise RuntimeError(f"gave up after {attempts} attempts: {url}")


def get_paginated_works_by_subject(url: str, offset: int = 0, limit: int = 50) -> list:
    """All the works of a subject, page by page (Exercise 2, with fetch)."""
    works = []
    while True:
        page = fetch(url, {"offset": offset, "limit": limit})
        works.extend(page["works"])
        offset += limit
        if offset >= page["work_count"]:        # no page left
            return works

def get_authors(author_key: str, offset: int = 0, limit: int = 50) -> dict:
    """One author: the details, and all the works, page by page.  - Exercise 3"""
    details_url = BASE_URL + author_key + ".json"          # e.g. https://openlibrary.org/authors/OL1A.json
    works_url = BASE_URL + author_key + "/works.json"      # e.g. https://openlibrary.org/authors/OL1A/works.json

    details = fetch(details_url)                # fetch the details
    works = []
    while True:
        page = fetch(works_url, {"offset": offset, "limit": limit})   # fetch one page of works
        works.extend(page["entries"])           # add its entries
        offset = offset + limit                 # move on by one page
        if offset >= page["size"]:              # size: the author's total number of works
            return {"details": details, "works": works}


def land(name: str, data, source: str) -> Path:
    """Write one answer, untouched, into raw/openlibrary/<today>/, with a line in the manifest."""
    folder = RAW / "openlibrary" / date.today().isoformat()
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / name
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=2, ensure_ascii=False))
    tmp.rename(path)                            # all or nothing: never half a file (Lab 02)
    with open(RAW / "_manifest.csv", "a", newline="") as f:
        csv.writer(f).writerow([datetime.now(timezone.utc).isoformat(timespec="seconds"),
                                source, path.relative_to(RAW).as_posix(), len(data)])
    return path


def main():
    global SUBJECT, SUBJECT_URL, MAX_AUTHORS     # E4: the command line may change them
    parser = argparse.ArgumentParser(description="Open Library subject -> raw zone")
    parser.add_argument("--subject", default=SUBJECT, help="e.g. programming, databases")
    parser.add_argument("--max-authors", type=int, default=MAX_AUTHORS,
                        help="only the first N authors; 0 = all of them")
    args = parser.parse_args()
    SUBJECT = args.subject
    SUBJECT_URL = f"{BASE_URL}/subjects/{SUBJECT}.json?published_in=2022-2026"
    MAX_AUTHORS = args.max_authors or None

    started, requests_before = time.time(), REQUESTS[0]
    works = get_paginated_works_by_subject(SUBJECT_URL)
    print(len(works), "works in", SUBJECT)
    land(f"works_{SUBJECT}.json", works, SUBJECT_URL)

    author_keys = sorted({a["key"] for w in works for a in w.get("authors", [])})  # each author once
    print(len(author_keys), "different authors")
    if MAX_AUTHORS:
        author_keys = author_keys[:MAX_AUTHORS]

    author_items = {}
    for i, author_key in enumerate(author_keys, start=1):
        # Exercise 4: get this author's details and works, store them under the key
        author_items[author_key] = get_authors(author_key)
        item = author_items[author_key]
        print(f"{i:>3}/{len(author_keys)} {author_key}: {item['details'].get('name')}"
              f" - {len(item['works'])} works")

    path = land(f"authors_{SUBJECT}.json" if SUBJECT != "programming" else "authors.json",
                author_items, f"{BASE_URL}/authors")
    print(f"{len(author_items)} authors -> {path.relative_to(RAW.parent)}")
    print(f"{REQUESTS[0] - requests_before} requests in {time.time() - started:.0f} s")


if __name__ == "__main__":
    main()
