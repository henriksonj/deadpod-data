#!/usr/bin/env python3
"""
deadpod_sheet_update.py - append new Deadpod posts to the Deadpod spreadsheet.

Replaces deadpod_scraper_v3 for weekly upkeep. It:
  * reads recent posts from the Blogger JSON feed (no HTML page parsing),
  * skips posts already in the sheet (matched by blog URL or "Deadpod for" date),
  * parses artist / venue / show date from the standard setlist header block
        Grateful Dead
        Long Beach Arena
        Long Beach, CA
        11/13/1987 - Friday
  * takes the MP3 link from the Libsyn RSS feed (old blog links were moved),
  * measures the real MP3 length with mutagen via ranged requests (exact, fast),
  * sets "n of m" automatically when consecutive episodes share a show,
  * inserts new rows in podcast-date order and renumbers "n of m" only for
    runs that include a new row; other existing rows are left alone.

Usage:
  python3 deadpod_sheet_update.py Deadpod-scraped-GOOD.xlsx            # dry run
  python3 deadpod_sheet_update.py Deadpod-scraped-GOOD.xlsx --write    # save (makes .bak first)
Options: --posts N (how many recent posts to check, default 15)

Needs: openpyxl, mutagen   (pip install openpyxl mutagen)
"""
import argparse, datetime as dt, html, json, re, shutil, sys, tempfile, urllib.request

import openpyxl
from mutagen.mp3 import MP3

FEED = "https://deadshow.blogspot.com/feeds/posts/default?alt=json&max-results={n}"
UA = {"User-Agent": "deadpod-sheet-update/1.0"}
DATE_LINE = re.compile(r"^(\d{1,2})/(\d{1,2})/(\d{2,4})\b")
MP3_RE = re.compile(r"https?://[^\s\"'<>]+?\.mp3", re.I)


def get(url):
    return urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=120)


def post_text(content_html):
    c = re.sub(r"<br\s*/?>|</p>|</div>|</li>|</h\d>", "\n", content_html, flags=re.I)
    c = html.unescape(re.sub(r"<[^>]+>", "", c))
    return "\n".join(x.strip() for x in c.splitlines() if x.strip())


def parse_header(lines):
    """Return (artist, venue, show_date) from the 4-line setlist header."""
    for i, ln in enumerate(lines):
        m = DATE_LINE.match(ln)
        if m and i >= 3 and not ln.lower().startswith("http"):
            mo, d, y = map(int, m.groups())
            if y < 100:
                y += 1900
            if 1960 <= y <= 2030:
                return lines[i - 3], lines[i - 2], dt.date(y, mo, d)
    return None, None, None


def _range(url, a, b):
    req = urllib.request.Request(url, headers=dict(UA, Range="bytes=%d-%d" % (a, b)))
    with urllib.request.urlopen(req, timeout=120) as r:
        return r.read(), r.headers.get("Content-Range")


def mp3_length(url, extra=512 * 1024):
    """Exact MP3 length without downloading the whole file: fetch the ID3 tag
    plus the first 512 KB (Xing/VBR header), pad the temp file to the real
    size, and let mutagen read it. Gives the same result as a full download."""
    data, cr = _range(url, 0, extra - 1)
    total = int(cr.split("/")[-1]) if cr else len(data)
    if data[:3] == b"ID3":
        s = data[6:10]
        need = 10 + ((s[0] << 21) | (s[1] << 14) | (s[2] << 7) | s[3]) + extra
        if need > len(data):
            more, _ = _range(url, len(data), need - 1)
            data += more
    with tempfile.NamedTemporaryFile(suffix=".mp3") as f:
        f.write(data)
        f.truncate(total)
        f.flush()
        secs = round(MP3(f.name).info.length)
    return "%02d:%02d:%02d" % (secs // 3600, secs % 3600 // 60, secs % 60)


LIBSYN_RSS = "https://deadshow.libsyn.com/rss"


def libsyn_files():
    """{'deadpod120426.mp3': 'https://traffic.libsyn.com/deadshow/deadpod120426.mp3', ...}
    Libsyn is the authoritative MP3 host; old blog links were moved."""
    import xml.etree.ElementTree as ET
    with get(LIBSYN_RSS) as r:
        root = ET.fromstring(r.read())
    out = {}
    for enc in root.iter("enclosure"):
        f = enc.get("url", "").split("?")[0].rsplit("/", 1)[-1]
        if f:
            out[f.lower()] = "https://traffic.libsyn.com/deadshow/" + f
    return out


def canonical_mp3(link, files):
    f = link.split("?")[0].rsplit("/", 1)[-1].lower()
    return files.get(f, link.replace("http://", "https://"))


BANDS = [
    (r"legion of mary", "Garcia, Jerry (LoM)"),
    (r"reconstruction", "Garcia, Jerry (Reconstruction)"),
    (r"howard wales", "Garcia, Jerry & Howard Wales"),
    (r"merle? saunders|garcia ?& ?saunders", "Garcia, Jerry & Merl Saunders"),
    (r"john kahn", "Garcia, Jerry & John Kahn"),
    (r"grisman", "Garcia, Jerry & David Grisman"),
    (r"jerry garcia acoustic band", "Garcia, Jerry (Acoustic Band)"),
    (r"jerry garcia band|\bjgb\b", "Garcia, Jerry (JGB)"),
    (r"furthur", "Furthur"), (r"ratdog", "Ratdog"),
    (r"dead (&|and) company", "Dead & Co."), (r"phil lesh", "Phil Lesh & Friends"),
]


def band_name(artist_line):
    t = (artist_line or "").lower()
    for pat, name in BANDS:
        if re.search(pat, t):
            return name
    return "Grateful Dead" if "grateful" in t or not t.strip() else artist_line.strip()


def date_key(label):
    """'Deadpod for 20261204' / 'DeadPod for 02/13/26' -> '20261204'."""
    t = str(label or "")
    m = re.search(r"(\d{8})", t)
    if m:
        return m.group(1)
    m = re.search(r"(\d{1,2})/(\d{1,2})/(\d{2,4})", t)
    if m:
        mo, d, y = map(int, m.groups())
        return "%04d%02d%02d" % (y + 2000 if y < 100 else y, mo, d)
    return None


def podcast_date(mp3_url, published):
    m = re.search(r"deadpod(\d{2})(\d{2})(\d{2})", mp3_url)
    if m:
        mo, d, y = map(int, m.groups())
        try:
            return dt.date(2000 + y, mo, d)
        except ValueError:
            pass
    return published


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("xlsx")
    ap.add_argument("--write", action="store_true")
    ap.add_argument("--posts", type=int, default=15)
    a = ap.parse_args()
    files = libsyn_files()

    wb = openpyxl.load_workbook(a.xlsx)
    ws = wb.active
    have_urls = {str(c.value).strip() for c in ws["L"] if c.value}
    have_keys = {str(c.value).strip() for c in ws["A"] if c.value}

    feed = json.load(get(FEED.format(n=a.posts)))
    new = []
    for e in feed["feed"].get("entry", []):
        url = next(l["href"] for l in e["link"] if l["rel"] == "alternate")
        text = post_text(e["content"]["$t"])
        mp3s = MP3_RE.findall(text)
        if not mp3s:
            print("skip (no mp3):", e["title"]["$t"])
            continue
        mp3 = canonical_mp3(mp3s[0], files)
        pub = dt.date.fromisoformat(e["published"]["$t"][:10])
        pd = podcast_date(mp3, pub)
        key = "Deadpod for " + pd.strftime("%Y%m%d")
        if url in have_urls or key in have_keys:
            continue
        artist, venue, sd = parse_header(text.splitlines())
        artist = band_name(artist)
        if not sd:
            print("WARNING: could not find setlist header in", url, "- add this row by hand")
            continue
        new.append(dict(key=key, pd=pd, url=url, text=text, mp3=mp3,
                        artist=artist, venue=venue, sd=sd))

    if not new:
        print("Spreadsheet is up to date.")
        return

    rows = [list(r) for r in ws.iter_rows(min_row=2, max_col=13, values_only=True)]
    added = set()
    for r in sorted(new, key=lambda r: r["pd"]):
        print("measuring", r["mp3"], "...", flush=True)
        r["length"] = mp3_length(r["mp3"])
        vd = "%s %s" % (r["venue"], r["sd"].strftime("%Y%m%d"))
        pd = r["pd"]
        newrow = [
            r["key"], r["artist"], vd, r["length"], "1 of 1", r["sd"].year,
            "%d/%d/%s, 12:00 AM" % (pd.month, pd.day, pd.strftime("%y")),
            r["mp3"], None, pd.strftime("%m/%d/%y"), r["text"], r["url"], "INDIVIDUAL",
        ]
        # insert after the last row (searching from the bottom) that is older;
        # existing rows are never re-sorted
        k = date_key(newrow[0])
        pos = len(rows)
        while pos > 0 and (date_key(rows[pos - 1][0]) or "") > k:
            pos -= 1
        rows.insert(pos, newrow)
        added.add(r["key"])

    # "n of m": number consecutive episodes of the same show, but only touch
    # runs that include a newly added row
    i = 0
    while i < len(rows):
        j = i
        while j + 1 < len(rows) and rows[j + 1][2] == rows[i][2]:
            j += 1
        if any(rows[k][0] in added for k in range(i, j + 1)):
            tot = j - i + 1
            for k in range(i, j + 1):
                rows[k][4] = "%d of %d" % (k - i + 1, tot)
        i = j + 1

    for ri, vals in enumerate(rows, start=2):
        for ci, v in enumerate(vals, start=1):
            ws.cell(ri, ci).value = v
    for r in rows:
        if r[0] in added:
            print("ADD:", r[0], "|", r[1], "|", r[2], "|", r[3], "|", r[4])

    if a.write:
        bak = a.xlsx + ".bak"
        shutil.copy2(a.xlsx, bak)
        wb.save(a.xlsx)
        print("Saved %s (backup: %s)" % (a.xlsx, bak))
    else:
        print("Dry run only - rerun with --write to save.")


if __name__ == "__main__":
    sys.exit(main())
