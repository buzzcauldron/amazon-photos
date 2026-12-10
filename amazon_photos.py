#!/usr/bin/env python3
"""amazon_photos.py — list, compare, download and file photos/videos from Amazon Photos.

Find what is in your Amazon Photos account but not on your own disks, download
just that (checksum-verified), and file it into a dated folder library. Works
for any file type, any Amazon folder, any local library.

Steps (each one is optional; they pass TSV files to each other):

  list     what is in Amazon Photos     -> listing.tsv
  missing  which of those you don't have -> missing.tsv   (by md5, not by name)
  fetch    download a listing             -> files in DEST (md5-verified)
  import   file downloads into a library  -> LIB/<year>/<MM Month>/<name>

Typical run:

  amazon_photos.py list -o listing.tsv --folder "/Backup/Photos" --ext tif,tiff,jpg
  amazon_photos.py missing listing.tsv --library ~/Pictures -o missing.tsv
  amazon_photos.py fetch missing.tsv ~/amazon_in --workers 4
  amazon_photos.py import ~/amazon_in --library ~/Pictures --listing missing.tsv       # dry run
  amazon_photos.py import ~/amazon_in --library ~/Pictures --listing missing.tsv --go

Library layout: --layout "{year}/{mm} {month}" (default) gives 2019/09 September/.
Older years can go in one folder: --old-dir "2018 and before" --old-before 2019
gives 2018 and before/2012/05 May/ (used automatically if that folder exists).

Filters (list/missing/import): --ext (comma list), --kind photo|video|raw|all,
--since/--until YYYY-MM-DD, --min-size/--max-size (MB).

Auth (list/fetch): a cookies JSON exported from a logged-in amazon.<tld> browser
session (needs session-id plus the at-main/ubid-main cookies), default
~/.amazon_cookies.json; --domain for non-US accounts (e.g. amazon.co.uk).

Safety: nothing local is ever overwritten or deleted. A different file that
already has the target name is saved as "<name> (amazon).ext", "(amazon 2)", ...
Files whose md5 already exists anywhere in the library are skipped. Downloads go
to a temp file and are renamed into place only after the md5 matches. A
download error stops all workers (Amazon throttles by blocking the session).

Library hashes are cached in ~/.cache/amazon_photos/hashes.sqlite (by path,
size and mtime), so re-runs only hash new or changed files.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import re
import shutil
import sqlite3
import sys
import threading
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path

KINDS = {
    "photo": {"jpg", "jpeg", "png", "heic", "heif", "tif", "tiff", "gif", "bmp", "webp"},
    "raw": {"cr2", "cr3", "nef", "arw", "dng", "orf", "rw2", "raf", "srw", "pef"},
    "video": {"mp4", "mov", "m4v", "avi", "mkv", "3gp", "mts", "m2ts", "wmv", "mpg", "mpeg"},
}
KINDS["all"] = set().union(*KINDS.values())
SIDECARS = {"xmp", "aae"}  # kept next to their image when importing

FIELDS = ["id", "name", "md5", "size", "date", "folder", "content_type"]
MONTHS = ["January", "February", "March", "April", "May", "June", "July",
          "August", "September", "October", "November", "December"]
UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 "
      "(KHTML, like Gecko) Version/17 Safari/605.1.15")
HASH_DB = Path(os.environ.get("XDG_CACHE_HOME") or Path.home() / ".cache") / "amazon_photos" / "hashes.sqlite"


# ---------------------------------------------------------------------------
# shared helpers
# ---------------------------------------------------------------------------

def md5_file(p: Path, buf: int = 8 << 20) -> str:
    h = hashlib.md5()
    with open(p, "rb") as f:
        while b := f.read(buf):
            h.update(b)
    return h.hexdigest()


def ext_of(name: str) -> str:
    return Path(name).suffix.lower().lstrip(".")


class Filter:
    """--ext / --kind / --since / --until / --min-size / --max-size."""

    def __init__(self, a: argparse.Namespace):
        exts = set()
        if getattr(a, "ext", None):
            exts |= {e.strip().lower().lstrip(".") for e in a.ext.split(",") if e.strip()}
        kind = getattr(a, "kind", None)
        if kind:
            exts |= KINDS[kind]
        self.exts = exts or KINDS["all"]
        self.since = _parse_day(getattr(a, "since", None))
        self.until = _parse_day(getattr(a, "until", None))
        self.min_b = (getattr(a, "min_size", None) or 0) * 1e6
        self.max_b = (getattr(a, "max_size", None) or 0) * 1e6

    def ok(self, name: str, size: int | None = None, date: str | None = None) -> bool:
        if ext_of(name) not in self.exts:
            return False
        if size is not None and (size < self.min_b or (self.max_b and size > self.max_b)):
            return False
        if date and (self.since or self.until):
            d = date[:10]
            if (self.since and d < self.since) or (self.until and d > self.until):
                return False
        return True


def _parse_day(s: str | None) -> str | None:
    if not s:
        return None
    return datetime.strptime(s, "%Y-%m-%d").strftime("%Y-%m-%d")


def read_listing(path: str | Path) -> list[dict]:
    """Our TSV (with header) or the legacy headerless 'id<TAB>name<TAB>md5' lists."""
    with open(path, newline="", encoding="utf-8") as f:
        first = f.readline()
        f.seek(0)
        if first.split("\t")[0].strip() in ("id", "md5"):
            return [dict(r) for r in csv.DictReader(f, delimiter="\t")]
        rows = []
        for line in f:
            parts = line.rstrip("\n").split("\t")
            if len(parts) >= 2 and parts[0]:
                rows.append({"id": parts[0], "name": parts[1], "md5": parts[2] if len(parts) > 2 else ""})
        return rows


def write_listing(rows: list[dict], path: str | Path) -> None:
    keys = FIELDS + sorted({k for r in rows for k in r} - set(FIELDS))
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, keys, delimiter="\t", extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)


# ---------------------------------------------------------------------------
# Amazon Drive API (the endpoints the Amazon Photos web app uses)
# ---------------------------------------------------------------------------

class Amazon:
    def __init__(self, cookies: str, domain: str, workers: int = 4):
        import httpx  # only needed for list/fetch

        ck = json.load(open(Path(cookies).expanduser()))
        if isinstance(ck, list):  # browser-extension export: [{name, value, ...}]
            ck = {c["name"]: c["value"] for c in ck}
        sid = ck.get("session-id")
        if not sid:
            sys.exit(f"{cookies}: no session-id cookie (export cookies from a logged-in {domain} tab)")
        self.base = f"https://www.{domain}/drive/v1"
        self.c = httpx.Client(
            cookies=ck, headers={"x-amzn-sessionid": sid, "user-agent": UA},
            follow_redirects=True, timeout=120,
            limits=httpx.Limits(max_connections=workers + 2),
        )
        r = self.get("/nodes", filters="isRoot:true")
        self.root = r["data"][0]
        self.owner = self.root["ownerId"]

    def get(self, path: str, **params) -> dict:
        params = {"asset": "ALL", "tempLink": "false", "resourceVersion": "V2", "ContentType": "JSON", **params}
        r = self.c.get(self.base + path, params=params)
        if r.status_code != 200:
            sys.exit(f"Amazon HTTP {r.status_code} on {path} (cookies expired or throttled?)")
        return r.json()

    def children(self, node_id: str, kind: str | None = None):
        token = ""
        while True:
            q = {"limit": "200"}
            if kind:
                q["filters"] = f"kind:{kind}"
            if token:
                q["startToken"] = token
            d = self.get(f"/nodes/{node_id}/children", **q)
            yield from d.get("data") or []
            token = d.get("nextToken") or ""
            if not token:
                return

    def resolve(self, folder: str) -> dict:
        node = self.root
        for part in [p for p in folder.strip("/").split("/") if p]:
            nxt = next((n for n in self.children(node["id"], "FOLDER") if n.get("name") == part), None)
            if not nxt:
                sys.exit(f"Amazon folder not found: {folder} (stopped at {part!r})")
            node = nxt
        return node

    def walk(self, node: dict, path: str, recursive: bool = True):
        for n in self.children(node["id"]):
            kind = n.get("kind")
            if kind == "FOLDER" and recursive:
                yield from self.walk(n, f"{path}/{n.get('name', '')}", recursive)
            elif kind == "FILE":
                yield n, path

    def download_stream(self, node_id: str):
        return self.c.stream("GET", f"{self.base}/nodes/{node_id}/contentRedirection",
                             params={"querySuffix": "?download=true", "ownerId": self.owner})


def node_row(n: dict, folder: str) -> dict:
    cp = n.get("contentProperties") or {}
    date = cp.get("contentDate") or n.get("createdDate") or ""
    return {
        "id": n["id"], "name": n.get("name", ""), "md5": cp.get("md5", ""),
        "size": str(cp.get("size", "")), "date": date[:19], "folder": folder or "/",
        "content_type": cp.get("contentType", ""),
    }


# ---------------------------------------------------------------------------
# library hash index
# ---------------------------------------------------------------------------

class HashIndex:
    def __init__(self, db: Path = HASH_DB):
        db.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(db)
        self.db.execute("create table if not exists h (path text primary key, size int, mtime real, md5 text)")

    def md5(self, p: Path) -> str:
        st = p.stat()
        row = self.db.execute("select size, mtime, md5 from h where path=?", (str(p),)).fetchone()
        if row and row[0] == st.st_size and abs(row[1] - st.st_mtime) < 1e-3:
            return row[2]
        h = md5_file(p)
        self.db.execute("insert or replace into h values (?,?,?,?)", (str(p), st.st_size, st.st_mtime, h))
        return h

    def scan(self, roots: list[Path], flt: Filter | None = None, quiet: bool = False) -> dict[str, Path]:
        files = [p for r in roots for p in r.rglob("*")
                 if p.is_file() and (flt is None or ext_of(p.name) in flt.exts)]
        out: dict[str, Path] = {}
        t0 = time.time()
        for i, p in enumerate(files, 1):
            try:
                out.setdefault(self.md5(p), p)
            except OSError as e:
                print(f"  skip unreadable {p}: {e}", file=sys.stderr)
            if not quiet and (i % 500 == 0 or i == len(files)):
                print(f"  hashed {i}/{len(files)} ({time.time() - t0:.0f}s)", flush=True)
                self.db.commit()
        self.db.commit()
        return out


# ---------------------------------------------------------------------------
# dates and destinations
# ---------------------------------------------------------------------------

_NAME_DATE = re.compile(r"(?<!\d)(19[5-9]\d|20[0-4]\d)[-_.]?(0[1-9]|1[0-2])[-_.]?(0[1-9]|[12]\d|3[01])(?!\d)")


def exif_date(p: Path) -> datetime | None:
    try:
        from PIL import Image
    except ImportError:
        return None
    try:
        with Image.open(p) as im:
            ex = im.getexif()
            raw = ex.get_ifd(0x8769).get(36867) or ex.get(306)  # DateTimeOriginal, DateTime
        if raw:
            return datetime.strptime(str(raw).strip()[:19], "%Y:%m:%d %H:%M:%S")
    except Exception:  # noqa: BLE001 - unreadable/unsupported image: fall through
        return None
    return None


def best_date(p: Path, listing_row: dict | None) -> tuple[datetime, str]:
    """EXIF capture date > Amazon's date > date in the file name > file mtime."""
    d = exif_date(p)
    if d:
        return d, "exif"
    if listing_row and listing_row.get("date"):
        try:
            return datetime.fromisoformat(listing_row["date"][:19]), "amazon"
        except ValueError:
            pass
    m = _NAME_DATE.search(p.name)
    if m:
        return datetime(int(m[1]), int(m[2]), int(m[3])), "name"
    return datetime.fromtimestamp(p.stat().st_mtime), "mtime"


def dest_dir(lib: Path, d: datetime, layout: str, old_before: int | None, old_dir: str) -> Path:
    sub = layout.format(year=d.year, mm=f"{d.month:02d}", month=MONTHS[d.month - 1], dd=f"{d.day:02d}")
    if old_before and d.year < old_before and old_dir:
        return lib / old_dir / sub
    return lib / sub


def free_target(d: Path, name: str, h: str, idx: HashIndex, tag: str) -> Path | None:
    """Target path that doesn't clobber anything; None if this exact file is already there."""
    stem, suf = Path(name).stem, Path(name).suffix
    for n in range(1, 1000):
        cand = d / (name if n == 1 else f"{stem} ({tag}{'' if n == 2 else f' {n - 1}'}){suf}")
        if not cand.exists():
            return cand
        if idx.md5(cand) == h:
            return None
    raise RuntimeError(f"too many name collisions for {name} in {d}")


# ---------------------------------------------------------------------------
# commands
# ---------------------------------------------------------------------------

def cmd_list(a):
    flt = Filter(a)
    az = Amazon(a.cookies, a.domain)
    start = az.resolve(a.folder) if a.folder else az.root
    rows, seen = [], 0
    for n, folder in az.walk(start, "/" + a.folder.strip("/") if a.folder else "", not a.no_recurse):
        seen += 1
        r = node_row(n, folder)
        if flt.ok(r["name"], int(r["size"] or 0), r["date"]):
            rows.append(r)
        if seen % 1000 == 0:
            print(f"  scanned {seen} files, kept {len(rows)}", flush=True)
    write_listing(rows, a.output)
    gb = sum(int(r["size"] or 0) for r in rows) / 1e9
    print(f"{len(rows)} of {seen} files ({gb:.1f} GB) -> {a.output}")


def cmd_missing(a):
    flt = Filter(a)
    rows = [r for r in read_listing(a.listing)
            if flt.ok(r["name"], int(r.get("size") or 0) if r.get("size") else None, r.get("date"))]
    roots = [Path(p).expanduser() for p in a.library]
    print(f"hashing library: {', '.join(map(str, roots))}")
    have = HashIndex().scan(roots, flt)
    missing, dup = [], set()
    for r in rows:
        h = (r.get("md5") or "").lower()
        if not h:
            print(f"  no md5 on Amazon for {r['name']}: counted as missing", file=sys.stderr)
        elif h in have or h in dup:
            continue
        dup.add(h)
        missing.append(r)
    write_listing(missing, a.output)
    gb = sum(int(r.get("size") or 0) for r in missing) / 1e9
    print(f"{len(rows) - len(missing)} already local, {len(missing)} missing ({gb:.1f} GB) -> {a.output}")


def cmd_fetch(a):
    rows = read_listing(a.listing)
    skip = {l.strip() for l in open(a.skip)} if a.skip else set()
    rows = [r for r in rows if r["name"] not in skip]
    dest, tmp = Path(a.dest).expanduser(), Path(a.tmp or Path(a.dest).expanduser() / ".partial")
    dest.mkdir(parents=True, exist_ok=True)
    tmp.mkdir(parents=True, exist_ok=True)
    az = Amazon(a.cookies, a.domain, a.workers)
    print(f"auth ok: {len(rows)} files, {a.workers} workers", flush=True)
    stop = threading.Event()
    lock = threading.Lock()
    used: set[str] = set()

    def target_for(r: dict) -> Path:
        # Keep Amazon's folder structure optional; disambiguate same-name files.
        base = dest / r["folder"].strip("/") if a.keep_folders and r.get("folder") else dest
        name = r["name"]
        with lock:
            p = base / name
            n = 2
            while str(p) in used:
                p = base / f"{Path(name).stem} ({n}){Path(name).suffix}"
                n += 1
            used.add(str(p))
        return p

    def one(r: dict) -> None:
        if stop.is_set():
            return
        fin = target_for(r)
        if fin.exists() and (not r.get("md5") or md5_file(fin) == r["md5"]):
            return
        fin.parent.mkdir(parents=True, exist_ok=True)
        part = tmp / f"{r['id']}.part"
        h, t0 = hashlib.md5(), time.time()
        with az.download_stream(r["id"]) as resp:
            if resp.status_code != 200:
                print(f"{r['name']}: HTTP {resp.status_code} -> stopping", flush=True)
                stop.set()
                return
            with open(part, "wb") as f:
                for ch in resp.iter_bytes(1 << 20):
                    if stop.is_set():
                        return
                    f.write(ch)
                    h.update(ch)
        if r.get("md5") and h.hexdigest() != r["md5"]:
            print(f"{r['name']}: MD5 MISMATCH -> stopping", flush=True)
            stop.set()
            return
        sz = part.stat().st_size
        if fin.exists():  # a different file already has this name
            fin = fin.with_name(f"{fin.stem} (amazon){fin.suffix}")
        shutil.move(part, fin.with_name(fin.name + ".tmp"))
        os.rename(fin.with_name(fin.name + ".tmp"), fin)
        print(f"ok {fin.relative_to(dest)} {sz / 1e6:.1f} MB {sz / 1e6 / max(time.time() - t0, 1e-3):.1f} MB/s",
              flush=True)

    with ThreadPoolExecutor(a.workers) as ex:
        list(ex.map(one, rows))
    print("ABORTED" if stop.is_set() else "DONE", flush=True)
    return 1 if stop.is_set() else 0


def cmd_import(a):
    flt = Filter(a)
    src = Path(a.src).expanduser().resolve()
    lib = Path(a.library).expanduser()
    go = a.go
    by_md5: dict[str, dict] = {}
    for lst in a.listing or []:
        for r in read_listing(lst):
            if r.get("md5"):
                by_md5[r["md5"].lower()] = r
    manifest = {}
    if a.manifest:  # manifest TSV with fixed placement: md5 name size year month
        manifest = {r["md5"]: r for r in csv.DictReader(open(a.manifest), delimiter="\t")}

    for z in sorted(src.rglob("*.zip")):
        out = src / "_unzipped" / z.stem
        if out.exists():
            continue
        print(f"unzip {z.name}" + ("" if go else "  (dry run: not unpacked; --go unpacks)"))
        if go:
            with zipfile.ZipFile(z) as zf:
                zf.extractall(out)

    want = flt.exts | (SIDECARS if a.sidecars else set())
    files = sorted(p for p in src.rglob("*") if p.is_file() and ext_of(p.name) in want)
    print(f"{len(files)} files under {src}; checksumming…")
    idx = HashIndex()
    have: dict[str, Path] = {}
    if not a.no_library_check:
        print(f"indexing library {lib} (cached after the first run)…")
        have = idx.scan([lib], flt) if lib.exists() else {}
    old_before = a.old_before
    if old_before is None and a.old_dir and (lib / a.old_dir).is_dir():
        old_before = int(re.match(r"\d{4}", a.old_dir)[0]) + 1 if re.match(r"\d{4}", a.old_dir) else None

    placed: dict[Path, Path] = {}  # image stem path -> destination dir, for sidecars
    stats = dict(copied=0, in_library=0, dup_in_source=0, unlisted=0, filtered=0)
    sources: dict[str, int] = {}
    seen: set[str] = set()
    log = open(a.log, "a", encoding="utf-8") if (go and a.log) else None
    sidecar_files = [p for p in files if ext_of(p.name) in SIDECARS]
    for i, p in enumerate([p for p in files if ext_of(p.name) not in SIDECARS], 1):
        h = idx.md5(p)
        row = manifest.get(h) or by_md5.get(h)
        if (manifest or a.only_listed) and not row:
            stats["unlisted"] += 1
            continue
        if h in seen:
            stats["dup_in_source"] += 1
            continue
        seen.add(h)
        if h in have:
            stats["in_library"] += 1
            if a.verbose:
                print(f"[{i}] already in library: {have[h]}")
            continue
        if manifest and h in manifest:
            r = manifest[h]
            d_dir = lib / r["year"] / r["month"]
            name, how = r["name"], "manifest"
        else:
            d, how = best_date(p, row)
            if not flt.ok(p.name, p.stat().st_size, d.strftime("%Y-%m-%d")):
                stats["filtered"] += 1
                continue
            d_dir = dest_dir(lib, d, a.layout, old_before, a.old_dir)
            name = (row or {}).get("name") or p.name
        sources[how] = sources.get(how, 0) + 1
        t = free_target(d_dir, name, h, idx, a.tag)
        if t is None:
            stats["in_library"] += 1
            continue
        print(f"[{i}] {'copy' if go else 'would copy'} {p.name} -> {t}  ({how})")
        placed[p.with_suffix("")] = t.parent
        if go:
            t.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(p, t)
            if idx.md5(t) != h:
                sys.exit(f"CHECKSUM MISMATCH after copy: {t}")
            have[h] = t
            if log:
                log.write(f"{h}\t{p}\t{t}\n")
        stats["copied"] += 1

    for s in sidecar_files:  # XMP/AAE follow their image
        d_dir = placed.get(s.with_suffix("")) or placed.get(Path(str(s)[: -len(s.suffix)]).with_suffix(""))
        if not d_dir:
            continue
        t = free_target(d_dir, s.name, idx.md5(s), idx, a.tag)
        if t:
            print(f"     {'copy' if go else 'would copy'} sidecar {s.name} -> {t}")
            if go:
                shutil.copy2(s, t)
    idx.db.commit()
    verb = "Copied" if go else "Would copy"
    print(f"\n{verb}: {stats['copied']}   already in library: {stats['in_library']}   "
          f"duplicates within source: {stats['dup_in_source']}   "
          f"not in listing/manifest: {stats['unlisted']}   outside filters: {stats['filtered']}")
    if sources:
        print("dates from: " + ", ".join(f"{k} {v}" for k, v in sorted(sources.items())))
    if manifest:
        missing = [r for h, r in manifest.items() if h not in seen and h not in have]
        print(f"still missing from the manifest: {len(missing)}")
    if not go:
        print("\nDry run only. Re-run with --go to copy.")


# ---------------------------------------------------------------------------

def _add_filters(p: argparse.ArgumentParser) -> None:
    g = p.add_argument_group("filters")
    g.add_argument("--ext", help="comma-separated extensions, e.g. tif,tiff,jpg")
    g.add_argument("--kind", choices=sorted(KINDS), help="photo, raw, video or all (default: all)")
    g.add_argument("--since", metavar="YYYY-MM-DD")
    g.add_argument("--until", metavar="YYYY-MM-DD")
    g.add_argument("--min-size", type=float, metavar="MB")
    g.add_argument("--max-size", type=float, metavar="MB")


def _add_auth(p: argparse.ArgumentParser) -> None:
    p.add_argument("--cookies", default="~/.amazon_cookies.json", help="cookies JSON (dict or browser export list)")
    p.add_argument("--domain", default="amazon.com", help="amazon.com, amazon.co.uk, amazon.de, …")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("list", help="list files in Amazon Photos -> TSV")
    _add_auth(p)
    _add_filters(p)
    p.add_argument("-o", "--output", default="listing.tsv")
    p.add_argument("--folder", help="Amazon folder path, e.g. /Backup/Photos (default: everything)")
    p.add_argument("--no-recurse", action="store_true")
    p.set_defaults(fn=cmd_list)

    p = sub.add_parser("missing", help="rows of a listing whose md5 is not in your library")
    _add_filters(p)
    p.add_argument("listing")
    p.add_argument("--library", action="append", required=True, help="local folder to compare (repeatable)")
    p.add_argument("-o", "--output", default="missing.tsv")
    p.set_defaults(fn=cmd_missing)

    p = sub.add_parser("fetch", help="download a listing, md5-verified")
    _add_auth(p)
    p.add_argument("listing", help="TSV from list/missing, or legacy id<TAB>name<TAB>md5")
    p.add_argument("dest")
    p.add_argument("--tmp", help="partial-download dir (default DEST/.partial)")
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--skip", help="file of names to skip, one per line")
    p.add_argument("--keep-folders", action="store_true", help="recreate Amazon's folders under DEST")
    p.set_defaults(fn=cmd_fetch)

    p = sub.add_parser("import", help="file downloads into a dated library (dry run unless --go)")
    _add_filters(p)
    p.add_argument("src", help="download folder (zips or loose files, any depth)")
    p.add_argument("--library", required=True, help="library root to file into")
    p.add_argument("--layout", default="{year}/{mm} {month}",
                   help="subfolder template: {year} {mm} {month} {dd} (default: '{year}/{mm} {month}')")
    p.add_argument("--old-dir", default="",
                   help="folder for old years, e.g. '2018 and before'; with no --old-before, the year in its name +1")
    p.add_argument("--old-before", type=int, help="years before this go under --old-dir (default: from its name)")
    p.add_argument("--listing", action="append", help="TSV(s) from list/missing: supplies Amazon dates and names")
    p.add_argument("--only-listed", action="store_true", help="import only files whose md5 is in --listing")
    p.add_argument("--manifest", help="TSV with columns md5 name year month: import only these, to fixed folders")
    p.add_argument("--no-library-check", action="store_true", help="don't skip files already elsewhere in the library")
    p.add_argument("--no-sidecars", dest="sidecars", action="store_false", help="don't carry .xmp/.aae files along")
    p.add_argument("--tag", default="amazon", help="suffix for name collisions (default: amazon)")
    p.add_argument("--log", default="import_log.tsv", help="with --go: append md5/source/target lines here")
    p.add_argument("-v", "--verbose", action="store_true")
    p.add_argument("--go", action="store_true", help="actually copy")
    p.set_defaults(fn=cmd_import)

    a = ap.parse_args(argv)
    return a.fn(a) or 0


if __name__ == "__main__":
    raise SystemExit(main())
