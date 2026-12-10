# amazon-photos

Find what is in your Amazon Photos account but not on your own disks, download
just that (checksum-verified), and file it into a dated folder library.

One script, standard library plus `httpx` (for Amazon) and optional `Pillow`
(for EXIF capture dates):

```bash
pip install httpx pillow
```

## Steps

| Step | Does | Output |
|---|---|---|
| `list` | lists files in Amazon Photos (whole account or one folder) | `listing.tsv` |
| `missing` | keeps the ones whose md5 is not in your local library | `missing.tsv` |
| `fetch` | downloads a listing in parallel, verifying every md5 | files in a folder |
| `import` | files downloads into `LIBRARY/<year>/<MM Month>/` (dry run unless `--go`) | copies |

```bash
./amazon_photos.py list -o listing.tsv --folder "/Backup/Photos" --kind photo
./amazon_photos.py missing listing.tsv --library ~/Pictures -o missing.tsv
./amazon_photos.py fetch missing.tsv ~/amazon_in --workers 4
./amazon_photos.py import ~/amazon_in --library ~/Pictures --listing missing.tsv        # dry run
./amazon_photos.py import ~/amazon_in --library ~/Pictures --listing missing.tsv --go
```

Filters for `list`, `missing` and `import`: `--ext tif,jpg`, `--kind photo|raw|video|all`,
`--since/--until YYYY-MM-DD`, `--min-size/--max-size` (MB). Run any step with `--help`.

## Safety

- Nothing local is overwritten or deleted. A different file that already has the
  target name is saved as `name (amazon).ext`, then `(amazon 2)`, …
- Files whose md5 already exists anywhere in the library are skipped, whatever their name.
- Downloads land in a temp file and are renamed into place only after the md5 matches;
  any HTTP error or md5 mismatch stops all workers.
- Dates come from EXIF capture time, then Amazon's date, then a date in the file
  name, then file modification time. `.xmp` / `.aae` sidecars follow their image.
- Library checksums are cached in `~/.cache/amazon_photos/hashes.sqlite`, so re-runs are fast.

## Authentication

`list` and `fetch` use the same private endpoints as the Amazon Photos web app,
with cookies from your own logged-in browser session. Export the cookies for
`amazon.com` (or `--domain amazon.co.uk`, …) to `~/.amazon_cookies.json`, either as a
`{"name": "value"}` object or a browser-extension export list. It needs `session-id`
plus the `at-main`/`ubid-main` cookies (names vary by region).

Treat that file like a password: it is full access to your Amazon account. The
`.gitignore` here excludes it. This is not an official Amazon API; it may change or
break without notice, and heavy parallel downloads can get the session throttled.

## License

MIT (see `LICENSE`).
