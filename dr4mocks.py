"""dr4mocks: query the h277, m12i and AGAMA mock Gaia DR4 catalogs over HTTP with DuckDB.

    import dr4mocks
    con = dr4mocks.connect(chunks=10)            # 10 random chunks of every galaxy and view
    con.sql("SELECT phot_g_mean_mag_obs, parallax_obs FROM h277_dr4 WHERE has_rv").df()
    dr4mocks.catalogs(con)                       # chunks used / total, and the factor to scale counts

Views (one per galaxy and catalog version; every galaxy has the same columns):
    <galaxy>_dr4      dust + Gaia DR4 errors (the realistic catalog), 3 <= measured G <= 21
    <galaxy>_nodust   no dust, true values, 3 <= G <= 21
for <galaxy> in agama, h277, m12i (whatever the manifest lists). Each row also has `chunk`; (chunk, index)
identifies a star, so the two versions of a galaxy can be joined on it.

Any subset of chunks is an unbiased random subsample of the full catalog: multiply counts by
catalogs(con).scale. DuckDB reads only the columns a query names, but every row of those columns in every
chosen chunk (rows are not sorted on the sky), so start with a few chunks and add more as needed.

Other tools (polars, R, the duckdb command line) can read the same files from resolved URLs:
    python dr4mocks.py urls agama --view dr4 --chunks 5 [--sql]
prints one resolved URL per line (or a SQL list literal with --sql). Resolved URLs last 15 minutes.

Needs: requests, and duckdb for connect() (both preinstalled on Colab). Python >= 3.8.
"""
import json, random, time
from concurrent.futures import ThreadPoolExecutor

import requests  # duckdb is imported in connect(), so the URL helpers work without it

MANIFEST = "https://eputney.io/dr4mocks/manifest.json"
ALIASES = {"dr4": "dr4", "nodust": "none_none"}   # view name in SQL -> manifest view (suffix match for dr4)


def load_manifest(url=MANIFEST):
    if url.startswith(("http://", "https://")):
        r = requests.get(url, timeout=60); r.raise_for_status(); return r.json()
    with open(url) as f:
        return json.load(f)


def _resolve(url):
    """Box static links answer HEAD with 404; the redirect target (public.boxcloud.com) supports HEAD and
    byte ranges, which DuckDB needs. Resolved targets are signed and stop working 15 minutes after they are made
    (measured 2026-12-01); Connection re-resolves them automatically."""
    r = requests.get(url, headers={"Range": "bytes=0-0"}, allow_redirects=True, timeout=60, stream=True)
    r.close()
    if r.status_code not in (200, 206):
        raise RuntimeError(f"HTTP {r.status_code} for {url}")
    return r.url


def _pick(files, view, chunks, seed):
    sel = [f for f in files if (f["view"] == view if view == "none_none" else f["view"].endswith(view))]
    have = sorted({f["chunk"] for f in sel})
    if chunks is None or chunks == "all":
        use = have
    elif isinstance(chunks, int):
        use = sorted(random.Random(seed).sample(have, min(chunks, len(have))))
    else:
        use = sorted(set(chunks) & set(have))
    return [f for f in sel if f["chunk"] in set(use)]


class Connection:
    """A DuckDB connection whose Box download links are re-resolved before they expire.

    Box's resolved links last 15 minutes. sql(), execute() and query() refresh them first if they are older than
    max_age seconds (default 8 minutes), so a query has at least 7 minutes to finish. Everything else is passed
    through to the underlying duckdb connection (available as .duckdb). Run a relation's .df() right away rather
    than holding the relation for later."""
    def __init__(self, con, threads=32, max_age=480):
        self.duckdb, self.threads, self.max_age, self.resolved_at = con, threads, max_age, time.time()

    def _fresh(self):
        if time.time() - self.resolved_at > self.max_age:
            refresh(self)

    def sql(self, *a, **k):
        self._fresh(); return self.duckdb.sql(*a, **k)

    def execute(self, *a, **k):
        self._fresh(); return self.duckdb.execute(*a, **k)

    def query(self, *a, **k):
        self._fresh(); return self.duckdb.query(*a, **k)

    def __getattr__(self, name):
        return getattr(self.duckdb, name)


def connect(chunks=10, galaxies=None, views=("dr4", "nodust"), seed=0, manifest=MANIFEST, threads=32, con=None):
    """Open a DuckDB connection with one view per galaxy and catalog version.

    chunks: int (that many random chunks, the same chunk numbers for both versions of a galaxy),
            a list of chunk numbers, or "all".
    Returns a Connection, which re-resolves the expiring Box links by itself.
    """
    import duckdb
    man = load_manifest(manifest)
    con = con or duckdb.connect()
    con.sql("INSTALL httpfs; LOAD httpfs;")
    con.execute("CREATE OR REPLACE TABLE _dr4mocks_files (galaxy VARCHAR, sqlview VARCHAR, chunk INTEGER, "
                "url VARCHAR, resolved VARCHAR)")
    con.execute("CREATE OR REPLACE TABLE _dr4mocks_catalogs (galaxy VARCHAR, sqlview VARCHAR, chunks_used INTEGER, "
                "chunks_released INTEGER, chunks_total INTEGER, scale DOUBLE)")
    rows, cats = [], []
    for g, info in man["galaxies"].items():
        if galaxies and g not in galaxies:
            continue
        for v in views:
            fs = _pick(info["files"], ALIASES[v], chunks, seed)
            if not fs:
                continue
            released = len({f["chunk"] for f in info["files"] if f["view"].endswith(ALIASES[v])})
            rows += [(g, f"{g}_{v}", f["chunk"], f["url"]) for f in fs]
            cats.append((g, f"{g}_{v}", len(fs), released, info["chunks_total"], info["chunks_total"] / len(fs)))
    with ThreadPoolExecutor(threads) as ex:
        resolved = list(ex.map(_resolve, [r[3] for r in rows]))
    con.executemany("INSERT INTO _dr4mocks_files VALUES (?, ?, ?, ?, ?)", [r + (u,) for r, u in zip(rows, resolved)])
    con.executemany("INSERT INTO _dr4mocks_catalogs VALUES (?, ?, ?, ?, ?, ?)", cats)
    _make_views(con)
    return Connection(con, threads=threads)


def _make_views(con):
    for (name,) in con.execute("SELECT DISTINCT sqlview FROM _dr4mocks_files").fetchall():
        urls = [u for (u,) in con.execute("SELECT resolved FROM _dr4mocks_files WHERE sqlview = ? ORDER BY chunk",
                                          [name]).fetchall()]
        con.execute(f"""CREATE OR REPLACE VIEW {name} AS
            SELECT f.chunk, p.* EXCLUDE (filename)
            FROM read_parquet({json.dumps(urls)}, filename = true) p
            JOIN _dr4mocks_files f ON p.filename = f.resolved""")


def refresh(con, threads=32):
    """Re-resolve the Box download URLs (they expire after 15 minutes) and rebuild the views.
    A Connection does this by itself; call it directly only on a plain duckdb connection."""
    wrapper, con = (con, con.duckdb) if isinstance(con, Connection) else (None, con)
    rows = con.execute("SELECT url FROM _dr4mocks_files").fetchall()
    with ThreadPoolExecutor(threads) as ex:
        new = list(ex.map(_resolve, [u for (u,) in rows]))
    con.executemany("UPDATE _dr4mocks_files SET resolved = ? WHERE url = ?", [(n, u) for n, (u,) in zip(new, rows)])
    _make_views(con)
    if wrapper is not None:
        wrapper.resolved_at = time.time()


def catalogs(con):
    """Chunks used per view, and `scale` = chunks_total / chunks_used to turn subsample counts into full-catalog counts."""
    con = con.duckdb if isinstance(con, Connection) else con
    return con.sql("SELECT * FROM _dr4mocks_catalogs ORDER BY galaxy, sqlview").df()


def files(galaxy, view="dr4", manifest=MANIFEST):
    """Static URLs and sizes for use without DuckDB, e.g. pyarrow + fsspec:
        import fsspec, pyarrow.parquet as pq
        f = dr4mocks.files("h277")[0]
        with fsspec.filesystem("https").open(f["url"], size=f["bytes"], block_size=8 << 20) as fh:
            t = pq.read_table(fh, columns=["ra_obs", "dec_obs"])
    Pass size= (Box rejects the HEAD request fsspec would otherwise make)."""
    man = load_manifest(manifest)
    return [f for f in man["galaxies"][galaxy]["files"]
            if (f["view"] == "none_none" if view == "nodust" else f["view"].endswith(view))]


def resolve(files, threads=32):
    """Resolved (HEAD- and range-capable) URLs for entries of files(). They stop working after 15 minutes:
    resolve again for each new query or download."""
    with ThreadPoolExecutor(threads) as ex:
        return list(ex.map(_resolve, [f["url"] for f in files]))


def sample(galaxy, view="dr4", chunks=5, seed=0, manifest=MANIFEST):
    """files() restricted to `chunks` random chunks (an int), a list of chunk numbers, or "all"."""
    return _pick(files(galaxy, view, manifest), ALIASES[view], chunks, seed)


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser(description="Print resolved URLs of mock Gaia DR4 catalog files.")
    ap.add_argument("cmd", choices=["urls"]); ap.add_argument("galaxy")
    ap.add_argument("--view", default="dr4", choices=list(ALIASES)); ap.add_argument("--chunks", default="5")
    ap.add_argument("--seed", type=int, default=0); ap.add_argument("--sql", action="store_true")
    ap.add_argument("--manifest", default=MANIFEST)
    a = ap.parse_args()
    ch = "all" if a.chunks == "all" else int(a.chunks)
    urls = resolve(sample(a.galaxy, a.view, ch, a.seed, a.manifest))
    print(json.dumps(urls).replace('"', "'") if a.sql else "\n".join(urls))
