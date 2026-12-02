"""Daily job tracker.

Every morning (GitHub Actions) this script:
  1. finds each company's job board (once, then remembers it in data/sources.json),
  2. pulls the open jobs from every board,
  3. keeps only jobs that fit the filters in settings.json,
  4. remembers when each job was first seen (data/jobs.json),
  5. writes index.html (the jobs) and companies.html (which boards were checked).
"""

import concurrent.futures as cf
import datetime as dt
import html
import json
import math
import os
import re
import sys
import time
from pathlib import Path
from zoneinfo import ZoneInfo

import geonamescache
import requests

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"
DATA.mkdir(exist_ok=True)
SETTINGS = json.loads((ROOT / "settings.json").read_text())
TZ = ZoneInfo("America/New_York")
NOW = dt.datetime.now(TZ)
TODAY = NOW.date().isoformat()
UA = {"User-Agent": "Mozilla/5.0 (personal job tracker; github.com/christopherabel3000-creator/Job-Tracker)"}
TIMEOUT = 10
LOG = []


def log(msg):
    print(msg, flush=True)
    LOG.append(msg)


def session():
    s = requests.Session()
    s.headers.update(UA)
    adapter = requests.adapters.HTTPAdapter(pool_connections=50, pool_maxsize=50, max_retries=1)
    s.mount("https://", adapter)
    return s


HTTP = session()


import threading

# Workday and some career sites refuse bursts of requests, so those hosts get a few at a time, with retries.
SLOW_HOSTS = ("myworkdayjobs.com", "oraclecloud.com", "/search-results", "icims.com")
SLOW_GATE = threading.Semaphore(3)
WORKDAY_GATE = threading.Semaphore(1)  # Workday limits requests across all its companies
BAD = {}


BLOCKED = set()          # Workday server groups that refused us this run
READ_DEADLINE = [None]   # set when board reading starts


def _cluster(url):
    m = re.search(r"\.(wd\d+)\.myworkdayjobs\.com", url)
    return m.group(1) if m else None


def _request(method, url, **kw):
    slow = any(h in url for h in SLOW_HOSTS)
    cluster = _cluster(url)
    if cluster in BLOCKED:
        return None
    if READ_DEADLINE[0] and time.time() > READ_DEADLINE[0] and slow:
        return None
    tries = 6 if slow else 1
    for attempt in range(tries):
        try:
            if "myworkdayjobs.com" in url:
                with WORKDAY_GATE:
                    r = HTTP.request(method, url, timeout=TIMEOUT, **kw)
                    time.sleep(SETTINGS.get("workday_seconds_between_requests", 3))
            elif slow:
                with SLOW_GATE:
                    r = HTTP.request(method, url, timeout=TIMEOUT, **kw)
                    time.sleep(0.25)
            else:
                r = HTTP.request(method, url, timeout=TIMEOUT, **kw)
        except Exception as e:
            if not slow:
                return None
            if attempt == tries - 1:
                log(f"  {url.split('/')[2]} failed: {type(e).__name__}")
            time.sleep(2 * (attempt + 1))
            continue
        if r.status_code in (429, 503) and cluster and attempt < 2:
            time.sleep(60)  # Workday wants a pause; wait a minute and try again
            continue
        if r.status_code in (429, 503) and cluster:
            BLOCKED.add(cluster)
            log(f"  Workday ({cluster}) is refusing requests right now; skipping its boards until the next run")
            return None
        if r.status_code in (429, 503) and slow:
            if attempt == tries - 1:
                log(f"  {url.split('/')[2]} kept saying 'too many requests'")
                return r
            try:
                wait = min(float(r.headers.get("Retry-After", 0)), 20)
            except ValueError:
                wait = 0
            time.sleep(max(wait, 4 * (attempt + 1)))
            continue
        if slow and r.status_code != 200:
            host = url.split("/")[2]
            BAD[host] = BAD.get(host, 0) + 1
            if BAD[host] <= 3:
                log(f"  {host} answered {r.status_code}: {r.text[:150]!r}")
        return r
    return None


def get_json(url, **kw):
    r = _request("GET", url, **kw)
    if r is None or r.status_code != 200:
        return None
    try:
        return r.json()
    except Exception:
        return None


def post_json(url, body, **kw):
    r = _request("POST", url, json=body, headers={"Content-Type": "application/json", "Accept": "application/json"}, **kw)
    if r is None or r.status_code != 200:
        return None
    try:
        return r.json()
    except Exception:
        return None


def strip_html(text):
    text = re.sub(r"<[^>]+>", " ", text or "")
    return re.sub(r"\s+", " ", html.unescape(text)).strip()


# ---------------------------------------------------------------- companies file

def read_companies():
    companies = []
    seen = set()
    for line in (ROOT / "companies.txt").read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        parts = [p.strip() for p in line.split("|")]
        name = parts[0]
        if name.lower() in seen:
            continue
        seen.add(name.lower())
        hints = [h.strip() for h in parts[1].split(",")] if len(parts) > 1 and parts[1] else []
        domain = parts[2] if len(parts) > 2 else ""
        companies.append({"name": name, "hints": [h for h in hints if h], "domain": domain})
    return companies


def name_slugs(name):
    base = re.sub(r"\(.*?\)", "", name).lower().replace("&", "and")
    words = re.findall(r"[a-z0-9]+", base)
    drop = {"inc", "llc", "the", "group", "company", "co", "corp", "bank", "financial", "partners", "capital", "management"}
    core = [w for w in words if w not in drop] or words
    return ["".join(words), "-".join(words), "".join(core)]


GENERIC = {"inc", "llc", "the", "group", "company", "co", "corp", "bank", "and", "financial", "partners", "capital", "management", "of"}


def similar(board_name, company_name):
    """True when the board's name contains the company's first two distinctive words."""
    board = set(re.findall(r"[a-z0-9]+", board_name.lower().replace("&", "and")))
    words = [w for w in re.findall(r"[a-z0-9]+", re.sub(r"\(.*?\)", "", company_name).lower().replace("&", "and")) if w not in GENERIC]
    return bool(words) and all(w in board for w in words[:2])


# ---------------------------------------------------------------- job board discovery

ATS_URL_PATTERNS = [
    ("workday", re.compile(r"https?://([a-z0-9-]+)\.(wd\d+)\.myworkdayjobs\.com/(?:[a-z]{2}-[A-Z]{2}/)?([A-Za-z0-9_-]+)")),
    ("greenhouse", re.compile(r"(?:boards|job-boards)(?:\.eu)?\.greenhouse\.io/(?:embed/job_board\?for=)?([A-Za-z0-9_-]+)")),
    ("lever", re.compile(r"jobs\.lever\.co/([A-Za-z0-9_.-]+)")),
    ("ashby", re.compile(r"jobs\.ashbyhq\.com/([A-Za-z0-9_.%-]+)")),
    ("smartrecruiters", re.compile(r"(?:jobs|careers)\.smartrecruiters\.com/([A-Za-z0-9_-]+)")),
    ("workable", re.compile(r"apply\.workable\.com/([A-Za-z0-9_-]+)")),
    ("bamboohr", re.compile(r"https?://([a-z0-9-]+)\.bamboohr\.com")),
    ("recruitee", re.compile(r"https?://([a-z0-9-]+)\.recruitee\.com")),
    ("breezy", re.compile(r"https?://([a-z0-9-]+)\.breezy\.hr")),
    ("paylocity", re.compile(r"recruiting\.paylocity\.com/recruiting/jobs/All/([0-9a-fA-F-]{36})", re.I)),
    ("icims", re.compile(r"https?://((?:careers|jobs|external|uscareers|globalcareers)-[a-z0-9-]+\.icims\.com)", re.I)),
    ("oracle", re.compile(r"https?://([a-z0-9.-]+\.fa(?:\.[a-z0-9-]+)?\.oraclecloud\.com)/hcmUI/CandidateExperience/[a-z]{2}/sites/([A-Za-z0-9_]+)")),
]

BAD_SLUGS = {"embed", "jobs", "careers", "en", "api", "v1", "www", "search", "apply", "job"}


def feed_from_url(url):
    for kind, pat in ATS_URL_PATTERNS:
        m = pat.search(url)
        if not m:
            continue
        if kind == "workday":
            tenant, wd, site = m.groups()
            if site.lower() in {"wday", "login", "en"}:
                continue
            return {"type": "workday", "host": f"{tenant}.{wd}.myworkdayjobs.com", "tenant": tenant, "site": site}
        if kind == "oracle":
            host, site = m.groups()
            return {"type": "oracle", "host": host, "site": site}
        if kind == "icims":
            return {"type": "icims", "host": m.group(1).lower()}
        if kind == "paylocity":
            return {"type": "paylocity", "guid": m.group(1).lower()}
        slug = m.group(1)
        if slug.lower() in BAD_SLUGS:
            continue
        return {"type": kind, "slug": slug}
    return None


def probe_slug(slug, company_name, try_workday=False):
    """Try the job board systems that have a public listing at a predictable address."""
    found = []
    d = get_json(f"https://boards-api.greenhouse.io/v1/boards/{slug}")
    if d and d.get("name") and similar(d["name"], company_name):
        found.append({"type": "greenhouse", "slug": slug})
    if len(slug) >= 6:
        checks = [
            ("lever", f"https://api.lever.co/v0/postings/{slug}?mode=json&limit=1", lambda d: isinstance(d, list) and d),
            ("ashby", f"https://api.ashbyhq.com/posting-api/job-board/{slug}", lambda d: isinstance(d, dict) and d.get("jobs")),
            ("smartrecruiters", f"https://api.smartrecruiters.com/v1/companies/{slug}/postings?limit=1", lambda d: isinstance(d, dict) and d.get("totalFound", 0) > 0),
            ("workable", f"https://apply.workable.com/api/v1/widget/accounts/{slug}", lambda d: isinstance(d, dict) and d.get("jobs") and similar(d.get("name", ""), company_name)),
        ]
        for kind, url, good in checks:
            if good(get_json(url)):
                found.append({"type": kind, "slug": slug})
    if try_workday and not found and len(slug) >= 4 and "-" not in slug:
        wd = probe_workday(slug)
        if wd:
            found.append(wd)
    return found


WORKDAY_HOSTS = ["wd1", "wd5"]


def workday_site_works(host, tenant, site):
    d = post_json(f"https://{host}/wday/cxs/{tenant}/{site}/jobs", {"appliedFacets": {}, "limit": 1, "offset": 0, "searchText": ""})
    return bool(d and "jobPostings" in d)


def probe_workday(tenant):
    for wd in WORKDAY_HOSTS:
        host = f"{tenant}.{wd}.myworkdayjobs.com"
        r = _request("GET", f"https://{host}/", allow_redirects=True)
        if r is None or r.status_code >= 500:
            continue
        f = feed_from_url(r.url) or feed_from_url(r.text[:200000])
        sites = [f["site"]] if f and f["type"] == "workday" else []
        sites += ["External", "Careers", tenant.capitalize() + "Careers"]
        for site in dict.fromkeys(sites):
            if workday_site_works(host, tenant, site):
                return {"type": "workday", "host": host, "tenant": tenant, "site": site}
    return None


def scan_careers_pages(company):
    domain = company["domain"]
    feeds = []
    if not domain:
        return feeds
    bare = domain.replace("www.", "")
    pages = [f"https://careers.{bare}/us/en/search-results?keywords=analyst", f"https://www.{bare}/careers", f"https://{bare}/careers",
             f"https://careers.{bare}/", f"https://jobs.{bare}/", f"https://www.{bare}/about/careers", f"https://www.{bare}/"]
    for url in pages:
        try:
            r = HTTP.get(url, timeout=TIMEOUT, allow_redirects=True)
        except Exception:
            continue
        if r.status_code != 200:
            continue
        text = r.text[:800000]
        for candidate in [r.url] + re.findall(r"https?:(?://|\\/\\/)[^\s\"'<>]+", text):
            f = feed_from_url(candidate.replace("\\/", "/"))
            if f and f not in feeds and belongs(f, company):
                feeds.append(f)
        if not feeds:
            detail = re.search(r"https?://recruiting\.paylocity\.com/recruiting/jobs/Details/\d+[^\s\"'<>]*", text, re.I)
            if detail:
                r2 = _request("GET", detail.group(0))
                f = feed_from_url(r2.text) if r2 is not None and r2.status_code == 200 else None
                if f:
                    feeds.append(f)
        if not feeds and "eagerLoadRefineSearch" in text:
            m = re.match(r"(https://[^/]+(?:/(?:[a-z]{2}|global)/[a-z]{2})?)", r.url)
            if m:
                feeds.append({"type": "phenom", "base": m.group(1)})
        if feeds:
            break
    return feeds


def belongs(feed, company):
    """A link on a company's site can point at another company's board (a partner, a subsidiary). Keep only likely matches."""
    key = feed.get("slug") or feed.get("tenant") or ""
    if feed["type"] in ("oracle", "phenom", "paylocity", "icims"):
        return True
    key = re.sub(r"[^a-z0-9]", "", key.lower())
    names = [re.sub(r"[^a-z0-9]", "", x.lower()) for x in company["hints"] + name_slugs(company["name"]) + [company["domain"].split(".")[0]]]
    return any(n and (n[:5] in key or key[:5] in n) for n in names if len(n) >= 3)


def verify(feed):
    """Make sure a feed found in a link actually answers."""
    t = feed["type"]
    if t == "workday":
        return workday_site_works(feed["host"], feed["tenant"], feed["site"])
    if t == "oracle":
        return oracle_fetch(feed, ["analyst"], limit=1) is not None
    if t == "phenom":
        return phenom_page(feed, "analyst", 0) is not None
    return fetch_feed(feed) is not None


DEADLINE = time.time() + SETTINGS.get("search_minutes_per_run", 20) * 60


def discover(company):
    if time.time() > DEADLINE:
        return None  # out of time; try this company on the next run
    feeds = []
    for h in company["hints"]:
        if h.startswith("links:"):
            # links:<careers page>@<where the jobs are> -- for small firms that list openings as plain links
            page, _, where = h[len("links:"):].partition("@")
            f = {"type": "links", "page": page.strip(), "where": where.strip()}
            if verify(f):
                feeds.append(f)
        elif h.startswith("jibe:"):
            f = {"type": "jibe", "base": h[len("jibe:"):].strip().rstrip("/")}
            if verify(f):
                feeds.append(f)
        elif h.startswith("paylocity:"):
            f = {"type": "paylocity", "guid": h[len("paylocity:"):].strip().lower()}
            if verify(f):
                feeds.append(f)
        elif h.startswith("phenom:"):
            f = {"type": "phenom", "base": h[len("phenom:"):].rstrip("/")}
            if verify(f):
                feeds.append(f)
        elif h.startswith("http"):
            f = feed_from_url(h)
            if f and verify(f):
                feeds.append(f)
    hint_slugs = [h for h in company["hints"] if not h.startswith(("http", "phenom:", "paylocity:", "jibe:", "links:")) and len(h) >= 3]
    if not feeds:
        for slug in hint_slugs:
            feeds += probe_slug(slug, company["name"])
            if feeds:
                break
    if not feeds:
        feeds += [f for f in scan_careers_pages(company) if verify(f)]
    if not feeds and hint_slugs and time.time() < DEADLINE:
        feeds += probe_slug(hint_slugs[0], company["name"], try_workday=True)
    if not feeds:
        for slug in dict.fromkeys(s for s in name_slugs(company["name"]) if len(s) >= 3 and s not in hint_slugs):
            feeds += probe_slug(slug, company["name"])
            if feeds:
                break
    unique = []
    for f in feeds:
        if f not in unique:
            unique.append(f)
    return unique


def update_sources(companies):
    path = DATA / "sources.json"
    sources = json.loads(path.read_text()) if path.exists() else {}
    retry_days = SETTINGS.get("retry_missing_company_every_days", 7)
    todo = []
    for c in companies:
        s = sources.get(c["name"])
        hint_key = "|".join(c["hints"]) + "|" + c["domain"]
        if s and s.get("hint_key") == hint_key:
            if s["feeds"] or (dt.date.fromisoformat(s["checked"]) > NOW.date() - dt.timedelta(days=retry_days)):
                continue
        todo.append(c)
    log(f"Looking for job boards for {len(todo)} companies")
    left = 0
    with cf.ThreadPoolExecutor(32) as pool:
        futures = {pool.submit(discover, c): c for c in todo}
        for fut in cf.as_completed(futures):
            c = futures[fut]
            try:
                feeds = fut.result()
            except Exception as e:
                log(f"  {c['name']}: search error {e}")
                continue
            if feeds is None:
                left += 1
                continue
            sources[c["name"]] = {"feeds": feeds, "checked": TODAY, "hint_key": "|".join(c["hints"]) + "|" + c["domain"], "failures": 0}
            log(f"  {c['name']}: {', '.join(feed_label(f) for f in feeds) or 'no public job board found'}")
    if left:
        log(f"  Out of search time; {left} companies will be searched on the next run")
    names = {c["name"] for c in companies}
    sources = {k: v for k, v in sources.items() if k in names}
    path.write_text(json.dumps(sources, indent=1, sort_keys=True))
    return sources


def feed_label(f):
    t = f["type"]
    if t == "workday":
        return f"Workday ({f['host']}/{f['site']})"
    if t == "oracle":
        return f"Oracle ({f['host']} {f['site']})"
    if t == "phenom":
        return f"Career site ({f['base']})"
    if t == "paylocity":
        return "Paylocity"
    if t == "icims":
        return f"iCIMS ({f['host']})"
    if t == "jibe":
        return f"Career site ({f['base']})"
    if t == "links":
        return f"Careers page ({f['page']})"
    return f"{t.capitalize()} ({f['slug']})"


# ---------------------------------------------------------------- fetching jobs

def job(title, location, url, posted="", description="", remote=False):
    return {"title": (title or "").strip(), "location": (location or "").strip(), "url": url, "posted": posted or "",
            "description": description or "", "remote": bool(remote)}


def fetch_feed(feed):
    """Return a list of raw jobs, or None if the board did not answer."""
    t = feed["type"]
    try:
        if t == "greenhouse":
            d = get_json(f"https://boards-api.greenhouse.io/v1/boards/{feed['slug']}/jobs?content=true")
            if d is None:
                return None
            return [job(j.get("title"), (j.get("location") or {}).get("name", ""), j.get("absolute_url"),
                        (j.get("first_published") or j.get("updated_at") or "")[:10], strip_html(html.unescape(j.get("content", ""))))
                    for j in d.get("jobs", [])]
        if t == "lever":
            d = get_json(f"https://api.lever.co/v0/postings/{feed['slug']}?mode=json")
            if d is None:
                return None
            out = []
            for j in d:
                cats = j.get("categories") or {}
                locs = cats.get("allLocations") or [cats.get("location", "")]
                posted = dt.datetime.fromtimestamp(j["createdAt"] / 1000).date().isoformat() if j.get("createdAt") else ""
                out.append(job(j.get("text"), " / ".join(l for l in locs if l), j.get("hostedUrl"), posted,
                               j.get("descriptionPlain", "") + " " + " ".join(strip_html(x.get("content", "")) for x in j.get("lists", [])),
                               j.get("workplaceType") == "remote"))
            return out
        if t == "ashby":
            d = get_json(f"https://api.ashbyhq.com/posting-api/job-board/{feed['slug']}?includeCompensation=true")
            if d is None:
                return None
            out = []
            for j in d.get("jobs", []):
                locs = [j.get("location", "")] + [s.get("location", "") for s in j.get("secondaryLocations", [])]
                out.append(job(j.get("title"), " / ".join(l for l in locs if l), j.get("jobUrl"), (j.get("publishedAt") or "")[:10],
                               j.get("descriptionPlain", ""), j.get("isRemote")))
            return out
        if t == "smartrecruiters":
            out, offset = [], 0
            while offset < 1000:
                d = get_json(f"https://api.smartrecruiters.com/v1/companies/{feed['slug']}/postings?limit=100&offset={offset}")
                if d is None:
                    return None if offset == 0 else out
                for j in d.get("content", []):
                    loc = j.get("location") or {}
                    where = ", ".join(x for x in [loc.get("city"), loc.get("region"), loc.get("country", "").upper()] if x)
                    out.append(job(j.get("name"), where, f"https://jobs.smartrecruiters.com/{feed['slug']}/{j.get('id')}",
                                   (j.get("releasedDate") or "")[:10], "", loc.get("remote")))
                offset += 100
                if offset >= d.get("totalFound", 0):
                    break
            return out
        if t == "workable":
            d = get_json(f"https://apply.workable.com/api/v1/widget/accounts/{feed['slug']}?details=true")
            if d is None:
                return None
            return [job(j.get("title"), ", ".join(x for x in [j.get("city"), j.get("state"), j.get("country")] if x), j.get("url"),
                        (j.get("published_on") or "")[:10], strip_html(j.get("description", "")), j.get("telecommuting"))
                    for j in d.get("jobs", [])]
        if t == "bamboohr":
            d = get_json(f"https://{feed['slug']}.bamboohr.com/careers/list")
            if d is None:
                return None
            out = []
            for j in d.get("result", []):
                loc = j.get("location") or {}
                out.append(job(j.get("jobOpeningName"), ", ".join(x for x in [loc.get("city"), loc.get("state")] if x),
                               f"https://{feed['slug']}.bamboohr.com/careers/{j.get('id')}", "", "", j.get("isRemote")))
            return out
        if t == "recruitee":
            d = get_json(f"https://{feed['slug']}.recruitee.com/api/offers/")
            if d is None:
                return None
            return [job(j.get("title"), ", ".join(x for x in [j.get("city"), j.get("state_code") or j.get("state_name"), j.get("country_code")] if x),
                        j.get("careers_url"), (j.get("published_at") or "")[:10], strip_html(j.get("description", "") + " " + j.get("requirements", "")),
                        j.get("remote")) for j in d.get("offers", [])]
        if t == "breezy":
            d = get_json(f"https://{feed['slug']}.breezy.hr/json")
            if d is None:
                return None
            out = []
            for j in d:
                loc = j.get("location") or {}
                st = loc.get("state") or {}
                where = loc.get("name") or ", ".join(x for x in [loc.get("city"), st.get("id") if isinstance(st, dict) else st] if x)
                out.append(job(j.get("name"), where, j.get("url"), (j.get("published_date") or "")[:10], "", loc.get("is_remote")))
            return out
        if t == "workday":
            return workday_fetch(feed)
        if t == "oracle":
            return oracle_fetch(feed, SETTINGS["big_board_search_words"])
        if t == "phenom":
            return phenom_fetch(feed)
        if t == "icims":
            return icims_fetch(feed)
        if t == "jibe":
            return jibe_fetch(feed)
        if t == "links":
            r = _request("GET", feed["page"])
            if r is None or r.status_code != 200:
                return None
            base = re.match(r"https?://[^/]+", r.url).group(0)
            out, seen = [], set()
            for href, text in re.findall(r'<a[^>]+href="([^"]*/careers?/[^"#?]+/?)"[^>]*>(.*?)</a>', r.text, re.S | re.I):
                url = href if href.startswith("http") else base + href
                if url in seen or url.rstrip("/").endswith(("/career", "/careers")):
                    continue
                seen.add(url)
                title = strip_html(text) or url.rstrip("/").rsplit("/", 1)[-1].replace("-", " ").title()
                out.append(job(title, feed.get("where", ""), url))
            return out
        if t == "paylocity":
            r = _request("GET", f"https://recruiting.paylocity.com/recruiting/jobs/All/{feed['guid']}")
            if r is None or r.status_code != 200:
                return None
            m = re.search(r"window\.pageData\s*=\s*(\{.*?\});\s*</script>", r.text, re.S) or re.search(r"window\.pageData\s*=\s*(\{.*?\});", r.text, re.S)
            if not m:
                return None
            out = []
            for j in json.loads(m.group(1)).get("Jobs", []):
                loc = j.get("JobLocation") or {}
                where = ", ".join(x for x in [loc.get("City"), loc.get("State")] if x) or j.get("LocationName", "")
                out.append(job(j.get("JobTitle"), where, f"https://recruiting.paylocity.com/Recruiting/Jobs/Details/{j.get('JobId')}",
                               (j.get("PublishedDate") or "")[:10], strip_html(j.get("Description", "")), j.get("IsRemote")))
            return out
    except Exception as e:  # one bad board should never stop the run
        log(f"  error reading {feed_label(feed)}: {e}")
        return None
    return None


def workday_local_facets(base):
    """Ask the board which location filters it has, and keep the ones near home or remote."""
    d = post_json(base + "/jobs", {"appliedFacets": {}, "limit": 1, "offset": 0, "searchText": ""})
    if d is None:
        return None
    picks = {}
    def walk(facets):
        for f in facets or []:
            param = f.get("facetParameter", "")
            for v in f.get("values", []) or []:
                if v.get("values"):
                    walk([v])
                elif v.get("id") and "location" in param.lower() or (v.get("id") and "remote" in param.lower()):
                    desc = v.get("descriptor", "")
                    if place_verdict(desc, False)[0]:
                        picks.setdefault(param, []).append(v["id"])
    walk(d.get("facets"))
    return picks


def workday_fetch(feed):
    base = f"https://{feed['host']}/wday/cxs/{feed['tenant']}/{feed['site']}"
    picks = workday_local_facets(base)
    if picks is None:
        return None
    seen, raw = set(), []
    def collect(body):
        for offset in range(0, 1000, 20):
            d = post_json(base + "/jobs", dict(body, limit=20, offset=offset))
            if d is None:
                break
            posts = d.get("jobPostings", [])
            for p in posts:
                path = p.get("externalPath")
                if path and path not in seen:
                    seen.add(path)
                    raw.append(p)
            if len(posts) < 20 or offset + 20 >= d.get("total", 0):
                break
    if picks:
        for param, ids in picks.items():
            collect({"appliedFacets": {param: ids}, "searchText": ""})
    else:
        for word in SETTINGS["big_board_search_words"]:
            collect({"appliedFacets": {}, "searchText": word})
    candidates = [p for p in raw if title_ok(p.get("title", ""))[0]]
    if picks:
        # The board already filtered these to nearby locations, so skip the per-job lookups (fewer requests = no blocking).
        out = []
        for p in candidates:
            loc = p.get("locationsText", "")
            several = bool(re.match(r"\d+ Locations", loc))
            j = job(p.get("title"), "Several locations near Atlanta, GA" if several else loc,
                    f"https://{feed['host']}/en-US/{feed['site']}{p['externalPath']}", workday_posted(p.get("postedOn", "")))
            if several:
                j["extra_note"] = "listed at several locations"
            if not place_verdict(j["location"], False)[0]:
                j["location"] = "Near Atlanta, GA"
            out.append(j)
        return out
    def detail(p):
        d = get_json(base + p["externalPath"], headers={"Accept": "application/json"})
        info = (d or {}).get("jobPostingInfo") or {}
        locs = [info.get("location") or p.get("locationsText", "")] + list(info.get("additionalLocations") or [])
        url = info.get("externalUrl") or f"https://{feed['host']}/en-US/{feed['site']}{p['externalPath']}"
        return job(p.get("title"), " / ".join(l for l in locs if l), url, info.get("startDate", ""), strip_html(info.get("jobDescription", "")),
                   (info.get("remoteType") or "").lower().startswith("remote"))
    with cf.ThreadPoolExecutor(3) as pool:
        return list(pool.map(detail, candidates))


def workday_posted(text):
    t = (text or "").lower()
    if "today" in t:
        return TODAY
    if "yesterday" in t:
        return (NOW.date() - dt.timedelta(days=1)).isoformat()
    m = re.search(r"(\d+)\+? days? ago", t)
    if m and "+" not in t:
        return (NOW.date() - dt.timedelta(days=int(m.group(1)))).isoformat()
    return ""


def phenom_page(feed, word, start):
    r = _request("GET", f"{feed['base']}/search-results", params={"keywords": word, "from": start, "s": 1})
    if r is None or r.status_code != 200:
        return None
    i = r.text.find('"eagerLoadRefineSearch"')
    if i < 0:
        return None
    try:
        data, _ = json.JSONDecoder().raw_decode(r.text, r.text.index("{", i))
    except Exception:
        return None
    return data


def phenom_fetch(feed):
    out, answered = {}, False
    for word in SETTINGS.get("career_site_search_words", ["Georgia"]):
        for start in range(0, 600, 10):
            d = phenom_page(feed, word, start)
            time.sleep(1)  # be gentle with the company's site
            if d is None:
                break
            answered = True
            jobs = (d.get("data") or {}).get("jobs") or []
            for j in jobs:
                if not title_ok(j.get("title", ""))[0]:
                    continue
                main_place = ", ".join(x for x in [j.get("city"), j.get("state")] if x)
                locs = [main_place] if main_place else (j.get("multi_location") or [])  # the job's own city first
                url = j.get("applyUrl") or f"{feed['base']}/job/{j.get('jobId')}"
                out[j.get("jobId") or url] = job(j.get("title"), " / ".join(locs), url, (j.get("postedDate") or "")[:10],
                                                 j.get("descriptionTeaser", ""), "remote" in (j.get("workplaceType") or "").lower())
            if len(jobs) < 10 or start + 10 >= (d.get("totalHits") or 0):
                break
    return list(out.values()) if answered else None


def jibe_fetch(feed):
    out, answered = {}, False
    for word in SETTINGS.get("career_site_search_words", ["Georgia"]) + ["Remote"]:
        for page in range(1, 11):
            d = get_json(f"{feed['base']}/api/jobs", params={"page": page, "limit": 100, "location": word})
            time.sleep(1)  # be gentle with the company's site
            if d is None:
                break
            answered = True
            items = d.get("jobs", [])
            for it in items:
                j = it.get("data", {})
                where = j.get("full_location") or ", ".join(x for x in [j.get("city"), j.get("state")] if x)
                text = strip_html(" ".join(str(j.get(k) or "") for k in ("description", "qualifications", "responsibilities")))
                out[j.get("req_id") or j.get("apply_url")] = job(j.get("title"), where, j.get("apply_url") or f"{feed['base']}/jobs/{j.get('req_id')}",
                                                                (j.get("posted_date") or "")[:10], text,
                                                                "remote" in (j.get("location_type") or "").lower())
            if len(items) < 100:
                break
    return list(out.values()) if answered else None


ICIMS_CARD = re.compile(r'<li class="iCIMS_JobCardItem">(.*?)</li>', re.S)


def icims_fetch(feed):
    out, seen = [], set()
    for page in range(SETTINGS.get("icims_max_pages", 40)):
        r = _request("GET", f"https://{feed['host']}/jobs/search", params={"ss": "1", "in_iframe": "1", "pr": str(page)})
        time.sleep(1)  # be gentle with the company's site
        if r is None or r.status_code != 200:
            return out if page else None
        new = 0
        for card in ICIMS_CARD.findall(r.text):
            link = re.search(r'<a href="([^"]+/jobs/(\d+)/[^"]+)"[^>]*class="iCIMS_Anchor"', card)
            if not link or link.group(2) in seen:
                continue
            seen.add(link.group(2))
            new += 1
            title = re.search(r"<h3[^>]*>(.*?)</h3>", card, re.S)
            loc = re.search(r'field-label">Job Locations?</span>\s*<span[^>]*>(.*?)</span>', card, re.S)
            when = re.search(r'title="(\d{1,2})/(\d{1,2})/(\d{4})', card)
            posted = f"{when.group(3)}-{int(when.group(1)):02d}-{int(when.group(2)):02d}" if when else ""
            where = strip_html(loc.group(1)) if loc else ""
            out.append(job(strip_html(title.group(1)) if title else "", where.replace(" | ", " / "),
                           link.group(1).replace("?in_iframe=1", "").replace("&in_iframe=1", ""), posted,
                           remote="remote" in where.lower()))
        if new == 0:
            break
    return out


def oracle_fetch(feed, words, limit=200):
    out, answered = {}, False
    for word in words:
        url = (f"https://{feed['host']}/hcmRestApi/resources/latest/recruitingCEJobRequisitions?onlyData=true"
               f"&expand=requisitionList.secondaryLocations&finder=findReqs;siteNumber={feed['site']},"
               f"keyword=%22{requests.utils.quote(word)}%22,limit={limit},sortBy=POSTING_DATES_DESC")
        d = get_json(url)
        if d is None:
            continue
        answered = True
        for item in d.get("items", []):
            for r in item.get("requisitionList", []):
                locs = [r.get("PrimaryLocation", "")] + [s.get("Name", "") for s in r.get("secondaryLocations", []) or []]
                out[r["Id"]] = job(r.get("Title"), " / ".join(l for l in locs if l),
                                   f"https://{feed['host']}/hcmUI/CandidateExperience/en/sites/{feed['site']}/job/{r['Id']}",
                                   (r.get("PostedDate") or "")[:10], r.get("ShortDescriptionStr", "") or "",
                                   (r.get("WorkplaceType") or "").lower().startswith("remote"))
    return list(out.values()) if answered else None


# ---------------------------------------------------------------- job search services (optional keys)

def aggregator_jobs():
    out = []
    key = None if os.environ.get("SKIP_SEARCH_SERVICES") == "yes" else os.environ.get("RAPIDAPI_KEY")
    if key:
        queries = SETTINGS["search_service_queries"]
        per_day = SETTINGS.get("jsearch_queries_per_day", 6)
        start = (NOW.date().toordinal() * per_day) % len(queries)
        todays = [queries[(start + i) % len(queries)] for i in range(min(per_day, len(queries)))]
        for q in todays:
            try:
                r = HTTP.get("https://jsearch.p.rapidapi.com/search-v2", timeout=30,
                             params={"query": q, "num_pages": "1", "date_posted": "week", "country": "us", "exclude_job_publishers": "BeBee,Jooble,Lensa,Talent.com,Jobright"},
                             headers={"X-RapidAPI-Key": key, "X-RapidAPI-Host": "jsearch.p.rapidapi.com"})
                data = r.json().get("data", []) if r.status_code == 200 else []
                if isinstance(data, dict):  # newer JSearch versions put the list under data.jobs
                    data = data.get("jobs", [])
                if r.status_code != 200:
                    log(f"  JSearch answered {r.status_code} for '{q}'")
            except Exception as e:
                log(f"  JSearch error: {e}")
                data = []
            for j in data:
                direct = [o for o in (j.get("apply_options") or []) if o.get("is_direct")]
                url = direct[0]["apply_link"] if direct else j.get("job_apply_link")
                where = j.get("job_location") or ", ".join(x for x in [j.get("job_city"), j.get("job_state")] if x)
                item = job(j.get("job_title"), where, url, (j.get("job_posted_at_datetime_utc") or "")[:10],
                           j.get("job_description", ""), j.get("job_is_remote"))
                item["company"] = j.get("employer_name") or "Unknown company"
                item["via"] = "" if direct or j.get("job_apply_is_direct") else (j.get("job_publisher") or "a job site")
                out.append(item)
        log(f"JSearch: {len(out)} jobs from {len(todays)} searches")
    app_id, app_key = os.environ.get("ADZUNA_APP_ID"), os.environ.get("ADZUNA_APP_KEY")
    if app_id and app_key:
        n = 0
        for what in SETTINGS["adzuna_searches"]:
            for where, dist in [("Kennesaw, GA", 80)]:
                d = get_json("https://api.adzuna.com/v1/api/jobs/us/search/1", params={
                    "app_id": app_id, "app_key": app_key, "what": what, "where": where, "distance": dist,
                    "max_days_old": 7, "results_per_page": 50, "content-type": "application/json"})
                for j in (d or {}).get("results", []):
                    item = job(j.get("title"), (j.get("location") or {}).get("display_name", ""), j.get("redirect_url"),
                               (j.get("created") or "")[:10], j.get("description", ""))
                    item["company"] = (j.get("company") or {}).get("display_name") or "Unknown company"
                    item["via"] = "Adzuna"
                    out.append(item)
                    n += 1
        log(f"Adzuna: {n} jobs")
    return out


# ---------------------------------------------------------------- filters

STATES = {"AL": "alabama", "AK": "alaska", "AZ": "arizona", "AR": "arkansas", "CA": "california", "CO": "colorado", "CT": "connecticut",
          "DE": "delaware", "DC": "district of columbia", "FL": "florida", "GA": "georgia", "HI": "hawaii", "ID": "idaho", "IL": "illinois",
          "IN": "indiana", "IA": "iowa", "KS": "kansas", "KY": "kentucky", "LA": "louisiana", "ME": "maine", "MD": "maryland",
          "MA": "massachusetts", "MI": "michigan", "MN": "minnesota", "MS": "mississippi", "MO": "missouri", "MT": "montana",
          "NE": "nebraska", "NV": "nevada", "NH": "new hampshire", "NJ": "new jersey", "NM": "new mexico", "NY": "new york",
          "NC": "north carolina", "ND": "north dakota", "OH": "ohio", "OK": "oklahoma", "OR": "oregon", "PA": "pennsylvania",
          "RI": "rhode island", "SC": "south carolina", "SD": "south dakota", "TN": "tennessee", "TX": "texas", "UT": "utah",
          "VT": "vermont", "VA": "virginia", "WA": "washington", "WV": "west virginia", "WI": "wisconsin", "WY": "wyoming"}
NAME_TO_STATE = {v: k for k, v in STATES.items()}

_gc = geonamescache.GeonamesCache(min_city_population=1000)
CITIES = {}
for c in _gc.get_cities().values():
    if c["countrycode"] == "US":
        nm = c["name"].lower().replace("saint ", "st ").replace(".", "")
        key = (c["admin1code"], nm)
        if key not in CITIES or c["population"] > CITIES[key][2]:
            CITIES[key] = (c["latitude"], c["longitude"], c["population"])
BIGGEST = {}
for (st, nm), (_, _, pop) in CITIES.items():
    if nm not in BIGGEST or pop > CITIES[(BIGGEST[nm], nm)][2]:
        BIGGEST[nm] = st
HOME = (SETTINGS["home"]["latitude"], SETTINGS["home"]["longitude"])
MAX_MILES = SETTINGS["home"]["max_miles"]
NEAR_GA = {name for (st, name), (la, lo, _) in CITIES.items() if st == "GA"}
FOREIGN = re.compile(r"\b(canada|united kingdom|\buk\b|india|london|toronto|mexico|philippines|ireland|germany|poland|brazil|singapore|australia|hong kong|japan|france|spain|netherlands|luxembourg|switzerland|israel|costa rica|colombia|argentina|china|emea|apac|latam)\b", re.I)
REMOTE = re.compile(r"\b(remote|work from home|work-from-home|wfh|virtual|anywhere|telecommut)", re.I)


def miles(a, b):
    la1, lo1, la2, lo2 = map(math.radians, (*a, *b))
    h = math.sin((la2 - la1) / 2) ** 2 + math.cos(la1) * math.cos(la2) * math.sin((lo2 - lo1) / 2) ** 2
    return 3958.8 * 2 * math.asin(math.sqrt(h))


def find_city(text, states):
    words = re.findall(r"[a-z]+", text.lower().replace("saint ", "st ").replace(".", ""))
    for n in (3, 2, 1):
        for i in range(len(words) - n + 1):
            nm = " ".join(words[i:i + n])
            for st in states:
                if (st, nm) in CITIES:
                    return st, nm, CITIES[(st, nm)]
    return None


def place_verdict(location, remote_flag):
    """Return (keep, label) for a job's location text."""
    parts = [p for p in re.split(r"\s*(?:/|;|\||\n| or )\s*", location or "") if p.strip()] or [""]
    best = None
    for part in parts:
        states = set(re.findall(r"\b([A-Z]{2})\b", part)) & set(STATES)
        low = part.lower()
        for name, abbr in NAME_TO_STATE.items():
            if re.search(r"\b" + name + r"\b", low):
                states.add(abbr)
        hit = find_city(part, states) if states else None
        if not hit and not states and not FOREIGN.search(part):
            hit = find_city(part, ["GA"]) if any(w in NEAR_GA for w in re.findall(r"[a-z]+", low) if len(w) > 4) else None
            if hit and BIGGEST.get(hit[1]) != "GA":
                hit = None  # "Dallas" alone means Dallas, Texas, not Dallas, Georgia
        if hit:
            st, nm, (la, lo, _) = hit
            d = miles(HOME, (la, lo))
            if d <= MAX_MILES:
                return True, f"{nm.title()}, {st} ({round(d)} miles away)"
        elif "GA" in states and not REMOTE.search(part):
            best = best or (True, "Georgia (city not listed)")
        if REMOTE.search(part) and not FOREIGN.search(part):
            only_states = states - {"GA"}
            if not only_states or "united states" in low or " us" in f" {low}":
                best = (True, "Remote")
    if remote_flag and not best and not FOREIGN.search(location or "") and not (re.findall(r"\b([A-Z]{2})\b", location or "") and not REMOTE.search(location or "")):
        best = (True, "Remote")
    return best or (False, "")


def compile_list(words):
    return re.compile(r"\b(?:" + "|".join(words) + r")\b", re.I)


INCLUDE = compile_list(SETTINGS["title_must_match_one_of"])
EXCLUDE = compile_list(SETTINGS["title_must_not_contain"])
BAD_TEXT = compile_list(SETTINGS["description_must_not_contain"])
YEARS = re.compile(r"(\d{1,2})\s*(?:\+|plus)?\s*(?:-|–|to|or more)?\s*(?:\d{1,2})?\s*\+?\s*(?:years?|yrs?)\b(?:[^.]{0,80}?)\bexperience", re.I)


def title_ok(title):
    if not INCLUDE.search(title or ""):
        return False, "title"
    if EXCLUDE.search(title or ""):
        return False, "title"
    return True, ""


def years_asked(text):
    nums = [int(m.group(1)) for m in YEARS.finditer(text or "") if 0 < int(m.group(1)) <= 15]
    return min(nums) if nums else None


def judge(j):
    ok, _ = title_ok(j["title"])
    if not ok:
        return None
    keep, where = place_verdict(j["location"], j.get("remote"))
    if not keep:
        return None
    desc = j.get("description", "")
    if BAD_TEXT.search(desc) or BAD_TEXT.search(j["title"]):
        return None
    yrs = years_asked(desc)
    if yrs is not None and yrs > SETTINGS["max_years_experience_asked"]:
        return None
    notes = [j["extra_note"]] if j.get("extra_note") else []
    if yrs:
        notes.append(f"asks for {yrs}+ year{'s' if yrs > 1 else ''} of experience")
    if j.get("via"):
        notes.append(f"link goes through {j['via']}")
    return {"where": where, "notes": notes}


# ---------------------------------------------------------------- main

def norm(s):
    return re.sub(r"[^a-z0-9]+", " ", (s or "").lower()).strip()


def main():
    companies = read_companies()
    sources = update_sources(companies)

    work = [(c["name"], f) for c in companies for f in sources.get(c["name"], {}).get("feeds", [])]
    unique_work, seen_feeds = [], set()
    for name, f in work:
        k = json.dumps(f, sort_keys=True)
        if k not in seen_feeds:
            seen_feeds.add(k)
            unique_work.append((name, f))
    log(f"Reading {len(unique_work)} job boards")
    READ_DEADLINE[0] = time.time() + SETTINGS.get("reading_minutes_per_run", 25) * 60
    found = []
    status = {}
    failed_today = set()
    with cf.ThreadPoolExecutor(16) as pool:
        results = pool.map(lambda w: fetch_feed(w[1]), unique_work)
        for (name, f), jobs in zip(unique_work, results):
            src = sources[name]
            if jobs is None:
                failed_today.add(name)
                if not (f.get("host") and _cluster("https://" + f["host"]) in BLOCKED):
                    src["failures"] = src.get("failures", 0) + 1
                status[name] = "board did not answer today"
                if src["failures"] >= 5:
                    src["feeds"], src["checked"] = [], "2000-01-01"  # look for the board again tomorrow
                continue
            src["failures"] = 0
            kept = 0
            for j in jobs:
                v = judge(j)
                if v:
                    j.update(v, company=name, via="")
                    found.append(j)
                    kept += 1
            status[name] = f"{len(jobs)} open jobs, {kept} matched"
    by_feed = {json.dumps(f, sort_keys=True): status.get(name) for name, f in unique_work}
    for c in companies:
        for f in sources.get(c["name"], {}).get("feeds", []):
            if c["name"] not in status and by_feed.get(json.dumps(f, sort_keys=True)):
                status[c["name"]] = "same job board as another company on the list"
    (DATA / "sources.json").write_text(json.dumps(sources, indent=1, sort_keys=True))

    agg = aggregator_jobs()
    agg_kept = 0
    for j in agg:
        v = judge(j)
        if v:
            j.update(v)
            found.append(j)
            agg_kept += 1
    log(f"Matched {len(found)} jobs ({agg_kept} from job search services)")

    # remember jobs
    path = DATA / "jobs.json"
    store = json.loads(path.read_text()) if path.exists() else {}
    first_run = not store
    by_key = {}
    for j in found:
        if not j.get("url"):
            continue
        key = norm(j["company"]) + "|" + norm(j["title"]) + "|" + norm(j["where"])
        if key in by_key and not by_key[key].get("via"):
            continue
        by_key[key] = j
    for key, j in by_key.items():
        old = store.get(key, {})
        store[key] = {"title": j["title"], "company": j["company"], "where": j["where"], "url": j["url"], "posted": j.get("posted", ""),
                      "notes": j["notes"], "first_seen": old.get("first_seen") or ("start" if first_run else TODAY), "last_seen": TODAY}
    answered_today = {name for name, st in status.items() if "matched" in st}
    store = {k: v for k, v in store.items()
             if k in by_key or v["company"] not in answered_today}  # its board answered and no longer lists it (or it no longer fits)
    for v in store.values():
        if v["company"] in failed_today:
            v["last_seen"] = TODAY  # its board didn't answer today, so don't treat its jobs as closed
    # drop jobs that have been gone for a few days (closed or filled)
    cutoff = (NOW.date() - dt.timedelta(days=SETTINGS.get("forget_after_missing_days", 3))).isoformat()
    store = {k: v for k, v in store.items() if v["last_seen"] >= cutoff}
    path.write_text(json.dumps(store, indent=1, sort_keys=True))

    write_pages(store, companies, sources, status, len(agg), agg_kept)
    (DATA / "last_run.txt").write_text("\n".join(LOG) + "\n")


# ---------------------------------------------------------------- pages

CSS = """body{font-family:system-ui,-apple-system,Segoe UI,sans-serif;max-width:46rem;margin:0 auto;padding:1rem;line-height:1.5;color:#1a1a1a;background:#fff}
a{color:#0645ad}h1{font-size:1.6rem}h2{margin-top:2rem;border-bottom:2px solid #ddd}h3{font-size:1.1rem;margin:1.2rem 0 0}
p.meta{margin:.1rem 0;color:#333}@media (prefers-color-scheme:dark){body{background:#111;color:#eee}a{color:#8ab4f8}p.meta{color:#ccc}h2{border-color:#444}}"""


def page(title, body):
    return f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>{html.escape(title)}</title><style>{CSS}</style></head>
<body><main>
{body}
</main></body></html>
"""


def fmt_day(iso):
    try:
        d = dt.date.fromisoformat(iso[:10])
        return d.strftime("%B %-d, %Y")
    except Exception:
        return ""


def job_html(j):
    e = html.escape
    bits = [e(j["company"]), e(j["where"])]
    if j.get("posted") and fmt_day(j["posted"]):
        bits.append("posted " + fmt_day(j["posted"]))
    if j["first_seen"] not in ("start", TODAY):
        bits.append("first seen " + fmt_day(j["first_seen"]))
    note = f'<p class="meta">Note: {e("; ".join(j["notes"]))}.</p>' if j["notes"] else ""
    return f'<h3><a href="{e(j["url"])}">{e(j["title"])}</a></h3>\n<p class="meta">{". ".join(bits)}.</p>{note}'


def write_pages(store, companies, sources, status, agg_total, agg_kept):
    jobs = sorted(store.values(), key=lambda j: (j["company"].lower(), j["title"].lower()))
    week_ago = (NOW.date() - dt.timedelta(days=7)).isoformat()
    new = [j for j in jobs if j["first_seen"] == TODAY]
    week = [j for j in jobs if j["first_seen"] not in ("start", TODAY) and j["first_seen"] >= week_ago]
    older = [j for j in jobs if j not in new and j not in week]
    with_board = sum(1 for c in companies if sources.get(c["name"], {}).get("feeds"))
    when = NOW.strftime("%A, %B %-d at %-I:%M %p")
    parts = [f"<h1>Job Tracker</h1>",
             f"<p>Updated {when} Eastern. {len(new)} new today, {len(jobs)} open in all. "
             f"Checked {with_board} company job boards"
             + (f" and job search services" if agg_total else "") +
             f'. <a href="companies.html">See which companies are checked</a>.</p>']
    sections = [("New today", new), ("New this week", week),
                ("Still open, found earlier" if any(j["first_seen"] != "start" for j in older) else "Open when the tracker started", older)]
    for heading, group in sections:
        parts.append(f"<h2>{heading} ({len(group)})</h2>")
        if group:
            parts += [job_html(j) for j in group]
        else:
            parts.append("<p>None.</p>")
    (ROOT / "index.html").write_text(page("Job Tracker", "\n".join(parts)))

    rows = [f"<h1>Companies checked</h1>",
            f"<p>{with_board} of {len(companies)} companies have a job board the tracker can read. "
            "Companies without one can still show up through job search services. "
            '<a href="index.html">Back to jobs</a>.</p>', "<h2>Job board found</h2>", "<ul>"]
    for c in companies:
        feeds = sources.get(c["name"], {}).get("feeds", [])
        if feeds:
            rows.append(f"<li>{html.escape(c['name'])}: {html.escape(status.get(c['name'], 'not read today'))}.</li>")
    rows += ["</ul>", "<h2>No job board found yet</h2>", "<ul>"]
    for c in companies:
        if not sources.get(c["name"], {}).get("feeds"):
            rows.append(f"<li>{html.escape(c['name'])}</li>")
    rows.append("</ul>")
    (ROOT / "companies.html").write_text(page("Companies checked", "\n".join(rows)))


if __name__ == "__main__":
    main()
