#!/usr/bin/env python3
"""
Automated VOD source discoverer:
1. Crawl https://zoo.ink/tvbox.html -> extract TVBox single/multi-repo subscription URLs ->
   fetch with TVBox UA (okhttp/3.15) -> extract all HTTP(S) MacCMS VOD sources.
2. Query GitHub Search API for TVBox/VOD repositories pushed within the last 180 days ->
   fetch JSON configs via raw.githubusercontent.com / fastly.jsdelivr.net / gh-proxy fallback ->
   extract all HTTP(S) MacCMS VOD sources.
"""

from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
import html as html_lib
import json
import re
import ssl
from typing import Any, Dict, List, Optional, Set, Tuple
from urllib.parse import quote, urlparse
from urllib.request import Request, urlopen


ZOO_URL = "https://zoo.ink/tvbox.html"
TVBOX_UA = "okhttp/3.15"
BROWSER_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"

_SSL_CTX = ssl.create_default_context()
_SSL_CTX.check_hostname = False
_SSL_CTX.verify_mode = ssl.CERT_NONE

_SKIP_HOST_KEYWORDS = (
    "zoo.ink", "qq.com", "bilibili.com", "baidu.com", "alicdn.com",
    "w.org", "wordpress.org", "gravatar.com", "google.com", "googleapis.com",
    "cdnjs.cloudflare.com", "bootcdn.net", "unpkg.com", "github.com",
)
_SKIP_EXTS = (
    ".png", ".jpg", ".jpeg", ".gif", ".webp", ".svg", ".ico",
    ".css", ".js", ".woff", ".woff2", ".ttf", ".apk", ".exe", ".zip", ".rar", ".mp4", ".mp3",
)
_ADULT_KEYWORDS = (
    "18+", "成人", "伦理", "色情", "福利", "麻豆", "av", "jav", "porn", "sex", "91", "18x",
    "草榴", "香蕉", "黄瓜", "三级", "情色", "午夜", "理论", "里番", "无码", "有码", "偷拍",
    "自拍", "乱伦", "丝袜", "制服", "激情", "诱惑", "女优", "涩", "黄片", "禁片", "抖阴",
    "快猫", "杏吧", "森林", "鲨鱼", "老鸭", "番号", "肉番", "hentai", "nsfw", "xxx", "erotic",
    "155api", "155资源", "玉兔", "apiyutu", "辣椒", "apilj", "黑料", "heiliao", "吃瓜",
    "jkun", "hsck", "lebo", "乐播", "sezy", "caoliu",
    "jingpinx", "msnii", "美少女", "桃花资源", "thzy", "小鸡资源", "xiaojizy",
    "滴滴资源", "didizy", "大地资源", "dadizy", "色猫", "semao",
)
_COMMON_REPO_FILES = (
    "LunaTV-config.json", "config.json", "sources.json", "sites.json",
    "api.json", "tv.json", "tvbox.json", "m.json", "box.json", "jsm.json",
    "vod.json", "dc.json", "duo.json", "xiaosa/api.json", "fty.json", "README.md",
)
# Curated open-source pure-CMS (LibreTV / LunaTV / MoonTV / ZY-Player) GitHub config feeds
_COMMUNITY_CMS_FEEDS = (
    ("hafrey1", "LunaTV-config", "main", "LunaTV-config.json"),
    ("hafrey1", "LunaTV-config", "main", "jingjian.json"),
    ("LibreSpark", "LibreTV", "main", "js/config.js"),
    ("senshinya", "MoonTV", "main", "config.json"),
)


def _http_get_text(url: str, ua: str = TVBOX_UA, timeout: float = 7.0, max_bytes: int = 2 * 1024 * 1024) -> Optional[str]:
    req = Request(
        url,
        headers={
            "User-Agent": ua,
            "Accept": "application/json, text/plain, text/html, */*",
        },
        method="GET",
    )
    try:
        with urlopen(req, timeout=timeout, context=_SSL_CTX) as resp:
            code = getattr(resp, "status", 200)
            if code < 200 or code >= 300:
                return None
            raw = resp.read(max_bytes)
            return raw.decode("utf-8", errors="ignore")
    except Exception:
        return None


def _strip_json_comments(text: str) -> str:
    # Remove /* ... */ and full-line // comments without breaking https://
    text = re.sub(r"/\*.*?\*/", "", text, flags=re.DOTALL)
    text = re.sub(r"(?m)^\s*//.*$", "", text)
    return text.lstrip("\ufeff").strip()


def _parse_json_loose(text: str) -> Optional[Any]:
    cleaned = _strip_json_comments(text)
    if not cleaned:
        return None
    # Sometimes TVBox configs have trailing garbage or leading non-JSON bytes
    start = cleaned.find("{")
    end = cleaned.rfind("}")
    if start < 0 or end <= start:
        return None
    snippet = cleaned[start : end + 1]
    try:
        return json.loads(snippet)
    except Exception:
        # Remove trailing commas before } or ]
        snippet2 = re.sub(r",\s*([}\]])", r"\1", snippet)
        try:
            return json.loads(snippet2)
        except Exception:
            return None


def _looks_adult(name: str, url: str) -> bool:
    low = f"{name} {url}".lower()
    if any(kw in low for kw in _ADULT_KEYWORDS):
        return True
    # Also skip pure MV / music non-VOD junk sites during discovery
    if any(jk in low for jk in ("明星mv", "明星┃mv", "mv_vod", "音乐mv", "music_mv", "ktv_vod")):
        return True
    return False


def _normalize_api_url(url: str) -> str:
    u = url.strip()
    if u.endswith("?ac=list"):
        u = u[: -len("?ac=list")]
    # Strip non-m3u8 `/from/xxx` filters (e.g. /from/jinyingyun) so direct m3u8 lines are included
    m = re.search(r"/from/([^/]+)", u, flags=re.IGNORECASE)
    if m and "m3u8" not in m.group(1).lower():
        u = re.sub(r"/from/[^/]+", "", u, flags=re.IGNORECASE)
    return u


def _make_source_key(raw_key: str, api_url: str) -> str:
    k = re.sub(r"[^a-zA-Z0-9_]+", "_", (raw_key or "").strip()).strip("_").lower()
    if k and len(k) >= 2:
        return k[:28]
    host = urlparse(api_url).netloc.lower()
    host = re.sub(r"^www\.", "", host)
    return re.sub(r"[^a-zA-Z0-9_]+", "_", host).strip("_")[:28] or "vod_src"


def extract_cms_sources_from_config(text: str) -> Tuple[List[Dict[str, Any]], List[str]]:
    """
    Parse TVBox / LibreTV / MoonTV / LunaTV / ZY-Player configs OR plain Markdown/TXT lists.
    Returns (cms_sources, sub_repo_urls).
    Only extracts HTTP(S) MacCMS-compatible VOD sources (type 0/1 or /provide/vod/ or /inc/apijson.php).
    """
    sub_urls: List[str] = []
    sources: List[Dict[str, Any]] = []
    seen_apis: Set[str] = set()

    def _add_source(raw_key: str, raw_name: str, api: str, hdrs: Any = None) -> None:
        api = (api or "").strip()
        if not api.startswith(("http://", "https://")):
            return
        if api.lower().endswith((".js", ".py", ".jar", ".html", ".htm")):
            return
        norm_api = _normalize_api_url(api)
        norm_key = norm_api.rstrip("/").lower()
        if norm_key in seen_apis:
            return
        name = re.sub(r"^[\s\W_]+", "", (raw_name or "").strip()) or urlparse(norm_api).netloc
        if _looks_adult(name, norm_api):
            return
        seen_apis.add(norm_key)
        key = _make_source_key(raw_key, norm_api)
        sources.append({"key": key, "name": name[:36], "api_url": norm_api, "headers": hdrs if isinstance(hdrs, dict) else {}})

    obj = _parse_json_loose(text)
    if isinstance(obj, dict):
        # 1. TVBox multi-repo: "urls" and "storeHouse"
        for multi_field in ("urls", "storeHouse"):
            arr = obj.get(multi_field)
            if isinstance(arr, list):
                for entry in arr:
                    if isinstance(entry, dict):
                        u = str(entry.get("url") or entry.get("sourceUrl") or "").strip()
                        n = str(entry.get("name") or entry.get("sourceName") or "")
                        if u.startswith(("http://", "https://")) and not _looks_adult(n, u):
                            sub_urls.append(u)

        # 2. LibreTV / MoonTV / LunaTV format: {"api_site": {"key": {"api": "...", "name": "..."}}}
        api_site = obj.get("api_site")
        if isinstance(api_site, dict):
            for k, v in api_site.items():
                if isinstance(v, dict):
                    _add_source(str(k), str(v.get("name") or k), str(v.get("api") or v.get("api_url") or ""), v.get("headers"))

        # 3. TVBox & ZY-Player format: {"sites": [...]} or {"sites": {"data": [...]}}
        sites = obj.get("sites")
        if isinstance(sites, dict) and isinstance(sites.get("data"), list):
            sites = sites["data"]
        if isinstance(sites, list):
            for s in sites:
                if not isinstance(s, dict):
                    continue
                api = str(s.get("api") or s.get("api_url") or "").strip()
                if not api.startswith(("http://", "https://")):
                    continue
                stype = s.get("type", 1)
                low_api = api.lower()
                is_cms = (stype in (0, 1, "0", "1")) or ("provide/vod" in low_api) or ("apijson.php" in low_api)
                if not is_cms:
                    continue
                _add_source(str(s.get("key") or ""), str(s.get("name") or ""), api, s.get("header") or s.get("headers"))

    # 4. Universal regex fallback for Markdown tables, JS configs, and plain TXT lists
    if not sources:
        pattern = r"https?://[^\s\"'<>`()\[\],;]+(?:/api\.php/provide/vod(?:/at/json)?/?|/inc/apijson\.php/?)"
        for m in re.findall(pattern, text or "", flags=re.IGNORECASE):
            _add_source("", urlparse(m).netloc, m)

    return sources, sub_urls


def extract_candidate_urls_from_zoo_html(html_text: str) -> List[str]:
    unescaped = html_lib.unescape(html_text or "")
    raw_urls = re.findall(r"https?://[^\s\"'<>`()\[\]]+", unescaped)
    seen: Set[str] = set()
    out: List[str] = []
    for u in raw_urls:
        u = u.rstrip(".,;:")
        low = u.lower()
        host = urlparse(low).netloc
        path = urlparse(low).path
        if not host:
            continue
        if any(sk in host for sk in _SKIP_HOST_KEYWORDS):
            continue
        if path.endswith(_SKIP_EXTS):
            continue
        if _looks_adult("", u):
            continue
        if u not in seen:
            seen.add(u)
            out.append(u)
    return out


def _fetch_configs_batch(urls: List[str], max_configs: int = 35, follow_multi: bool = True) -> List[Dict[str, Any]]:
    discovered: Dict[str, Dict[str, Any]] = {}
    sub_queue: List[str] = []
    visited: Set[str] = set()

    def _fetch_one(u: str) -> Tuple[List[Dict[str, Any]], List[str]]:
        txt = _http_get_text(u, ua=TVBOX_UA, timeout=6.5)
        if not txt:
            return [], []
        return extract_cms_sources_from_config(txt)

    batch = [u for u in urls if u not in visited][:max_configs]
    visited.update(batch)
    with ThreadPoolExecutor(max_workers=8, thread_name_prefix="cfg-fetch") as pool:
        for f in as_completed([pool.submit(_fetch_one, u) for u in batch]):
            try:
                srcs, subs = f.result()
                for s in srcs:
                    discovered.setdefault(s["api_url"].lower(), s)
                sub_queue.extend(subs)
            except Exception:
                pass

    # Follow 1 level of multi-repo ("urls") if found
    if follow_multi and sub_queue:
        sub_batch = [u for u in sub_queue if u not in visited][:16]
        visited.update(sub_batch)
        with ThreadPoolExecutor(max_workers=6, thread_name_prefix="sub-fetch") as pool:
            for f in as_completed([pool.submit(_fetch_one, u) for u in sub_batch]):
                try:
                    srcs, _ = f.result()
                    for s in srcs:
                        discovered.setdefault(s["api_url"].lower(), s)
                except Exception:
                    pass

    return list(discovered.values())


def discover_from_zoo(url: str = ZOO_URL) -> Dict[str, Any]:
    """Crawl https://zoo.ink/tvbox.html and extract all MacCMS VOD sources."""
    html_text = _http_get_text(url, ua=BROWSER_UA, timeout=10.0)
    if not html_text:
        return {"ok": False, "error": f"无法访问 {url}", "config_urls": 0, "sources": []}
    cand_urls = extract_candidate_urls_from_zoo_html(html_text)
    sources = _fetch_configs_batch(cand_urls, max_configs=36, follow_multi=True)
    return {
        "ok": True,
        "config_urls": len(cand_urls),
        "sources": sources,
    }


def _fetch_github_raw(owner: str, repo: str, branch: str, path: str) -> Optional[str]:
    candidates = [
        f"https://raw.githubusercontent.com/{owner}/{repo}/{branch}/{path}",
        f"https://fastly.jsdelivr.net/gh/{owner}/{repo}@{branch}/{path}",
        f"https://gh-proxy.com/https://raw.githubusercontent.com/{owner}/{repo}/{branch}/{path}",
    ]
    for u in candidates:
        txt = _http_get_text(u, ua=TVBOX_UA, timeout=5.5)
        if txt and ("{" in txt or "provide/vod" in txt):
            return txt
    return None


def discover_from_github_recent(days: int = 180, max_repos: int = 35, max_sources: int = 150, page: int = 1) -> Dict[str, Any]:
    """Search curated pure-CMS feeds (LunaTV/LibreTV/MoonTV) + GitHub repos updated within `days` days."""
    since = (datetime.now(timezone.utc) - timedelta(days=days)).strftime("%Y-%m-%d")
    discovered: Dict[str, Dict[str, Any]] = {}
    repos_checked = 0

    # Stage 0: Pull curated open-source pure-CMS config feeds first (high hit-rate, immune to GitHub search rate limit)
    if page == 1:
        with ThreadPoolExecutor(max_workers=4, thread_name_prefix="cms-feeds") as pool:
            futs = [pool.submit(_fetch_github_raw, o, r, b, p) for o, r, b, p in _COMMUNITY_CMS_FEEDS]
            for f in as_completed(futs):
                repos_checked += 1
                try:
                    txt = f.result()
                    if txt:
                        srcs, _ = extract_cms_sources_from_config(txt)
                        for s in srcs:
                            if len(discovered) < max_sources:
                                discovered.setdefault(s["api_url"].rstrip("/").lower(), s)
                except Exception:
                    pass

    queries = [
        f"libretv config pushed:>={since}",
        f"moontv config pushed:>={since}",
        f"lunatv config pushed:>={since}",
        f"zyplayer sites pushed:>={since}",
        f"provide/vod json pushed:>={since}",
        f"tvbox json vod pushed:>={since}",
    ]
    repos: List[Tuple[str, str, str]] = []  # (owner, name, default_branch)
    seen_repos: Set[str] = set()

    for q in queries:
        if len(discovered) >= max_sources or len(repos) >= max_repos:
            break
        api = f"https://api.github.com/search/repositories?q={quote(q)}&sort=updated&order=desc&per_page=15&page={max(1, page)}"
        txt = _http_get_text(api, ua=BROWSER_UA, timeout=8.0)
        if not txt:
            continue
        try:
            data = json.loads(txt)
            for item in data.get("items", []):
                full = item.get("full_name", "")
                if not full or "/" not in full or full in seen_repos:
                    continue
                if _looks_adult(full + " " + (item.get("description") or ""), ""):
                    continue
                seen_repos.add(full)
                owner, name = full.split("/", 1)
                branch = item.get("default_branch") or "main"
                repos.append((owner, name, branch))
                if len(repos) >= max_repos:
                    break
        except Exception:
            continue

    def _scan_repo(repo_info: Tuple[str, str, str]) -> List[Dict[str, Any]]:
        owner, name, branch = repo_info
        found: List[Dict[str, Any]] = []
        scan_paths: List[str] = []
        listing = _http_get_text(
            f"https://api.github.com/repos/{owner}/{name}/contents",
            ua=BROWSER_UA,
            timeout=6.0,
        )
        if listing:
            try:
                entries = json.loads(listing)
                if isinstance(entries, list):
                    for e in entries:
                        if isinstance(e, dict) and e.get("type") == "file":
                            p = str(e.get("path") or "")
                            pl = p.lower()
                            if (pl.endswith((".json", ".txt")) or pl == "readme.md") and not pl.startswith("package"):
                                scan_paths.append(p)
            except Exception:
                pass
        if not scan_paths:
            scan_paths = list(_COMMON_REPO_FILES[:8])

        for p in scan_paths[:6]:
            txt = _fetch_github_raw(owner, name, branch, p)
            if not txt:
                continue
            srcs, _ = extract_cms_sources_from_config(txt)
            found.extend(srcs)
            if len(found) >= 50:
                break
        return found

    # Process in small batches so we stop immediately once max_sources is reached
    batch_size = 5
    for idx in range(0, len(repos), batch_size):
        if len(discovered) >= max_sources:
            break
        batch = repos[idx : idx + batch_size]
        with ThreadPoolExecutor(max_workers=5, thread_name_prefix="gh-scan") as pool:
            for f in as_completed([pool.submit(_scan_repo, r) for r in batch]):
                repos_checked += 1
                try:
                    for s in f.result():
                        if len(discovered) >= max_sources:
                            break
                        discovered.setdefault(s["api_url"].rstrip("/").lower(), s)
                except Exception:
                    pass
                if len(discovered) >= max_sources:
                    break

    return {
        "ok": True,
        "since": since,
        "repos_checked": repos_checked,
        "capped": len(discovered) >= max_sources,
        "sources": list(discovered.values())[:max_sources],
    }


def discover_from_remote_urls(urls: List[str], include_community_feeds: bool = True, max_sources: int = 150) -> Dict[str, Any]:
    """v2.4: Sync sources from curated community pure-CMS feeds + user-configured remote subscription URLs."""
    discovered: Dict[str, Dict[str, Any]] = {}
    clean_urls = [str(u).strip() for u in (urls or []) if str(u).strip().startswith(("http://", "https://"))]

    if include_community_feeds:
        with ThreadPoolExecutor(max_workers=4, thread_name_prefix="sync-feeds") as pool:
            futs = [pool.submit(_fetch_github_raw, o, r, b, p) for o, r, b, p in _COMMUNITY_CMS_FEEDS]
            for f in as_completed(futs):
                try:
                    txt = f.result()
                    if txt:
                        srcs, _ = extract_cms_sources_from_config(txt)
                        for s in srcs:
                            if len(discovered) < max_sources:
                                discovered.setdefault(s["api_url"].rstrip("/").lower(), s)
                except Exception:
                    pass

    if clean_urls:
        custom_srcs = _fetch_configs_batch(clean_urls, max_configs=len(clean_urls), follow_multi=True)
        for s in custom_srcs:
            if len(discovered) < max_sources:
                discovered.setdefault(s["api_url"].rstrip("/").lower(), s)

    return {
        "ok": True,
        "custom_urls": len(clean_urls),
        "sources": list(discovered.values())[:max_sources],
    }
