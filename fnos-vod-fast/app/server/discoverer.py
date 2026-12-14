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
)
_COMMON_REPO_FILES = (
    "api.json", "tv.json", "tvbox.json", "m.json", "box.json", "jsm.json",
    "config.json", "vod.json", "dc.json", "duo.json", "xiaosa/api.json", "fty.json",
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
    return any(kw in low for kw in _ADULT_KEYWORDS)


def _normalize_api_url(url: str) -> str:
    u = url.strip()
    if u.endswith("?ac=list"):
        u = u[: -len("?ac=list")]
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
    Parse a TVBox config JSON text.
    Returns (cms_sources, sub_repo_urls).
    Only extracts HTTP(S) MacCMS-compatible VOD sources (type 0/1 or /provide/vod/).
    """
    obj = _parse_json_loose(text)
    if not isinstance(obj, dict):
        return [], []

    sub_urls: List[str] = []
    if isinstance(obj.get("urls"), list):
        for entry in obj["urls"]:
            if isinstance(entry, dict):
                u = str(entry.get("url") or "").strip()
                if u.startswith(("http://", "https://")) and not _looks_adult(str(entry.get("name") or ""), u):
                    sub_urls.append(u)

    sources: List[Dict[str, Any]] = []
    sites = obj.get("sites")
    if isinstance(sites, list):
        for s in sites:
            if not isinstance(s, dict):
                continue
            api = str(s.get("api") or s.get("api_url") or "").strip()
            if not api.startswith(("http://", "https://")):
                continue
            stype = s.get("type", 1)
            # Only keep standard CMS JSON/XML VOD APIs (not jar/csp/js spiders)
            is_cms = (stype in (0, 1, "0", "1")) or ("provide/vod" in api.lower())
            if not is_cms:
                continue
            if api.lower().endswith((".js", ".py", ".jar", ".html", ".htm")):
                continue
            name = str(s.get("name") or "").strip()
            # Clean decorative emojis/prefixes lightly
            name = re.sub(r"^[\s\W_]+", "", name) or urlparse(api).netloc
            if _looks_adult(name, api):
                continue
            norm_api = _normalize_api_url(api)
            key = _make_source_key(str(s.get("key") or ""), norm_api)
            hdrs = s.get("header") or s.get("headers") or {}
            if not isinstance(hdrs, dict):
                hdrs = {}
            sources.append({"key": key, "name": name[:36], "api_url": norm_api, "headers": hdrs})

    # Fallback: regex scan for bare /api.php/provide/vod URLs if JSON had none
    if not sources:
        for m in re.findall(r"https?://[^\s\"'<>]+/api\.php/provide/vod/?", text, flags=re.IGNORECASE):
            norm_api = _normalize_api_url(m)
            if _looks_adult("", norm_api):
                continue
            key = _make_source_key("", norm_api)
            sources.append({"key": key, "name": urlparse(norm_api).netloc, "api_url": norm_api, "headers": {}})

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


def discover_from_github_recent(days: int = 180, max_repos: int = 30, max_sources: int = 100, page: int = 1) -> Dict[str, Any]:
    """Search GitHub for TVBox/VOD repos updated within the last `days` days and stop once `max_sources` reached."""
    since = (datetime.now(timezone.utc) - timedelta(days=days)).strftime("%Y-%m-%d")
    queries = [
        f"tvbox pushed:>={since}",
        f"tvbox json vod pushed:>={since}",
        f"maccms vod api pushed:>={since}",
    ]
    repos: List[Tuple[str, str, str]] = []  # (owner, name, default_branch)
    seen_repos: Set[str] = set()

    for q in queries:
        api = f"https://api.github.com/search/repositories?q={quote(q)}&sort=updated&order=desc&per_page=20&page={max(1, page)}"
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
        if len(repos) >= max_repos:
            break

    discovered: Dict[str, Dict[str, Any]] = {}
    repos_checked = 0

    def _scan_repo(repo_info: Tuple[str, str, str]) -> List[Dict[str, Any]]:
        owner, name, branch = repo_info
        found: List[Dict[str, Any]] = []
        json_paths: List[str] = []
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
                            if p.lower().endswith(".json") and not p.lower().startswith("package"):
                                json_paths.append(p)
            except Exception:
                pass
        if not json_paths:
            json_paths = list(_COMMON_REPO_FILES[:6])

        for p in json_paths[:5]:
            txt = _fetch_github_raw(owner, name, branch, p)
            if not txt:
                continue
            srcs, _ = extract_cms_sources_from_config(txt)
            found.extend(srcs)
            if len(found) >= 40:
                break
        return found

    # Process in small batches so we stop immediately once max_sources (100) is reached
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
                        discovered.setdefault(s["api_url"].lower(), s)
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
