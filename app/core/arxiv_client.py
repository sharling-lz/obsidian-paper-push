"""arXiv 检索与元数据核验（参考 leebron801088/arxiv-daily-paper-digest，MIT License）。"""
from __future__ import annotations

import re
import socket
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from html import unescape
from html.parser import HTMLParser

from .storage import normalize_doi, normalize_title, parse_arxiv_id

NS = {
    "a": "http://www.w3.org/2005/Atom",
    "x": "http://arxiv.org/schemas/atom",
    "o": "http://a9.com/-/spec/opensearch/1.1/",
}
RSS_FEEDS = {
    "main": "https://rss.arxiv.org/rss/cs.CV+cs.AI+cs.LG+eess.IV+cs.MM",
    "extra": "https://rss.arxiv.org/rss/eess.SP+eess.SY+cs.RO+cs.GR",
}
TZ = timezone(timedelta(hours=8), name="CST")


def parse_date(value: str) -> datetime | None:
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt
    except ValueError:
        return None


def version_number(value: str) -> int:
    return int(value[1:]) if re.fullmatch(r"v\d+", value or "") else 0


class HTTP:
    def __init__(self, timeout: int = 25, retries: int = 1):
        self.timeout = timeout
        self.retries = retries
        self._lock = threading.Lock()
        self._last_hit: dict[str, float] = {}

    def _polite_delay(self, host: str) -> None:
        gap = 3.1 if host in {"export.arxiv.org", "rss.arxiv.org"} else 1.0
        with self._lock:
            now = time.monotonic()
            wait = max(0.0, gap - (now - self._last_hit.get(host, 0.0)))
            self._last_hit[host] = now + wait
        if wait > 0:
            time.sleep(wait)

    def request(self, url: str, max_bytes: int = 25_000_000) -> bytes:
        parsed = urllib.parse.urlparse(url)
        host = parsed.hostname or ""
        if parsed.scheme != "https" and host not in {"localhost", "127.0.0.1"}:
            raise ValueError("远程地址必须使用 HTTPS")
        last_error = ""
        for attempt in range(self.retries + 1):
            if host.endswith("arxiv.org"):
                self._polite_delay(host)
            req = urllib.request.Request(url, headers={"User-Agent": "arxiv-paper-web-digest/1.0 (research reading assistant)"})
            try:
                with urllib.request.urlopen(req, timeout=self.timeout) as response:
                    body = response.read(max_bytes + 1)
                if len(body) > max_bytes:
                    raise ValueError("响应超过大小限制")
                return body
            except urllib.error.HTTPError as exc:
                code = exc.code
                last_error = f"HTTP {code}"
                if attempt >= self.retries or code not in {429, 500, 502, 503, 504}:
                    raise RuntimeError(f"{host} 返回 {last_error}") from None
                time.sleep(min(2 ** attempt * 2, 10))
            except (urllib.error.URLError, TimeoutError, socket.timeout) as exc:
                last_error = "请求超时" if isinstance(exc.reason if hasattr(exc, "reason") else exc, (TimeoutError, socket.timeout)) else "连接失败"
                if attempt >= self.retries:
                    raise RuntimeError(f"{host}：{last_error}") from None
                time.sleep(min(2 ** attempt * 2, 10))
        raise RuntimeError(f"{host}：{last_error}")


def _clean(text: str) -> str:
    return " ".join(unescape(re.sub(r"<[^>]+>", " ", text or "")).split())


def build_paper(raw: dict) -> dict:
    base, entry_ver = parse_arxiv_id(raw.get("entry_id") or raw.get("arxiv_base_id", ""))
    published = raw.get("published") or raw.get("first_submission_date") or ""
    updated = raw.get("updated") or published
    latest_version = raw.get("latest_version") or (entry_ver if entry_ver else "v1")
    authors = [str(a).strip() for a in (raw.get("authors") or []) if str(a).strip()]
    paper = {
        "arxiv_base_id": base,
        "entry_id": raw.get("entry_id") or f"https://arxiv.org/abs/{base}",
        "title": " ".join((raw.get("title") or "").split()),
        "abstract": " ".join((raw.get("abstract") or "").split()),
        "authors": authors,
        "categories": raw.get("categories") or [],
        "comment": raw.get("comment") or "",
        "journal_ref": raw.get("journal_ref") or "",
        "doi": normalize_doi(raw.get("doi") or ""),
        "first_submission_date": published,
        "latest_version": latest_version,
        "latest_version_date": updated,
        "abstract_url": f"https://arxiv.org/abs/{base}" if base else "",
        "pdf_url": f"https://arxiv.org/pdf/{base}{latest_version if latest_version.startswith('v') else ''}" if base else "",
        "title_normalized": normalize_title(raw.get("title") or ""),
        "first_submission_date_source": raw.get("first_submission_date_source") or "arxiv_api.published",
    }
    return paper


def parse_atom(body: bytes) -> tuple[list[dict], int]:
    root = ET.fromstring(body)
    if root.tag != f"{{{NS['a']}}}feed":
        raise ValueError("arXiv 返回的不是 Atom Feed")
    entries = []
    for entry in root.findall("a:entry", NS):
        def text(field):
            return entry.findtext(field, default="", namespaces=NS).strip()
        identifier = text("a:id")
        if "api/errors" in identifier:
            raise ValueError(f"arXiv API 错误：{text('a:summary') or identifier}")
        entries.append(build_paper({
            "entry_id": identifier,
            "title": text("a:title"),
            "abstract": text("a:summary"),
            "published": text("a:published"),
            "updated": text("a:updated"),
            "authors": [a.findtext("a:name", default="", namespaces=NS) for a in entry.findall("a:author", NS)],
            "categories": [c.get("term") for c in entry.findall("a:category", NS)],
            "comment": text("x:comment"), "journal_ref": text("x:journal_ref"), "doi": text("x:doi"),
        }))
    try:
        total = int(root.findtext("o:totalResults", default=str(len(entries)), namespaces=NS))
    except (TypeError, ValueError):
        total = len(entries)
    return entries, total


class ArxivSource:
    endpoint = "https://export.arxiv.org/api/query"

    def __init__(self, http: HTTP):
        self.http = http

    def query(self, **params) -> tuple[list[dict], int]:
        return parse_atom(self.http.request(self.endpoint + "?" + urllib.parse.urlencode(params)))


class CitationMeta(HTMLParser):
    def __init__(self):
        super().__init__()
        self.fields: dict[str, list[str]] = {}

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == "meta" and attrs.get("name") and attrs.get("content"):
            self.fields.setdefault(attrs["name"], []).append(attrs["content"])


def parse_version_history(html: str) -> list[tuple[str, str]]:
    plain = _clean(html)
    result = []
    for ver, date in re.findall(r"\[(v\d+)\]\s*([A-Za-z]{3},\s*\d{1,2}\s+[A-Za-z]{3}\s+\d{4}\s+\d{2}:\d{2}:\d{2}\s+UTC)", plain):
        try:
            dt = datetime.strptime(date, "%a, %d %b %Y %H:%M:%S UTC").replace(tzinfo=timezone.utc)
            result.append((ver, dt.isoformat()))
        except ValueError:
            continue
    return result


def from_abstract_page(http: HTTP, base: str) -> dict:
    html = http.request("https://arxiv.org/abs/" + base).decode("utf-8", errors="replace")
    history = parse_version_history(html)
    first = next((d for v, d in history if v == "v1"), None)
    if not first:
        raise ValueError(f"{base} 摘要页缺少可验证的 v1 提交日期")
    version = max(history, key=lambda entry: version_number(entry[0]))[0] if history else "v1"
    meta = CitationMeta()
    meta.feed(html)
    fields = meta.fields
    title = (fields.get("citation_title") or [""])[0]
    if not title:
        raise ValueError(f"{base} 摘要页缺少标题")
    block = re.search(r'<blockquote\b[^>]*\bclass=["\'][^"\']*\babstract\b[^"\']*["\'][^>]*>(.*?)</blockquote>', html, re.I | re.S)
    abstract = _clean(block.group(1)) if block else ""
    abstract = re.sub(r"^Abstract:\s*", "", abstract, flags=re.I)
    comment = (fields.get("citation_arxiv_comment") or [""])[0]
    # citation 元标签不含 comments 时从页面提取
    if not comment:
        cm = re.search(r'<td class="tablecell comments mathjax">(.*?)</td>', html, re.I | re.S)
        comment = _clean(cm.group(1)) if cm else ""
    return build_paper({
        "entry_id": f"https://arxiv.org/abs/{base}{version}",
        "title": title, "abstract": abstract,
        "authors": fields.get("citation_author") or [],
        "doi": (fields.get("citation_doi") or [""])[0],
        "published": first, "updated": max((d for _, d in history), default=first),
        "latest_version": version, "comment": comment,
        "first_submission_date_source": "arxiv.submission_history.v1",
    })


def eligible_window(paper: dict, now: datetime, days: int) -> bool:
    first = parse_date(paper.get("first_submission_date", ""))
    return bool(
        paper.get("arxiv_base_id") and paper.get("abstract") and first
        and now - timedelta(days=days) <= first <= now
    )


def query_for_terms(terms: list[str]) -> str:
    return " OR ".join(f'(ti:"{t}" OR abs:"{t}")' for t in terms)


def matches_feed(topic: dict, text: str) -> bool:
    if topic.get("rss"):
        try:
            if re.search(topic["rss"], text, re.I):
                return True
        except re.error:
            pass
    low = text.casefold()
    return any(term.casefold() in low for term in topic.get("terms", [])[:8])


def rss_hints(http: HTTP, group: str, cache: dict) -> dict[str, str]:
    url = RSS_FEEDS.get(group, RSS_FEEDS["main"])
    val = cache.get(url)
    if isinstance(val, dict):
        return val  # 已解析过的 RSS 直接复用字典，不重复 XML 解析
    raw_xml = val if isinstance(val, str) else http.request(url)
    root = ET.fromstring(raw_xml)
    channel = root.find("channel")
    if channel is None:
        raise ValueError("arXiv RSS 格式无效")
    items = {}
    for item in channel.findall("item"):
        base, _ = parse_arxiv_id(item.findtext("link", ""))
        if base:
            items[base] = _clean(item.findtext("title", "")) + " " + _clean(item.findtext("description", ""))
    cache[url] = items
    return items


def search_topic(http: HTTP, topic: dict, now: datetime, days: int, limit: int, rss_cache: dict,
                 min_days: int = 0) -> dict:
    """检索 [min_days, days] 天前提交的论文区间；min_days=0 表示最近 days 天（含当前时刻）。"""
    start = now - timedelta(days=days)
    end_bound = (now - timedelta(days=min_days)) if min_days > 0 else (now + timedelta(minutes=2))
    terms = topic.get("terms") or [topic["title"]]
    minute = lambda d: d.astimezone(timezone.utc).strftime("%Y%m%d%H%M")
    query = f'({query_for_terms(terms)}) AND submittedDate:[{minute(start)} TO {minute(end_bound)}]'
    source = ArxivSource(http)
    rows: list[dict] = []
    total = 0
    complete = False
    truncated_flag = False
    backend = "arxiv_api"
    warnings: list[str] = []
    try:
        page_size = min(50, limit)
        offset = 0
        while len(rows) < limit:
            entries, total = source.query(
                search_query=query, start=offset, max_results=min(page_size, limit - len(rows)),
                sortBy="submittedDate", sortOrder="descending",
            )
            if not entries:
                break
            rows.extend(entries)
            offset += len(entries)
            if len(rows) >= total:
                break
            if len(rows) >= limit:
                break
        truncated_flag = total > limit
        complete = not truncated_flag
        if truncated_flag:
            warnings.append(f"关键词命中 {total} 篇，超出单次 {limit} 条检索上限，已按提交时间倒序取前 {len(rows)} 篇。")
    except (RuntimeError, ValueError, ET.ParseError, OSError) as exc:
        warnings.append(f"arXiv API 检索未成功（{exc}），已尝试官方 RSS 降级补查。")

    if not complete:
        backend = "arxiv_api+rss" if rows else "arxiv_rss"
        try:
            groups = [topic.get("rss_group") or "main"]
            if "extra" not in groups:
                groups.append("extra")
            matched = set()
            for g in groups:
                for base, text in rss_hints(http, g, rss_cache).items():
                    if matches_feed(topic, text):
                        matched.add(base)
            for base in sorted(matched):
                if len(rows) >= limit:
                    break
                try:
                    p = from_abstract_page(http, base)
                    if not any(existing["arxiv_base_id"] == p["arxiv_base_id"] for existing in rows):
                        rows.append(p)
                except (RuntimeError, ValueError, OSError) as sub_exc:
                    warnings.append(f"RSS 候选 {base} 核验失败：{sub_exc}")
            warnings.append("RSS 只覆盖近期公告，不能视为完整时间窗检索；本次结果标记为覆盖不完整。")
        except (RuntimeError, ValueError, ET.ParseError, OSError) as exc:
            warnings.append(f"官方 RSS 也不可用：{exc}")

    filtered = []
    seen_base = set()
    for p in rows:
        b = p.get("arxiv_base_id")
        if b and b not in seen_base and p.get("abstract"):
            first = parse_date(p.get("first_submission_date", ""))
            if first and start <= first <= end_bound:
                seen_base.add(b)
                filtered.append(p)
    return {
        "papers": filtered, "complete": complete and not truncated_flag, "backend": backend,
        "total_hits": total, "warnings": warnings, "truncated": truncated_flag,
    }


def scan_manual_ids(http: HTTP, raw_ids: list[str], days: int = 14) -> tuple[list[dict], list[str]]:
    papers, warnings, seen = [], [], set()
    for raw in raw_ids:
        base, _ = parse_arxiv_id(raw)
        if not base:
            warnings.append(f"无法识别 arXiv 编号：{raw}")
            continue
        if base in seen:
            continue
        seen.add(base)
        try:
            p = from_abstract_page(http, base)
            p["manual"] = True
            p["outside_window"] = not eligible_window(p, datetime.now(timezone.utc), days)
            if p["outside_window"]:
                p["outside_window"] = True
                warnings.append(f"{base} 手动补入成功（超出近 14 天窗口，仍按你的指定保留）。")
            else:
                p["outside_window"] = False
            papers.append(p)
        except (RuntimeError, ValueError, OSError) as exc:
            warnings.append(f"手动补入 {base} 失败：{exc}")
    return papers, warnings


class _TextExtractor(HTMLParser):
    def __init__(self):
        super().__init__()
        self.skip = 0
        self.parts: list[str] = []

    def handle_starttag(self, tag, attrs):
        if tag in {"script", "style", "nav", "header", "footer", "noscript", "svg"}:
            self.skip += 1

    def handle_endtag(self, tag):
        if tag in {"script", "style", "nav", "header", "footer", "noscript", "svg"} and self.skip > 0:
            self.skip -= 1

    def handle_data(self, data):
        if self.skip == 0 and data.strip():
            self.parts.append(data.strip())


def fetch_fulltext_excerpt(http: HTTP, base: str, max_chars: int = 14000) -> tuple[str, bool]:
    try:
        html = http.request(f"https://arxiv.org/html/{base}", max_bytes=15_000_000).decode("utf-8", errors="replace")
        parser = _TextExtractor()
        parser.feed(html)
        text = " ".join(" ".join(parser.parts).split())
        idx = text.find("Abstract")
        if idx >= 0:
            text = text[idx:]
        return (text[:max_chars], True) if len(text) > 500 else ("", False)
    except Exception:
        return "", False
