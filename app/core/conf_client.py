"""主流学术会议论文目录与摘要抓取（官方论文集 / 官方虚拟站 JSON 直连为主，CrossRef / arXiv 补充为辅）。

目录口径：顶部优先展示用户指定的 10 个 CV / ML 主流会议（CVPR、ICCV、ECCV、NeurIPS、ICML、
ICLR、AAAI、ACM MM、SIGGRAPH、SIGGRAPH Asia）；其后列出其余主流 CCF A 类会议。
"""
from __future__ import annotations

import ast
import json
import re
import socket
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from html import unescape
from pathlib import Path

from .arxiv_client import CitationMeta, _clean, parse_atom
from .storage import atomic_json, normalize_doi, normalize_title, read_json

BROWSER_UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

SOURCE_MODES = {
    "arxiv": "仅 arXiv 预印本",
    "conf": "仅一个会议",
}

# 用户点名的 CV / ML 主力会议，固定放在下拉最前的优先组并保持该相对顺序
PRIORITY_CV_ML_IDS = [
    "CVPR", "ICCV", "ECCV", "NeurIPS", "ICML",
    "ICLR", "AAAI", "ACM_MM", "SIGGRAPH", "SIGGRAPH_Asia",
]
PRIORITY_GROUP_NAME = "CV / ML 主流会议（优先）"

USENIX_SLUGS = {
    "USENIX_Security": "usenixsecurity",
    "OSDI": "osdi",
    "NSDI": "nsdi",
    "FAST": "fast",
}

# ICML 历年 PMLR 卷号（已核验卷页标题与 ordinal 对应关系）
PMLR_KNOWN_VOLUMES = {
    2019: 97, 2020: 119, 2021: 139, 2022: 162,
    2023: 202, 2024: 235, 2025: 267, 2026: 306,
}
_PMLR_VOL_CACHE: dict[int, int] = dict(PMLR_KNOWN_VOLUMES)
_YEARS_CACHE: dict[str, tuple[float, dict]] = {}
_YEARS_LOCK = threading.Lock()

# 官方 CCF A 会议完整 58 项：(简称, 全称, 领域)
_RAW_CCF_A = [
    ("PPoPP", "ACM SIGPLAN Symposium on Principles & Practice of Parallel Programming", "计算机体系结构 / 并行与分布 / 存储"),
    ("FAST", "USENIX Conference on File and Storage Technologies", "计算机体系结构 / 并行与分布 / 存储"),
    ("DAC", "Design Automation Conference", "计算机体系结构 / 并行与分布 / 存储"),
    ("HPCA", "IEEE International Symposium on High Performance Computer Architecture", "计算机体系结构 / 并行与分布 / 存储"),
    ("MICRO", "IEEE/ACM International Symposium on Microarchitecture", "计算机体系结构 / 并行与分布 / 存储"),
    ("SC", "International Conference for High Performance Computing, Networking, Storage, and Analysis", "计算机体系结构 / 并行与分布 / 存储"),
    ("ASPLOS", "International Conference on Architectural Support for Programming Languages and Operating Systems", "计算机体系结构 / 并行与分布 / 存储"),
    ("ISCA", "International Symposium on Computer Architecture", "计算机体系结构 / 并行与分布 / 存储"),
    ("USENIX ATC", "USENIX Annual Technical Conference", "计算机体系结构 / 并行与分布 / 存储"),
    ("EuroSys", "European Conference on Computer Systems", "计算机体系结构 / 并行与分布 / 存储"),
    ("SIGCOMM", "ACM International Conference on Applications, Technologies, Architectures, and Protocols for Computer Communication", "计算机网络"),
    ("MobiCom", "ACM International Conference on Mobile Computing and Networking", "计算机网络"),
    ("INFOCOM", "IEEE International Conference on Computer Communications", "计算机网络"),
    ("NSDI", "Symposium on Network System Design and Implementation", "计算机网络"),
    ("CCS", "ACM Conference on Computer and Communications Security", "网络与信息安全"),
    ("EUROCRYPT", "International Conference on the Theory and Applications of Cryptographic Techniques", "网络与信息安全"),
    ("S&P", "IEEE Symposium on Security and Privacy", "网络与信息安全"),
    ("CRYPTO", "International Cryptology Conference", "网络与信息安全"),
    ("USENIX Security", "USENIX Security Symposium", "网络与信息安全"),
    ("NDSS", "Network and Distributed System Security Symposium", "网络与信息安全"),
    ("PLDI", "ACM SIGPLAN Conference on Programming Language Design and Implementation", "软件工程 / 系统软件 / 程序设计语言"),
    ("POPL", "ACM SIGPLAN-SIGACT Symposium on Principles of Programming Languages", "软件工程 / 系统软件 / 程序设计语言"),
    ("FSE/ESEC", "ACM Joint European Software Engineering Conference and Symposium on the Foundations of Software Engineering", "软件工程 / 系统软件 / 程序设计语言"),
    ("SOSP", "ACM Symposium on Operating Systems Principles", "软件工程 / 系统软件 / 程序设计语言"),
    ("OOPSLA", "Conference on Object-Oriented Programming Systems, Languages, and Applications", "软件工程 / 系统软件 / 程序设计语言"),
    ("ASE", "International Conference on Automated Software Engineering", "软件工程 / 系统软件 / 程序设计语言"),
    ("ICSE", "International Conference on Software Engineering", "软件工程 / 系统软件 / 程序设计语言"),
    ("ISSTA", "International Symposium on Software Testing and Analysis", "软件工程 / 系统软件 / 程序设计语言"),
    ("OSDI", "USENIX Symposium on Operating Systems Design and Implementations", "软件工程 / 系统软件 / 程序设计语言"),
    ("FM", "International Symposium on Formal Methods", "软件工程 / 系统软件 / 程序设计语言"),
    ("SIGMOD", "ACM SIGMOD Conference", "数据库 / 数据挖掘 / 信息检索"),
    ("SIGKDD", "ACM SIGKDD Conference on Knowledge Discovery and Data Mining", "数据库 / 数据挖掘 / 信息检索"),
    ("ICDE", "IEEE International Conference on Data Engineering", "数据库 / 数据挖掘 / 信息检索"),
    ("SIGIR", "International ACM SIGIR Conference on Research and Development in Information Retrieval", "数据库 / 数据挖掘 / 信息检索"),
    ("VLDB", "International Conference on Very Large Data Bases", "数据库 / 数据挖掘 / 信息检索"),
    ("STOC", "ACM Symposium on Theory of Computing", "计算机科学理论"),
    ("SODA", "ACM-SIAM Symposium on Discrete Algorithms", "计算机科学理论"),
    ("CAV", "International Conference on Computer Aided Verification", "计算机科学理论"),
    ("FOCS", "IEEE Annual Symposium on Foundations of Computer Science", "计算机科学理论"),
    ("LICS", "ACM/IEEE Symposium on Logic in Computer Science", "计算机科学理论"),
    ("ACM MM", "ACM International Conference on Multimedia", "计算机图形学与多媒体"),
    ("SIGGRAPH", "ACM Special Interest Group on Computer Graphics", "计算机图形学与多媒体"),
    ("VR", "IEEE Virtual Reality", "计算机图形学与多媒体"),
    ("IEEE VIS", "IEEE Visualization Conference", "计算机图形学与多媒体"),
    ("AAAI", "AAAI Conference on Artificial Intelligence", "人工智能"),
    ("NeurIPS", "Conference on Neural Information Processing Systems", "人工智能"),
    ("ACL", "Annual Meeting of the Association for Computational Linguistics", "人工智能"),
    ("CVPR", "IEEE/CVF Computer Vision and Pattern Recognition Conference", "人工智能"),
    ("ICCV", "International Conference on Computer Vision", "人工智能"),
    ("ICML", "International Conference on Machine Learning", "人工智能"),
    ("IJCAI", "International Joint Conference on Artificial Intelligence", "人工智能"),
    ("CSCW", "ACM Conference on Computer Supported Cooperative Work and Social Computing", "人机交互与普适计算"),
    ("CHI", "ACM Conference on Human Factors in Computing Systems", "人机交互与普适计算"),
    ("UbiComp/IMWUT", "ACM International Joint Conference on Pervasive and Ubiquitous Computing / IMWUT", "人机交互与普适计算"),
    ("UIST", "ACM Symposium on User Interface Software and Technology", "人机交互与普适计算"),
    ("WWW", "International World Wide Web Conference", "交叉 / 综合 / 新兴"),
    ("RTSS", "IEEE Real-Time Systems Symposium", "交叉 / 综合 / 新兴"),
    ("WINE", "Conference on Web and Internet Economics", "交叉 / 综合 / 新兴"),
]

_ID_BY_ABBR = {
    "USENIX ATC": "USENIX_ATC", "S&P": "SP", "FSE/ESEC": "FSE", "OOPSLA": "OOPSLA",
    "ACM MM": "ACM_MM", "IEEE VIS": "IEEE_VIS", "UbiComp/IMWUT": "UbiComp", "USENIX Security": "USENIX_Security",
}
_ID_TO_ABBR = {v: k for k, v in _ID_BY_ABBR.items()}


def _catalog_entry(abbr: str, full_name: str, domain: str) -> dict:
    cid = _ID_BY_ABBR.get(abbr, abbr)
    adapter = None
    tier_label = "暂未接入"
    note = "该会议官方页面（ACM/IEEE/Springer 等）存在反爬限制，本机直连抓取不稳定，暂未接入自动源。"
    if abbr in ("CVPR", "ICCV"):
        adapter, tier_label, note = "cvf", "官方直连", "CVF Open Access 官方论文集：收录范围完整；先按关键词预筛标题，再并发读取入围论文的官方摘要与 PDF 直链。"
    elif abbr == "NeurIPS":
        adapter, tier_label, note = "neurips", "官方直连", "NeurIPS 官方 Proceedings 主会论文卷（未上架时自动回退官方虚拟站主会目录）：完整主会目录与官方摘要；正式 PDF 上架后自动切回。"
    elif abbr == "ICML":
        adapter, tier_label, note = "pmlr", "官方直连", "ICML 官方 PMLR 论文集：按卷号对应年份，主会论文完整目录与官方摘要、PDF 直链。"
    elif abbr == "AAAI":
        adapter, tier_label, note = "crossref_aaai", "CrossRef 官方元数据", "AAAI 官方 Proceedings 在 CrossRef 的完整出版元数据：直接含标题、作者、摘要、DOI 与官方 PDF 下载地址，按卷号精确过滤。"
    elif abbr == "IJCAI":
        adapter, tier_label, note = "ijcai", "官方直连", "IJCAI 官方 Proceedings 静态站：完整论文列表，详情页 JSON-LD 提供官方摘要与 PDF 直链。"
    elif abbr == "ACL":
        adapter, tier_label, note = "acl", "官方直连", "ACL Anthology 官方主会论文（仅主会 long/short papers，不混入 Findings/Workshop）：摘要与官方 PDF 齐全。"
    elif cid in USENIX_SLUGS:
        adapter, tier_label, note = "usenix", "官方直连", "USENIX 官方 Technical Sessions 与论文详情页：含标题、作者与官方摘要；若官网 PDF 开放访问则附 PDF 直链，否则链接官方论文页。"
    elif abbr == "ACM MM":
        adapter, tier_label, note = "crossref_acmmm", "CrossRef + arXiv 匹配", "ACM 官网反爬无法直连：主会标题/作者/DOI 来自 CrossRef 按精确主会名过滤的结果；摘要与 PDF 通过 arXiv 同名论文匹配补全，覆盖受预印本公开比例影响（会明确标记覆盖情况）。"
    elif abbr == "SIGGRAPH":
        adapter, tier_label, note = "tog_crossref", "TOG 精确卷期 + arXiv 摘要", "SIGGRAPH 主会正式论文发表于 ACM TOG 第 4 期：目录与作者来自 CrossRef 按 ISSN + 卷号 + 期号精确过滤；摘要与可读 PDF 通过 arXiv 同名论文匹配补全（未匹配到摘要的候选不送 AI 筛选）。"
    entry = {
        "id": cid, "abbr": abbr, "full_name": full_name, "domain": domain,
        "supported": adapter is not None, "adapter": adapter,
        "tier_label": tier_label, "support_note": note,
    }
    if abbr == "SIGGRAPH":
        entry["tog_issue"] = "4"
    return entry


_BASE_CATALOG = [_catalog_entry(a, f, d) for a, f, d in _RAW_CCF_A]

# 用户指定放入顶部优先组的非 CCF A 主流会议（明确标注真实等级，不混入 CCF A 统计）
_EXTRA_MAINSTREAM = [
    {
        "id": "ECCV", "abbr": "ECCV", "full_name": "European Conference on Computer Vision",
        "domain": PRIORITY_GROUP_NAME, "supported": True, "adapter": "virtual",
        "virtual_base": "https://eccv.ecva.net", "virtual_slug": "eccv",
        "tier_label": "官方虚拟站直连（含完整摘要）",
        "support_note": "ECCV 官方虚拟站公开数据（官方接收论文 JSON + 官方摘要 JSON，含标题、作者与完整官方摘要）。",
    },
    {
        "id": "ICLR", "abbr": "ICLR", "full_name": "International Conference on Learning Representations",
        "domain": PRIORITY_GROUP_NAME, "supported": True, "adapter": "virtual",
        "virtual_base": "https://iclr.cc", "virtual_slug": "iclr",
        "tier_label": "官方虚拟站直连（含完整摘要）",
        "support_note": "ICLR 官方虚拟站公开数据（官方接收列表 JSON + 官方摘要 JSON，无需登录即可批量获取完整摘要；链接至官方 poster 页面）。",
    },
    {
        "id": "SIGGRAPH_Asia", "abbr": "SIGGRAPH Asia", "full_name": "ACM SIGGRAPH Asia Conference on Computer Graphics",
        "domain": PRIORITY_GROUP_NAME, "supported": True, "adapter": "tog_crossref",
        "tog_issue": "6",
        "tier_label": "TOG 精确卷期 + arXiv 摘要",
        "support_note": "SIGGRAPH Asia 正式论文发表于 ACM TOG 第 6 期：目录与作者来自 CrossRef 精确卷期过滤，摘要与可读 PDF 优先取官方元数据、缺失时通过 arXiv 同名论文匹配补全。",
    },
]

_BY_ID_TMP = {c["id"]: c for c in _BASE_CATALOG}
_BY_ID_TMP.update({c["id"]: c for c in _EXTRA_MAINSTREAM})
for _pid in PRIORITY_CV_ML_IDS:
    _BY_ID_TMP[_pid]["domain"] = PRIORITY_GROUP_NAME

CATALOG = ([_BY_ID_TMP[pid] for pid in PRIORITY_CV_ML_IDS]
           + [c for c in _BASE_CATALOG if c["id"] not in set(PRIORITY_CV_ML_IDS)])
CATALOG_BY_ID = {c["id"]: c for c in CATALOG}
SUPPORTED_IDS = {c["id"] for c in CATALOG if c["supported"]}


def public_catalog() -> list[dict]:
    return [dict(c) for c in CATALOG]


def is_supported_conference(cid: str) -> bool:
    return cid in SUPPORTED_IDS


def ordinal(n: int) -> str:
    if 10 <= (n % 100) <= 20:
        suf = "th"
    else:
        suf = {1: "st", 2: "nd", 3: "rd"}.get(n % 10, "th")
    return f"{n}{suf}"


def display_abbr(conf_id: str) -> str:
    c = CATALOG_BY_ID[conf_id]
    return c["abbr"]


class ConfHTTP:
    """带完整浏览器 UA 与按域名礼貌限速的 HTTP 客户端。"""

    def __init__(self, timeout: int = 30, retries: int = 2):
        self.timeout = timeout
        self.retries = retries
        self._lock = threading.Lock()
        self._last_hit: dict[str, float] = {}

    def _polite_delay(self, host: str) -> None:
        if host == "export.arxiv.org":
            gap = 3.1
        elif host == "api.crossref.org":
            gap = 0.2
        elif host.endswith("usenix.org"):
            gap = 0.12
        else:
            gap = 0.1
        with self._lock:
            now = time.monotonic()
            slot = max(now, self._last_hit.get(host, 0.0) + gap)
            self._last_hit[host] = slot
            wait = max(0.0, slot - now)
        if wait > 0:
            time.sleep(wait)

    def get_text(self, url: str, max_bytes: int = 25_000_000, timeout: int | None = None) -> str:
        parsed = urllib.parse.urlparse(url)
        host = parsed.hostname or ""
        if parsed.scheme != "https" and host not in {"localhost", "127.0.0.1"}:
            raise ValueError("远程地址必须使用 HTTPS")
        last_err = ""
        for attempt in range(self.retries + 1):
            self._polite_delay(host)
            req = urllib.request.Request(url, headers={
                "User-Agent": BROWSER_UA,
                "Accept": "text/html,application/xhtml+xml,application/json,application/xml,*/*;q=0.8",
                "Accept-Language": "en-US,en;q=0.9",
            })
            try:
                with urllib.request.urlopen(req, timeout=timeout or self.timeout) as r:
                    data = r.read(max_bytes + 1)
                if len(data) > max_bytes:
                    data = data[:max_bytes]
                return data.decode("utf-8", errors="replace")
            except urllib.error.HTTPError as exc:
                code = exc.code
                last_err = f"HTTP {code}"
                if code == 404:
                    raise RuntimeError(f"{host} 返回 HTTP 404（该年份或页面尚未发布）") from None
                if attempt >= self.retries or code not in {429, 500, 502, 503, 504}:
                    raise RuntimeError(f"{host} 请求失败（{last_err}）") from None
                time.sleep(min(2 ** attempt * 2, 8))
            except (urllib.error.URLError, TimeoutError, socket.timeout) as exc:
                last_err = "连接超时或网络错误"
                if attempt >= self.retries:
                    raise RuntimeError(f"{host}：{last_err}") from None
                time.sleep(min(2 ** attempt * 2, 8))
        raise RuntimeError(f"{host}：{last_err}")


# ---------- 年份探测：默认“最新已发布可用年份” ----------
def _probe_one_year(conf: dict, year: int, http: ConfHTTP) -> bool:
    cid, adapter = conf["id"], conf["adapter"]
    try:
        if adapter == "cvf":
            b = http.get_text(f"https://openaccess.thecvf.com/{conf['abbr']}{year}", max_bytes=80_000, timeout=14)
            return cid in b
        if adapter == "neurips":
            try:
                b = http.get_text(f"https://proceedings.neurips.cc/paper_files/paper/{year}", max_bytes=600_000, timeout=14)
                if "-Abstract-" in b or "main-conference" in b:
                    return True
            except Exception:
                pass
            # 正式 Proceedings 卷会后数月才上架；开完会后官方虚拟站 neurips.cc 主会目录先行公开
            vb = http.get_text(
                f"https://neurips.cc/static/virtual/data/neurips-{year}-orals-posters.json",
                max_bytes=200_000, timeout=14,
            )
            return '"results"' in vb and '"name"' in vb
        if adapter == "pmlr":
            vol = _pmlr_volume_for_year(year, http)
            return bool(vol)
        if adapter == "crossref_aaai":
            q = urllib.parse.urlencode({
                "filter": f"issn:2374-3468,from-pub-date:{year}-01-01,until-pub-date:{year}-12-31",
                "rows": 20, "select": "volume,DOI",
            })
            j = json.loads(http.get_text("https://api.crossref.org/works?" + q, timeout=20))
            items = (j.get("message") or {}).get("items") or []
            want_vol = str(year - 1986)
            return sum(1 for it in items if str(it.get("volume")) == want_vol) >= 3
        if adapter == "ijcai":
            b = http.get_text(f"https://www.ijcai.org/proceedings/{year}/", max_bytes=200_000, timeout=14)
            return "/proceedings/" in b
        if adapter == "acl":
            b = http.get_text(f"https://aclanthology.org/events/acl-{year}/", max_bytes=250_000, timeout=14)
            return f"{year}.acl-long" in b
        if adapter == "usenix":
            slug = USENIX_SLUGS[cid] + str(year)[-2:]
            b = http.get_text(f"https://www.usenix.org/conference/{slug}/technical-sessions", max_bytes=400_000, timeout=14)
            return f"/conference/{slug}/presentation/" in b
        if adapter == "crossref_acmmm":
            name = _acmmm_container_title(year)
            q = urllib.parse.urlencode({
                "query.container-title": name,
                "filter": f"from-pub-date:{year}-01-01,until-pub-date:{year}-12-31,type:proceedings-article",
                "rows": 30, "select": "container-title",
            })
            j = json.loads(http.get_text("https://api.crossref.org/works?" + q, timeout=20))
            items = (j.get("message") or {}).get("items") or []
            return sum(1 for it in items if (it.get("container-title") or [""])[0] == name) >= 3
        if adapter == "virtual":
            b = http.get_text(
                f"{conf['virtual_base']}/static/virtual/data/{conf['virtual_slug']}-{year}-orals-posters.json",
                max_bytes=200_000, timeout=16,
            )
            return '"results"' in b and '"name"' in b
        if adapter == "tog_crossref":
            q = urllib.parse.urlencode({
                "filter": f"issn:0730-0301,from-pub-date:{year}-01-01,until-pub-date:{year}-12-31,type:journal-article",
                "rows": 600, "select": "volume,issue", "cursor": "*",
            })
            j = json.loads(http.get_text("https://api.crossref.org/works?" + q, timeout=20))
            items = (j.get("message") or {}).get("items") or []
            want_vol = str(year - 1981)
            want_issue = str(conf["tog_issue"])
            return sum(1 for it in items
                       if str(it.get("volume")) == want_vol and str(it.get("issue")) == want_issue) >= 20
    except Exception:
        return False
    return False


def get_available_years(conf_id: str, refresh: bool = False) -> dict:
    conf = CATALOG_BY_ID.get(conf_id)
    if not conf or not conf["supported"]:
        raise ValueError("该会议尚未接入自动抓取源，请选择已支持抓取的会议。")
    now = time.time()
    if not refresh:
        with _YEARS_LOCK:
            hit = _YEARS_CACHE.get(conf_id)
            if hit and now - hit[0] < 1800:
                return hit[1]
    http = ConfHTTP(timeout=20, retries=1)
    current_year = datetime.now().year
    candidates = list(range(current_year, current_year - 8, -1))  # 最近 8 个日历年
    available = []
    with ThreadPoolExecutor(max_workers=6) as pool:
        futs = {pool.submit(_probe_one_year, conf, y, http): y for y in candidates}
        for fut in as_completed(futs):
            y = futs[fut]
            try:
                if fut.result():
                    available.append(y)
            except Exception:
                pass
    available.sort(reverse=True)
    if not available:
        # 探测网络暂时全部失败时的保守回退（不抛 500，让前端可提示稍后重试）
        fallback = current_year - 1 if conf_id == "ICCV" else current_year
        data = {
            "conference": conf_id, "latest_year": fallback,
            "years": [{"year": y, "is_latest": y == fallback} for y in range(fallback, fallback - 6, -1)],
            "probe_warning": "在线年份探测暂时超时，以上年份未经官网预检；若所选年份尚未发布，运行时会给出明确提示。",
        }
        return data
    data = {
        "conference": conf_id, "latest_year": available[0],
        "years": [{"year": y, "is_latest": y == available[0]} for y in available],
    }
    with _YEARS_LOCK:
        _YEARS_CACHE[conf_id] = (now, data)
    return data


def resolve_conference_year(conf_id: str, requested, http: ConfHTTP | None = None) -> int:
    """requested 为 0/None/'latest' 时解析为最新可用年份；显式年份原样返回（由抓取结果校验是否存在）。"""
    if requested in (None, "", 0, "0", "latest"):
        return int(get_available_years(conf_id)["latest_year"])
    y = int(requested)
    if not (2000 <= y <= datetime.now().year + 1):
        raise ValueError("会议年份超出合理范围。")
    return y


# ---------- PMLR 卷号定位 ----------
def _pmlr_volume_for_year(year: int, http: ConfHTTP) -> int | None:
    want_ord = ordinal(year - 1983)  # ICML 2025 = 42nd, 2026 = 43rd
    phrase = f"{want_ord} International Conference on Machine Learning"

    def matches(vol: int) -> bool:
        try:
            b = http.get_text(f"https://proceedings.mlr.press/v{vol}/", max_bytes=14_000, timeout=12)
            return "International Conference on Machine Learning" in b and phrase in b
        except Exception:
            return False

    if year in _PMLR_VOL_CACHE:
        if matches(_PMLR_VOL_CACHE[year]):
            return _PMLR_VOL_CACHE[year]
    est = int(round(267 + (year - 2025) * 35))
    order = sorted(range(max(20, est - 45), est + 46), key=lambda x: abs(x - est))
    found = None
    with ThreadPoolExecutor(max_workers=8) as pool:
        futs = {pool.submit(matches, v): v for v in order}
        for fut in as_completed(futs):
            if found:
                break
            if fut.result():
                found = futs[fut]
                break
    if found:
        _PMLR_VOL_CACHE[year] = found
    return found


def _acmmm_container_title(year: int) -> str:
    return f"Proceedings of the {ordinal(year - 1992)} ACM International Conference on Multimedia"


# ---------- 索引抓取 ----------
def _base_conf_paper(conf: dict, year: int, idx: int, title: str, authors: list[str],
                    detail_url: str, pdf_url: str = "", doi: str = "", abstract: str = "",
                    abstract_source: str = "", date_str: str | None = None) -> dict:
    label = f"{display_abbr(conf['id'])} {year}"
    pub = date_str or f"{year}-06-01T00:00:00+00:00"
    return {
        "arxiv_base_id": f"{conf['id']}{year}_{idx:05d}",
        "entry_id": detail_url,
        "title": " ".join((title or "").split()),
        "abstract": " ".join((abstract or "").split()),
        "authors": [str(a).strip() for a in authors if str(a).strip()],
        "categories": [label],
        "comment": "", "journal_ref": "",
        "doi": normalize_doi(doi or ""),
        "first_submission_date": pub, "latest_version": label,
        "latest_version_date": pub,
        "abstract_url": detail_url, "pdf_url": pdf_url or "",
        "title_normalized": normalize_title(title),
        "first_submission_date_source": "conference_proceedings",
        "source_type": "conference", "conference_id": conf["id"], "conference_year": year,
        "venue_official": label, "venue_official_label": label,
        "_abstract_source": abstract_source, "_detail_url": detail_url,
        "_pdf_url_index": pdf_url or "",
    }


def _dedup_index(rows: list[dict]) -> list[dict]:
    seen, out = set(), []
    for p in rows:
        key = p["_detail_url"] or p["title_normalized"]
        if not p["title"] or p["title"].lower() in {"front matter", "preface"} or key in seen:
            continue
        if re.match(r"^(corrigendum|erratum|errata|editorial|preface|front matter|back matter)\b", p["title"].strip(), re.I):
            continue
        seen.add(key)
        p["arxiv_base_id"] = f"{p['conference_id']}{p['conference_year']}_{len(out) + 1:05d}"
        out.append(p)
    return out


def fetch_conference_index(conf_id: str, year: int, http: ConfHTTP) -> dict:
    conf = CATALOG_BY_ID.get(conf_id)
    if not conf or not conf["supported"]:
        raise ValueError("所选会议不在可抓取列表中。")
    adapter = conf["adapter"]
    if adapter == "cvf":
        rows = _index_cvf(conf, year, http)
        return {"papers": rows, "complete": True, "backend": "cvf_official",
                "source_label": f"{conf['abbr']} {year}（官方论文集）", "warnings": []}
    if adapter == "neurips":
        proc_rows, proc_note = [], []
        try:
            proc_rows, proc_note = _index_neurips(conf, year, http)
        except RuntimeError:
            proc_rows = []
        if len(proc_rows) >= 20:
            return {"papers": proc_rows, "complete": True, "backend": "neurips_official",
                    "source_label": f"NeurIPS {year}（官方主会论文集）", "warnings": proc_note}
        # 正式 Proceedings 卷未上架（如刚结束的届次）：回退官方虚拟站主会目录（排除数据集与 Position 赛道）
        vrows, vcomplete = _index_neurips_virtual(conf, year, http)
        if len(vrows) >= 20:
            return {"papers": vrows, "complete": vcomplete, "backend": "neurips_virtual",
                    "source_label": f"NeurIPS {year}（官方主会目录）",
                    "warnings": [
                        f"NeurIPS {year} 正式 Proceedings 卷尚未上架，当前采用官方虚拟站主会完整目录与官方摘要（不含数据集/Position 赛道）；"
                        "PDF 入口暂为官方 poster 页，正式卷上架后会自动切回官方 PDF。"
                    ]}
        if proc_rows:
            return {"papers": proc_rows, "complete": False, "backend": "neurips_official",
                    "source_label": f"NeurIPS {year}（官方主会论文集）", "warnings": proc_note + ["抓取到的条目偏少，目录标记为待更新。"]}
        raise ValueError(f"NeurIPS {year} 官方目录尚未发布（Proceedings 与官方虚拟站均无可用主会目录）。")
    if adapter == "pmlr":
        vol = _pmlr_volume_for_year(year, http)
        if not vol:
            raise ValueError(f"ICML {year} 的 PMLR 官方卷页未找到（该年份论文集可能尚未出版）。可切换“最新年份”自动使用最新可用届次。")
        rows = _index_pmlr(conf, year, vol, http)
        return {"papers": rows, "complete": True, "backend": "pmlr_official",
                "source_label": f"ICML {year}（PMLR v{vol} 官方论文集）", "warnings": []}
    if adapter == "crossref_aaai":
        rows = _index_aaai(conf, year, http)
        if not rows:
            raise ValueError(f"AAAI {year} 在 CrossRef 官方元数据中未检索到对应卷号（Vol. {year - 1986}）论文，请检查年份是否已出版。")
        return {"papers": rows, "complete": True, "backend": "crossref_aaai",
                "source_label": f"AAAI {year}（CrossRef 官方论文集元数据）", "warnings": []}
    if adapter == "ijcai":
        rows = _index_ijcai(conf, year, http)
        return {"papers": rows, "complete": True, "backend": "ijcai_official",
                "source_label": f"IJCAI {year}（官方论文集）", "warnings": []}
    if adapter == "acl":
        rows = _index_acl(conf, year, http)
        return {"papers": rows, "complete": True, "backend": "acl_official",
                "source_label": f"ACL {year} 主会（ACL Anthology）", "warnings": []}
    if adapter == "usenix":
        rows, warnings = _index_usenix(conf, year, http)
        return {"papers": rows, "complete": True, "backend": "usenix_official",
                "source_label": f"{display_abbr(conf_id)} {year}（USENIX 官方）", "warnings": warnings}
    if adapter == "crossref_acmmm":
        rows = _index_acmmm(conf, year, http)
        return {
            "papers": rows, "complete": False, "backend": "crossref_acmmm",
            "source_label": f"ACM MM {year}（CrossRef 目录 + arXiv 摘要匹配）",
            "warnings": [
                "ACM 官网反爬无法直连：主会目录按 CrossRef 精确主会名过滤，摘要与 PDF 由 arXiv 同名预印本补全；"
                "未匹配到公开摘要的候选不会送入 AI 筛选，本主题覆盖标记为“可能不完整”。"
            ],
        }
    if adapter == "virtual":
        rows, complete = _index_virtual(conf, year, http)
        if not rows:
            raise ValueError(f"{conf['abbr']} {year} 官方虚拟站目录为空，该年份可能尚未发布正式目录。可切换“最新年份”自动使用最近已发布届次。")
        label_note = "官方虚拟站完整目录与官方摘要" if complete else "官方虚拟站目录（部分摘要经 arXiv 同名匹配补全）"
        warns = [] if complete else [
            f"{conf['abbr']} {year} 官方批量摘要文件未上架，缺失摘要已通过 arXiv 同名论文匹配补全（覆盖受预印本公开比例影响）。"
        ]
        return {
            "papers": rows, "complete": complete, "backend": "official_virtual",
            "source_label": f"{conf['abbr']} {year}（{label_note}）", "warnings": warns,
        }
    if adapter == "tog_crossref":
        rows = _index_tog(conf, year, http)
        have_abs = sum(1 for p in rows if p.get("abstract"))
        complete = have_abs >= int(len(rows) * 0.9)
        warns = [] if complete else [
            f"{conf['abbr']} 正式论文集刊于 ACM TOG 第 {conf['tog_issue']} 期（CrossRef 按精确卷期过滤）；"
            "缺失摘要与可读 PDF 通过 arXiv 同名论文匹配补全，未匹配到公开摘要的候选不会送入 AI 筛选。"
        ]
        return {
            "papers": rows, "complete": complete, "backend": "crossref_tog",
            "source_label": f"{conf['abbr']} {year}（ACM TOG 第 {conf['tog_issue']} 期 CrossRef 精确目录）",
            "warnings": warns,
        }
    raise ValueError("未实现的会议数据源。")


def _parse_virtual_authors(raw) -> list[str]:
    """虚拟站 JSON 中 authors 为字符串化的 Python dict 列表，提取 fullname。"""
    if isinstance(raw, list):
        out = []
        for a in raw:
            if isinstance(a, dict) and a.get("fullname"):
                out.append(str(a["fullname"]).strip())
            elif isinstance(a, str) and a.strip():
                out.append(a.strip())
        return out
    s = str(raw or "").strip()
    if not s or s == "None":
        return []
    try:
        parsed = ast.literal_eval(s)
        if isinstance(parsed, list):
            return _parse_virtual_authors(parsed)
    except (ValueError, SyntaxError):
        pass
    return [m.replace("\\'", "'").strip() for m in re.findall(r"'fullname':\s*'((?:[^'\\]|\\.)*)'", s)]


def _index_virtual(conf: dict, year: int, http: ConfHTTP) -> tuple[list[dict], bool]:
    """ICLR / ECCV 官方虚拟站公开 JSON：orals-posters.json（目录）+ abstracts.json（按 id 映射摘要）。"""
    base = conf["virtual_base"]
    slug = conf["virtual_slug"]
    op_url = f"{base}/static/virtual/data/{slug}-{year}-orals-posters.json"
    ab_url = f"{base}/static/virtual/data/{slug}-{year}-abstracts.json"
    op = json.loads(http.get_text(op_url, max_bytes=60_000_000, timeout=60))
    results = (op.get("results") or []) if isinstance(op, dict) else []
    abs_map = {}
    try:
        am = json.loads(http.get_text(ab_url, max_bytes=60_000_000, timeout=60))
        if isinstance(am, dict):
            abs_map = am
    except Exception:
        abs_map = {}

    has_decision = any("decision" in it for it in results if isinstance(it, dict))
    rows = []
    for it in results:
        if not isinstance(it, dict):
            continue
        if has_decision and "accept" not in str(it.get("decision") or "").lower():
            continue
        title = _clean(str(it.get("name") or ""))
        if not title:
            continue
        vid = str(it.get("id") or "")
        vurl = str(it.get("virtualsite_url") or "")
        detail_url = vurl if vurl.startswith("http") else (base + vurl if vurl else "")
        if not detail_url and not vid:
            continue
        if not detail_url:
            detail_url = f"{base}/virtual/{year}/poster/{vid}"
        abs_txt = str(abs_map.get(vid) or "").strip()
        if abs_txt.startswith('"') and abs_txt.endswith('"') and len(abs_txt) > 2:
            abs_txt = abs_txt[1:-1].strip()
        pdf = str(it.get("paper_pdf_url") or "").strip()
        if not pdf.startswith("http"):
            pdf = detail_url
        rows.append(_base_conf_paper(
            conf, year, len(rows) + 1, title, _parse_virtual_authors(it.get("authors")),
            detail_url, pdf_url=pdf, abstract=abs_txt,
            abstract_source=("direct" if abs_txt else "arxiv_search"),
        ))
    rows = _dedup_index(rows)
    have_abs = sum(1 for p in rows if p.get("abstract"))
    complete = bool(rows) and have_abs >= int(len(rows) * 0.97)
    return rows, complete


def _index_tog(conf: dict, year: int, http: ConfHTTP) -> list[dict]:
    """SIGGRAPH / SIGGRAPH Asia：TOG ISSN 0730-0301，卷号=年份-1981，第 4 期主会 / 第 6 期 Asia。"""
    want_vol = str(year - 1981)
    want_issue = str(conf["tog_issue"])
    base_params = {
        "filter": f"issn:0730-0301,from-pub-date:{year}-01-01,until-pub-date:{year}-12-31,type:journal-article",
        "select": "DOI,title,author,abstract,volume,issue,published",
    }
    rows, seen = [], set()
    cursor = "*"
    for _ in range(4):
        q = dict(base_params, rows=500, cursor=cursor)
        j = json.loads(http.get_text("https://api.crossref.org/works?" + urllib.parse.urlencode(q), timeout=40))
        msg = j.get("message") or {}
        items = msg.get("items") or []
        for it in items:
            if str(it.get("volume")) != want_vol or str(it.get("issue")) != want_issue:
                continue
            doi = normalize_doi(it.get("DOI") or "")
            if not doi or doi in seen:
                continue
            seen.add(doi)
            title_list = it.get("title") or []
            title = _clean(str(title_list[0] if isinstance(title_list, list) and title_list else ""))
            authors = [" ".join(x for x in [a.get("given", ""), a.get("family", "")] if x).strip()
                       for a in (it.get("author") or [])]
            abs_raw = str(it.get("abstract") or "").strip()
            abs_txt = _clean(abs_raw) if abs_raw else ""
            url = f"https://doi.org/{doi}"
            rows.append(_base_conf_paper(
                conf, year, len(rows) + 1, title, [a for a in authors if a], url,
                pdf_url=url, doi=doi, abstract=abs_txt,
                abstract_source=("direct" if abs_txt else "arxiv_search"),
            ))
        cursor = msg.get("next-cursor") or cursor
        if len(items) < 500 or not cursor:
            break
    if len(rows) < 20:
        raise RuntimeError(
            f"{conf['abbr']} {year} 在 TOG 第 {want_issue} 期（Vol. {want_vol}）仅匹配到 {len(rows)} 篇正式论文，"
            "该届次可能尚未完整入库，建议改用“最新年份”或换一届。"
        )
    return _dedup_index(rows)


def _index_cvf(conf: dict, year: int, http: ConfHTTP) -> list[dict]:
    base = "https://openaccess.thecvf.com"
    html = http.get_text(f"{base}/{conf['abbr']}{year}?day=all", timeout=45)
    rows = []
    blocks = re.findall(r'<dt class="ptitle">(.*?)(?=<dt class="ptitle">|\Z)', html, re.S)
    for b in blocks:
        m = re.search(r'<a href="([^"]+\.html)"[^>]*>(.*?)</a>', b, re.S)
        if not m:
            continue
        url = urllib.parse.urljoin(base, m.group(1))
        title = _clean(m.group(2))
        authors = re.findall(r'name="query_author"\s+value="([^"]+)"', b)
        if not authors:
            dd = re.search(r'<dd>(.*?)</dd>', b, re.S)
            authors = re.findall(r'<a[^>]*>([^<]+)</a>', dd.group(1) if dd else "") if dd else []
        rows.append(_base_conf_paper(conf, year, len(rows) + 1, title, authors, url,
                                     pdf_url="", abstract_source="cvf"))
    return _dedup_index(rows)


def _index_neurips(conf: dict, year: int, http: ConfHTTP) -> tuple[list[dict], list[str]]:
    base = "https://proceedings.neurips.cc"
    landing = http.get_text(f"{base}/paper_files/paper/{year}", timeout=30)
    page = landing
    notes = []
    m = re.search(rf'href="(/paper_files/paper/{year}/vol\d+-main-conference)"', landing)
    if m:
        page = http.get_text(urllib.parse.urljoin(base, m.group(1)), timeout=45)
    else:
        notes.append("NeurIPS 当年论文集采用单页列表结构，已直接解析主会 track 论文。")
    items = re.findall(r'<li[^>]*data-track="conference"[^>]*>(.*?)</li>', page, re.S)
    if not items:
        items = re.findall(r'<li class="conference"[^>]*>(.*?)</li>', page, re.S)
    if not items:
        # 退化：按 paper title 锚点匹配
        blocks = re.findall(r'<a title="paper title"[^>]*>.*?</a>.{0,800}?(?=<a title="paper title"|$)', page, re.S)
    else:
        blocks = items
    rows = []
    for b in blocks:
        m2 = re.search(r'<a title="paper title"[^>]*href="([^"]+)"[^>]*>(.*?)</a>', b, re.S)
        if not m2:
            m2 = re.search(r'href="([^"]+-Abstract-[^"]+\.html)"[^>]*>(.*?)</a>', b, re.S)
        if not m2:
            continue
        am = re.search(r'class="paper-authors"[^>]*>(.*?)</span>', b, re.S)
        authors = [_clean(x) for x in (am.group(1) if am else "").split(",") if x.strip()]
        url = urllib.parse.urljoin(base, m2.group(1))
        rows.append(_base_conf_paper(conf, year, len(rows) + 1, _clean(m2.group(2)), authors, url,
                                     pdf_url="", abstract_source="neurips"))
    return _dedup_index(rows), notes


def _index_neurips_virtual(conf: dict, year: int, http: ConfHTTP) -> tuple[list[dict], bool]:
    """NeurIPS 官方虚拟站公开 JSON（Proceedings 未上架时的回退源）：只保留主会 Conference 轨道，附官方摘要文件。"""
    base = "https://neurips.cc"
    data_root = f"{base}/static/virtual/data"
    op = json.loads(http.get_text(f"{data_root}/neurips-{year}-orals-posters.json", max_bytes=80_000_000, timeout=60))
    results = (op.get("results") or []) if isinstance(op, dict) else []
    abs_map = {}
    try:
        am = json.loads(http.get_text(f"{data_root}/neurips-{year}-abstracts.json", max_bytes=80_000_000, timeout=60))
        if isinstance(am, dict):
            abs_map = am
    except Exception:
        abs_map = {}

    items = [it for it in results if isinstance(it, dict)]
    has_src = any(it.get("sourceurl") for it in items)
    rows = []
    for it in items:
        if "accept" not in str(it.get("decision") or "").lower():
            continue
        if has_src:
            # sourceurl 末段为轨道名（Conference / Evaluations_and_Datasets_Track / Position_Paper_Track）
            if str(it.get("sourceurl") or "").rstrip("/").rsplit("/", 1)[-1] != "Conference":
                continue
        title = _clean(str(it.get("name") or ""))
        if not title:
            continue
        vid = str(it.get("id") or "")
        vurl = str(it.get("virtualsite_url") or "")
        detail_url = vurl if vurl.startswith("http") else (base + vurl if vurl else "")
        if not detail_url and vid:
            detail_url = f"{base}/virtual/{year}/poster/{vid}"
        if not detail_url:
            continue
        abs_txt = str(abs_map.get(vid) or it.get("abstract") or "").strip()
        if abs_txt.startswith('"') and abs_txt.endswith('"') and len(abs_txt) > 2:
            abs_txt = abs_txt[1:-1].strip()
        pdf = str(it.get("paper_pdf_url") or "").strip()
        if not pdf.startswith("http"):
            pdf = detail_url
        rows.append(_base_conf_paper(
            conf, year, len(rows) + 1, title, _parse_virtual_authors(it.get("authors")),
            detail_url, pdf_url=pdf, abstract=abs_txt,
            abstract_source=("direct" if abs_txt else "arxiv_search"),
        ))
    rows = _dedup_index(rows)
    have_abs = sum(1 for p in rows if p.get("abstract"))
    complete = bool(rows) and have_abs >= int(len(rows) * 0.97)
    return rows, complete


def _index_pmlr(conf: dict, year: int, vol: int, http: ConfHTTP) -> list[dict]:
    html = http.get_text(f"https://proceedings.mlr.press/v{vol}/", timeout=50)
    blocks = re.findall(r'<div class="paper">(.*?)(?=<div class="paper">|\Z)', html, re.S)
    rows = []
    for b in blocks:
        tm = re.search(r'<p class="title"[^>]*>(.*?)</p>', b, re.S)
        if not tm:
            continue
        am = re.search(r'<span class="authors"[^>]*>(.*?)</span>', b, re.S)
        authors = [_clean(x) for x in re.split(r",\s*", _clean(am.group(1)) if am else "") if x.strip()]
        lm = re.search(r'href="([^"]*\.html)"[^>]*>\s*abs\s*</a>', b, re.S | re.I)
        if not lm:
            lm = re.search(r'href="([^"]*\.html)"', b)
        pm = re.search(r'href="([^"]+\.pdf)"', b)
        if not lm:
            continue
        url = urllib.parse.urljoin(f"https://proceedings.mlr.press/v{vol}/", lm.group(1))
        pdf_url = pm.group(1) if pm else ""
        rows.append(_base_conf_paper(conf, year, len(rows) + 1, _clean(tm.group(1)), authors, url,
                                     pdf_url=pdf_url, abstract_source="pmlr"))
    return _dedup_index(rows)


def _strip_jats(text: str) -> str:
    t = unescape(re.sub(r"<[^>]+>", " ", text or ""))
    return re.sub(r"^Abstract[:\s]+", "", " ".join(t.split()), flags=re.I)


def _crossref_cursor_pages(http: ConfHTTP, params: dict, max_pages: int = 8, stop_after_empty_pages: int = 2):
    cursor = "*"
    seen_cursors = set()
    empty_pages = 0
    for _ in range(max_pages):
        q = dict(params)
        q["cursor"] = cursor
        q["rows"] = 1000
        j = json.loads(http.get_text("https://api.crossref.org/works?" + urllib.parse.urlencode(q), timeout=40))
        msg = j.get("message") or {}
        items = msg.get("items") or []
        cursor = msg.get("next-cursor") or cursor
        yield items
        if not items or cursor in seen_cursors:
            break
        seen_cursors.add(cursor)
    return


def _index_aaai(conf: dict, year: int, http: ConfHTTP) -> list[dict]:
    want_vol = str(year - 1986)
    params = {
        "filter": f"issn:2374-3468,from-pub-date:{year}-01-01,until-pub-date:{year}-12-31,type:journal-article",
        "select": "DOI,title,author,abstract,published,URL,link,resource,volume,container-title",
    }
    rows, seen_doi = [], set()
    for items in _crossref_cursor_pages(http, params, max_pages=7):
        for it in items:
            doi = normalize_doi(it.get("DOI") or "")
            if not doi.startswith("10.1609/aaai.") or str(it.get("volume")) != want_vol or doi in seen_doi:
                continue
            title = (it.get("title") or [""])[0]
            authors = []
            for a in it.get("author") or []:
                name = " ".join(x for x in [a.get("given", ""), a.get("family", "")] if x).strip()
                if name:
                    authors.append(name)
            abs_text = _strip_jats(it.get("abstract") or "")
            doi_url = f"https://doi.org/{doi}"
            resource_url = ((it.get("resource") or {}).get("primary") or {}).get("URL") or doi_url
            pdf_url = next((l.get("URL") for l in (it.get("link") or []) if l.get("content-type") == "application/pdf"), "")
            dparts = (it.get("published") or {}).get("date-parts") or []
            pub = f"{dparts[0][0]:04d}-{dparts[0][1] if len(dparts[0])>1 else 1:02d}-{dparts[0][2] if len(dparts[0])>2 else 1:02d}T00:00:00+00:00" if dparts and dparts[0] else None
            seen_doi.add(doi)
            rows.append(_base_conf_paper(conf, year, len(rows) + 1, _clean(title), authors, resource_url,
                                         pdf_url=pdf_url or doi_url, doi=doi, abstract=abs_text,
                                         abstract_source="direct", date_str=pub))
        if rows and len(items) == 0:
            break
    return _dedup_index(rows)


def _index_ijcai(conf: dict, year: int, http: ConfHTTP) -> list[dict]:
    html = http.get_text(f"https://www.ijcai.org/proceedings/{year}/", timeout=35)
    blocks = re.findall(r'<li[^>]*class="[^"]*paper-row[^"]*"[^>]*>(.*?)</li>', html, re.S)
    rows = []
    for b in blocks:
        m = re.search(r'<a class="title" href="([^"]+)">(.*?)</a>', b, re.S)
        if not m:
            continue
        url = urllib.parse.urljoin("https://www.ijcai.org", m.group(1))
        authors = re.findall(r'<div class="authors">(.*?)</div>', b, re.S)
        names = re.findall(r'<a[^>]*>([^<]+)</a>', authors[0]) if authors else []
        pm = re.search(r'<a[^>]*class="[^"]*paper-row__pdf[^"]*"[^>]*href="([^"]+\.pdf)"', b, re.S) or re.search(r'href="([^"]+\.pdf)"', b)
        pdf_url = urllib.parse.urljoin("https://www.ijcai.org", pm.group(1)) if pm else ""
        dm = re.search(r'https://doi\.org/([^"<\s]+)', b)
        rows.append(_base_conf_paper(conf, year, len(rows) + 1, _clean(m.group(2)), names, url,
                                     pdf_url=pdf_url, doi=dm.group(1) if dm else "", abstract_source="ijcai"))
    if not rows:
        raise RuntimeError(f"IJCAI {year} 官方目录页已打开，但未解析到论文条目（页面结构可能变动）。")
    return _dedup_index(rows)


def _index_acl(conf: dict, year: int, http: ConfHTTP) -> list[dict]:
    from html.parser import HTMLParser

    class P(HTMLParser):
        def __init__(self):
            super().__init__(convert_charrefs=True)
            self.links, self.cur = [], None
        def handle_starttag(self, tag, attrs):
            if tag == "a":
                self.cur = [dict(attrs).get("href", ""), ""]
        def handle_data(self, d):
            if self.cur is not None:
                self.cur[1] += d
        def handle_endtag(self, tag):
            if tag == "a" and self.cur is not None:
                self.links.append(self.cur)
                self.cur = None

    html = http.get_text(f"https://aclanthology.org/events/acl-{year}/", timeout=35)
    p = P()
    p.feed(html)
    pat = re.compile(rf"/?{year}\.acl-(?:long|short)\.(\d+)/?")
    rows, seen = [], set()
    for href, text in p.links:
        m = pat.fullmatch(href or "")
        if not m or int(m.group(1)) == 0:
            continue
        path = "/" + (href or "").strip("/") + "/"
        if path in seen:
            continue
        seen.add(path)
        url = "https://aclanthology.org" + path
        pdf_url = f"https://aclanthology.org{path.rstrip('/')}.pdf"
        rows.append(_base_conf_paper(conf, year, len(rows) + 1, _clean(text), [], url,
                                     pdf_url=pdf_url, abstract_source="acl"))
    return _dedup_index(rows)


def _index_usenix(conf: dict, year: int, http: ConfHTTP) -> tuple[list[dict], list[str]]:
    slug = USENIX_SLUGS[conf["id"]] + str(year)[-2:]
    url = f"https://www.usenix.org/conference/{slug}/technical-sessions"
    html = http.get_text(url, timeout=35)
    pairs = re.findall(rf'<h2>\s*<a href="(/conference/{slug}/presentation/[^"]+)">(.*?)</a>', html, re.S)
    if not pairs:
        pairs = re.findall(r'<h2>\s*<a href="(/conference/[^/]+/presentation/[^"]+)">(.*?)</a>', html, re.S)
    rows, seen = [], set()
    for href, title in pairs:
        if href in seen:
            continue
        seen.add(href)
        u = urllib.parse.urljoin("https://www.usenix.org", href)
        rows.append(_base_conf_paper(conf, year, len(rows) + 1, _clean(title), [], u,
                                     pdf_url="", abstract_source="usenix"))
    if not rows:
        raise RuntimeError(f"{display_abbr(conf['id'])} {year} USENIX 议程页未解析到论文（该届次可能尚未公布 Technical Sessions）。")
    return _dedup_index(rows), []


def _index_acmmm(conf: dict, year: int, http: ConfHTTP) -> list[dict]:
    want_name = _acmmm_container_title(year)
    base_params = {
        "query.container-title": want_name,
        "filter": f"from-pub-date:{year}-01-01,until-pub-date:{year}-12-31,type:proceedings-article",
        "select": "DOI,title,author,container-title",
        "sort": "relevance",
    }
    rows, seen = [], set()
    # 注意 CrossRef 带 cursor 时会关闭相关性排序，必须用 offset + sort=relevance 让主会精确匹配集中在前部
    for page_idx in range(5):
        q = dict(base_params, rows=1000, offset=page_idx * 1000)
        j = json.loads(http.get_text("https://api.crossref.org/works?" + urllib.parse.urlencode(q), timeout=40))
        items = ((j.get("message") or {}).get("items")) or []
        page_exact = 0
        for it in items:
            if (it.get("container-title") or [""])[0] != want_name:
                continue
            doi = normalize_doi(it.get("DOI") or "")
            if not doi or doi in seen:
                continue
            page_exact += 1
            seen.add(doi)
            authors = [" ".join(x for x in [a.get("given", ""), a.get("family", "")] if x).strip()
                       for a in (it.get("author") or [])]
            url = f"https://doi.org/{doi}"
            rows.append(_base_conf_paper(conf, year, len(rows) + 1, _clean((it.get("title") or [""])[0]),
                                         [a for a in authors if a], url, pdf_url="",
                                         doi=doi, abstract="", abstract_source="arxiv_search"))
        if page_exact == 0 or len(items) < 1000:
            break
    if len(rows) < 20:
        raise RuntimeError(f"ACM MM {year} 在 CrossRef 中匹配到的主会论文过少（{len(rows)} 篇），该届次可能尚未完整入库，请改用最新年份或换一届。")
    return _dedup_index(rows)


# ---------- 摘要与链接补全 ----------
def _fetch_detail_enrich(p: dict, http: ConfHTTP) -> None:
    src = p.get("_abstract_source")
    html = http.get_text(p["_detail_url"], timeout=25)
    meta = CitationMeta()
    meta.feed(html)
    fields = meta.fields
    if not p.get("authors") and fields.get("citation_author"):
        p["authors"] = fields["citation_author"]

    if src == "cvf":
        m = re.search(r'id="abstract"[^>]*>(.*?)</div>', html, re.S)
        if m:
            p["abstract"] = _clean(m.group(1))
        pdfs = re.findall(r'href="([^"]+\.pdf)"', html)
        if pdfs:
            p["pdf_url"] = urllib.parse.urljoin("https://openaccess.thecvf.com", pdfs[0])
    elif src == "neurips":
        m = re.search(r'<h2 class="section-label">Abstract</h2>\s*<p class="paper-abstract">(.*?)</section>', html, re.S)
        if not m:
            m = re.search(r'class="paper-abstract"[^>]*>(.*?)</div>', html, re.S)
        if m:
            p["abstract"] = _clean(m.group(1))
        pdfs = re.findall(r'href="([^"]+\.pdf)"', html)
        if pdfs:
            p["pdf_url"] = urllib.parse.urljoin("https://proceedings.neurips.cc", pdfs[0])
        if not p["pdf_url"]:
            p["pdf_url"] = p["_detail_url"]
    elif src == "pmlr":
        m = re.search(r'<div id="abstract"[^>]*>(.*?)</div>', html, re.S)
        if m:
            p["abstract"] = _clean(m.group(1))
        if fields.get("citation_pdf_url"):
            p["pdf_url"] = fields["citation_pdf_url"][0]
        elif p.get("_pdf_url_index"):
            p["pdf_url"] = p["_pdf_url_index"]
    elif src == "ijcai":
        mld = re.search(r'<script[^>]*type="application/ld\+json"[^>]*>(.*?)</script>', html, re.S)
        if mld:
            try:
                j = json.loads(mld.group(1))
                if j.get("abstract"):
                    p["abstract"] = _clean(str(j["abstract"]))
                enc = j.get("encoding") or {}
                if isinstance(enc, dict) and enc.get("contentUrl"):
                    p["pdf_url"] = enc["contentUrl"]
                if not p["authors"] and isinstance(j.get("author"), list):
                    p["authors"] = [a.get("name", "") for a in j["author"] if isinstance(a, dict) and a.get("name")]
            except (json.JSONDecodeError, AttributeError):
                pass
    elif src == "acl":
        if fields.get("citation_pdf_url"):
            p["pdf_url"] = fields["citation_pdf_url"][0]
        m = re.search(r'class="[^"]*acl-abstract[^"]*"[^>]*>(.*?)</div>', html, re.S)
        if m:
            txt = _clean(m.group(1))
            p["abstract"] = re.sub(r"^Abstract\s*", "", txt, flags=re.I)
    elif src == "usenix":
        m = re.search(r'<div class="field-label">Abstract:\s*(?:&nbsp;)?</div>\s*<div class="field-items[^"]*">\s*<div class="field-item[^"]*">(.*?)</div>\s*</div>', html, re.S)
        if m:
            p["abstract"] = _clean(m.group(1))
        pdfs = [u for u in re.findall(r'href="([^"]+\.pdf)"', html) if "prep" not in u.lower()]
        if pdfs:
            p["pdf_url"] = urllib.parse.urljoin("https://www.usenix.org", pdfs[0])

    if not p.get("pdf_url"):
        p["pdf_url"] = p["abstract_url"]


def _arxiv_batch_lookup(papers: list[dict], http: ConfHTTP, progress_cb=None) -> tuple[int, int]:
    """对 ACM MM 主会目录候选按精确标题分批到 arXiv 查询同名论文补摘要与 PDF。"""
    pending = [p for p in papers if not p.get("abstract")]
    matched_total, done = 0, 0
    batch_size = 10
    for start in range(0, len(pending), batch_size):
        batch = pending[start:start + batch_size]
        query_parts = []
        by_norm = {}
        for p in batch:
            t = p["title"].replace('"', " ").strip()
            # arXiv 短语检索对过长标题偶尔不稳定，完整短语优先
            query_parts.append(f'ti:"{t}"')
            by_norm.setdefault(p["title_normalized"], []).append(p)
        q = " OR ".join(f"({x})" for x in query_parts)
        url = "https://export.arxiv.org/api/query?" + urllib.parse.urlencode({
            "search_query": q, "start": 0, "max_results": len(batch) * 4,
        })
        try:
            xml_bytes = http.get_text(url, timeout=40).encode("utf-8")
            entries, _ = parse_atom(xml_bytes)
            for e in entries:
                nt = normalize_title(e.get("title") or "")
                targets = by_norm.get(nt)
                if not targets:
                    # 允许副标题标点差异导致的微小包含匹配
                    targets = [ps[0] for norm, ps in by_norm.items() if norm and nt and (norm in nt or nt in norm) and min(len(norm), len(nt)) / max(len(norm), len(nt)) > 0.85]
                for target in targets:
                    if not target.get("abstract") and e.get("abstract"):
                        target["abstract"] = e["abstract"]
                        if e.get("pdf_url"):
                            target["pdf_url"] = e["pdf_url"]
                        target["arxiv_matched_id"] = e.get("arxiv_base_id") or ""
                        target["evidence_note"] = f"arXiv 同名论文摘要（arXiv:{target['arxiv_matched_id']}）"
                        matched_total += 1
        except Exception:
            pass
        done += len(batch)
        if progress_cb:
            progress_cb(done, len(pending))
    return matched_total, len(pending) - matched_total


def ensure_abstracts(papers: list[dict], http: ConfHTTP, progress_cb=None) -> tuple[int, int]:
    """并发为入围候选补摘要与 PDF；原地更新 paper dict，返回 (有摘要篇数, 缺摘要篇数)。"""
    todo = [p for p in papers if not p.get("abstract")]
    if not todo:
        return len(papers), 0
    arxiv_group = [p for p in todo if p.get("_abstract_source") == "arxiv_search"]
    detail_group = [p for p in todo if p.get("_abstract_source") != "arxiv_search"]
    lock = threading.Lock()
    done = 0

    if detail_group:
        with ThreadPoolExecutor(max_workers=6) as pool:
            futs = {pool.submit(_fetch_detail_enrich, p, http): p for p in detail_group}
            for fut in as_completed(futs):
                try:
                    fut.result()
                except Exception:
                    pass
                with lock:
                    done += 1
                    d_now = done
                if progress_cb and (d_now % 12 == 0 or d_now == len(detail_group)):
                    progress_cb(d_now, len(detail_group))

    if arxiv_group:
        base_done = done
        total_both = len(detail_group) + len(arxiv_group)

        def cb(a, b):
            if progress_cb:
                progress_cb(base_done + a, total_both)

        _arxiv_batch_lookup(arxiv_group, http, cb)

    ok = sum(1 for p in papers if p.get("abstract"))
    return ok, len(papers) - ok


# ---------- 磁盘缓存（目录 + 摘要缓存分离，摘要补全结果可持久复用） ----------
def load_or_fetch_index(cache_dir: Path, conf_id: str, year: int, http: ConfHTTP, log=None) -> tuple[dict, bool]:
    cache_dir.mkdir(parents=True, exist_ok=True)
    idx_path = cache_dir / f"{conf_id}_{year}_index.json"
    abs_path = cache_dir / f"{conf_id}_{year}_abstracts.json"
    cached = read_json(idx_path, None)
    from time import time as _now
    # 完整目录才走长缓存：最新一年（当年）缓存 2 年，往年缓存 1 年；不完整目录每次推送都更新
    ttl = 2 * 365 * 86400 if year >= datetime.now().year else 365 * 86400
    # 临时虚拟站回退目录只缓存 7 天，便于正式 Proceedings 卷上架后尽快自动切回正式 PDF
    if (cached or {}).get("backend") == "neurips_virtual":
        ttl = 7 * 86400
    cached_papers = (cached or {}).get("papers") or []
    catalog_complete = bool(cached and cached.get("complete")) and len(cached_papers) >= 20
    fresh = catalog_complete and (_now() - float(cached.get("fetched_ts") or 0) < ttl)
    if fresh:
        index_data = cached
        from_cache = True
    else:
        if log and cached_papers and not catalog_complete:
            log(f"{display_abbr(conf_id)} {year} 目录标记为不完整，本次重新抓取更新目录（已缓存摘要仍自动回填复用）。")
        index_data = fetch_conference_index(conf_id, year, http)
        rows_now = index_data.get("papers") or []
        if not rows_now:
            raise RuntimeError(
                f"{display_abbr(conf_id)} {year} 本次未抓取到任何论文条目，已保留原有缓存，请稍后重试或确认该年份是否已出版。"
            )
        if len(rows_now) < 20:
            # 条目异常少通常是官网仍在分批上架：视为不完整，下次推送继续更新，不锁进长缓存
            index_data["complete"] = False
        index_data["fetched_ts"] = _now()
        atomic_json(idx_path, index_data)
        from_cache = False
        if log:
            if index_data.get("complete") and index_data.get("backend") != "neurips_virtual":
                log(f"{display_abbr(conf_id)} {year} 完整目录已抓取并写入长缓存（{len(rows_now)} 篇），后续直接复用。")
            elif index_data.get("complete"):
                log(f"{display_abbr(conf_id)} {year} 官方虚拟站完整目录已抓取并缓存（{len(rows_now)} 篇；正式卷上架后自动切回）。")
            else:
                log(f"{display_abbr(conf_id)} {year} 已抓取最新目录（{len(rows_now)} 篇）；因目录不完整，下次推送将继续更新目录。")

    abs_cache = read_json(abs_path, {})
    if abs_cache:
        for p in index_data["papers"]:
            url = p.get("_detail_url")
            if not p.get("abstract") and url:
                entry = abs_cache.get(url)
                if entry:
                    p["abstract"] = entry.get("abstract", "")
                    if entry.get("pdf_url"):
                        p["pdf_url"] = entry["pdf_url"]
                    if not p.get("authors") and entry.get("authors"):
                        p["authors"] = list(entry["authors"])
                    if entry.get("evidence_note"):
                        p["evidence_note"] = entry["evidence_note"]
    del abs_cache  # 回填后立即释放摘要映射表内存；index_data 本身即本次新读入的独立对象，无需再逐篇复制
    index_data["abs_cache_path"] = abs_path
    return index_data, from_cache


def persist_abstract_cache(index_data: dict, touched_papers: list[dict]) -> None:
    path = index_data.get("abs_cache_path")
    if not path:
        return
    path = Path(path)
    updated = read_json(path, {})
    for p in touched_papers:
        url = p.get("_detail_url")
        if url and p.get("abstract"):
            updated[url] = {
                "abstract": p["abstract"], "pdf_url": p.get("pdf_url") or "",
                "authors": p.get("authors") or [], "evidence_note": p.get("evidence_note") or "",
            }
    atomic_json(path, updated)
