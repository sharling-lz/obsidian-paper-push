"""将单篇开放获取论文 PDF 保存到 Obsidian Vault 的 _staging/ 目录（供插件「精读这篇」调用）。"""
from __future__ import annotations

import hashlib
import ipaddress
import os
import re
import socket
import urllib.error
import urllib.parse
import urllib.request
import uuid
from pathlib import Path

from datetime import datetime

from .conf_client import BROWSER_UA
from .storage import atomic_json, read_json

_MAX_PDF_BYTES = 80 * 1024 * 1024  # 单篇 PDF 80 MB 上限，超出即中止
_MIN_VALID_PDF_BYTES = 10_000


# 精确拦截的内网/回环/链路本地网段（刻意排除 198.18.0.0/15，避免误伤本机代理的 fake-IP DNS）
_BLOCKED_NETS = tuple(ipaddress.ip_network(n) for n in (
    "0.0.0.0/32", "10.0.0.0/8", "127.0.0.0/8", "169.254.0.0/16",
    "172.16.0.0/12", "192.168.0.0/16",
    "::/128", "::1/128", "fc00::/7", "fe80::/10",
))


def _ip_blocked(ip_str: str) -> bool:
    ip = ipaddress.ip_address(ip_str)
    return ip.is_multicast or any(ip in net for net in _BLOCKED_NETS)


def _is_public_https(url: str, dns_cache: dict[str, bool]) -> bool:
    """仅允许 HTTPS，且域名解析不含内网/回环/链路本地 IP（防 SSRF）。"""
    try:
        p = urllib.parse.urlparse(url)
        host = (p.hostname or "").lower()
        if p.scheme != "https" or not host or host == "localhost" or host.endswith(".local"):
            return False
        if host in dns_cache:
            return dns_cache[host]
        ips = {info[4][0] for info in socket.getaddrinfo(host, 443, type=socket.SOCK_STREAM)}
        ok = bool(ips) and not any(_ip_blocked(x) for x in ips)
        dns_cache[host] = ok
        return ok
    except (ValueError, OSError):
        return False


class _SafeRedirect(urllib.request.HTTPRedirectHandler):
    def __init__(self, dns_cache: dict[str, bool]):
        self._dns_cache = dns_cache
        super().__init__()

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        if not _is_public_https(newurl, self._dns_cache):
            raise urllib.error.URLError("重定向目标不在允许的公网 HTTPS 范围")
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def _candidate_urls(paper: dict) -> list[str]:
    out: list[str] = []

    def add(u: str) -> None:
        u = (u or "").strip()
        if u.startswith("http://"):
            u = "https://" + u[len("http://"):]
        if not u.startswith("https://"):
            return
        low = u.lower()
        if low.endswith(".html") or "/forum?" in low or "/forum#" in low:
            return
        if u not in out:
            out.append(u)

    pdf_u = str(paper.get("pdf_url") or "")
    abs_u = str(paper.get("abstract_url") or paper.get("url") or "")
    # OpenReview forum 页面补对应 PDF 直链
    for raw in (pdf_u, abs_u):
        m = re.search(r"[?&]id=([A-Za-z0-9_\-]+)", raw or "")
        if m and "openreview.net" in raw:
            add(f"https://openreview.net/pdf?id={m.group(1)}")

    add(pdf_u)

    # arXiv 直链兜底：仅接受真实 arXiv 编号（会议论文的 arxiv_base_id 是内部索引号如 CVPR2026_00001，不能当 arXiv 号拼链接）
    raw_ids = [paper.get("arxiv_matched_id"), paper.get("arxiv_id")]
    m2 = re.search(r"arxiv\.org/abs/([^?#\s]+)", abs_u)
    if m2:
        raw_ids.append(m2.group(1))
    for cand in raw_ids:
        aid = re.sub(r"^arxiv:", "", str(cand or "").strip(), flags=re.I)
        if re.fullmatch(r"\d{4}\.\d{4,5}(v\d+)?|[a-z\-]+(\.[A-Za-z]{2})?/\d{7}", aid):
            add(f"https://arxiv.org/pdf/{aid}.pdf")
            break
    return out[:4]


def _stream_download(url: str, tmp_path: Path, dns_cache: dict[str, bool]) -> int:
    if not _is_public_https(url, dns_cache):
        raise ValueError("链接非公网 HTTPS 地址，已拦截")
    opener = urllib.request.build_opener(_SafeRedirect(dns_cache))
    req = urllib.request.Request(url, headers={
        "User-Agent": BROWSER_UA,
        "Accept": "application/pdf,application/octet-stream;q=0.9,*/*;q=0.5",
        "Accept-Encoding": "identity",
    })
    total = 0
    with opener.open(req, timeout=45) as resp, open(tmp_path, "wb") as f:
        first = True
        while True:
            chunk = resp.read(65536)
            if not chunk:
                break
            if first:
                if b"%PDF" not in chunk[:1024]:
                    raise ValueError("返回内容不是 PDF 文件")
                first = False
            total += len(chunk)
            if total > _MAX_PDF_BYTES:
                raise ValueError("PDF 超过 80 MB 大小上限，已中止下载")
            f.write(chunk)
    if total < _MIN_VALID_PDF_BYTES:
        raise ValueError("下载到的文件体积异常偏小")
    return total


def _safe_title(title: str, max_bytes: int = 190) -> str:
    t = re.sub(r'[\\/:*?"<>|\x00-\x1f]', " ", title or "")
    t = re.sub(r"\s+", " ", t).strip().strip(".").strip()
    while t and len(t.encode("utf-8")) > max_bytes:
        t = t[:-1]
    return t.lstrip(".").rstrip(". ").strip()


_STAGE_INDEX_NAME = "staged_papers.json"
_STAGE_INDEX_MAX = 2000


def _resolve_staging_dir(staging_dir: str, vault_root: str = "", create: bool = False) -> Path:
    """统一校验目标必须是 Vault 根目录下名为 _staging 的绝对路径目录（共用校验，避免重复代码）。"""
    raw = (staging_dir or "").strip()
    if not raw or not Path(raw).is_absolute():
        raise ValueError("未配置有效的 _staging 目录绝对路径。")
    sp = Path(raw).expanduser().resolve()
    if sp.name != "_staging":
        raise ValueError("目标目录必须是名为 _staging 的目录。")
    if vault_root and sp.parent != Path(vault_root).expanduser().resolve():
        raise ValueError("_staging 目录与当前 Vault 根目录不匹配。")
    if create:
        sp.mkdir(parents=True, exist_ok=True)
    return sp


def _stage_index_path(data_dir) -> Path | None:
    return (Path(data_dir) / _STAGE_INDEX_NAME) if data_dir else None


def _remember_staged(data_dir, paper_key: str, file_name: str) -> str:
    """记录论文已放入 _staging 的轻量索引（不存论文正文等大对象），限制条数防止无限增长。"""
    ip = _stage_index_path(data_dir)
    saved_at = datetime.now().isoformat(timespec="seconds")
    if ip is None or not paper_key:
        return saved_at
    idx = read_json(ip, {})
    if not isinstance(idx, dict):
        idx = {}
    if len(idx) >= _STAGE_INDEX_MAX and paper_key not in idx:
        oldest = sorted(idx.items(), key=lambda kv: str((kv[1] or {}).get("saved_at") or ""))[: len(idx) - _STAGE_INDEX_MAX + 1]
        for k, _ in oldest:
            idx.pop(k, None)
    idx[str(paper_key)[:160]] = {"file_name": file_name, "saved_at": saved_at}
    atomic_json(ip, idx)
    return saved_at


def list_staged_papers(paper_ids, staging_dir: str, vault_root: str = "", data_dir=None) -> dict:
    """批量查询给定论文是否已放入 _staging：核对索引对应的 PDF 文件仍在磁盘上，文件被用户删除则自动剔除。"""
    sp = _resolve_staging_dir(staging_dir, vault_root, create=False)
    if not sp.is_dir() or not isinstance(paper_ids, list):
        return {"staged": {}}
    ids = []
    seen = set()
    for x in paper_ids[:200]:
        pid = str(x or "")[:160]
        if pid and pid not in seen:
            seen.add(pid)
            ids.append(pid)
    if not ids:
        return {"staged": {}}
    ip = _stage_index_path(data_dir)
    idx = read_json(ip, {}) if ip else {}
    if not isinstance(idx, dict):
        idx = {}
    out = {}
    dirty = False
    for pid in ids:
        entry = idx.get(pid)
        if not isinstance(entry, dict):
            continue
        fn = str(entry.get("file_name") or "")
        # 防止路径穿越：文件名必须就是纯文件名且非隐藏临时文件
        if not fn or Path(fn).name != fn or fn.startswith("."):
            idx.pop(pid, None)
            dirty = True
            continue
        found_loc = ""
        for loc_name, base_dir in (("staging", sp), ("archived", sp / "archived")):
            try:
                cand = base_dir / fn
                if cand.is_file() and cand.stat().st_size > _MIN_VALID_PDF_BYTES:
                    found_loc = loc_name
                    break
            except OSError:
                continue
        if found_loc:
            out[pid] = {"file_name": fn, "saved_at": entry.get("saved_at") or "", "location": found_loc}
        else:
            idx.pop(pid, None)
            dirty = True
    if dirty and ip is not None:
        atomic_json(ip, idx)
    return {"staged": out}


def save_paper_pdf_to_staging(paper: dict, staging_dir: str, vault_root: str = "", data_dir=None) -> dict:
    if not isinstance(paper, dict):
        raise ValueError("论文信息格式不正确。")
    sp = _resolve_staging_dir(staging_dir, vault_root, create=True)

    base_name = _safe_title(str(paper.get("title") or ""))
    if not base_name:
        base_name = _safe_title(str(paper.get("arxiv_base_id") or "")) or "paper"
    primary = sp / f"{base_name}.pdf"
    pid = str(paper.get("arxiv_base_id") or "").strip()[:160]

    # 已归档到 _staging/archived/ 的同名有效 PDF 同样直接视为已入库，不重复下载
    arch_primary = sp / "archived" / primary.name
    if arch_primary.is_file() and arch_primary.stat().st_size > _MIN_VALID_PDF_BYTES:
        try:
            with open(arch_primary, "rb") as f:
                if b"%PDF" in f.read(1024):
                    saved_at = _remember_staged(data_dir, pid, arch_primary.name)
                    return {
                        "ok": True, "already_exists": True, "in_archive": True, "file_name": arch_primary.name,
                        "vault_rel_path": f"_staging/archived/{arch_primary.name}", "size_bytes": arch_primary.stat().st_size,
                        "saved_at": saved_at,
                    }
        except OSError:
            pass

    # 同名且已是有效 PDF：直接复用（不重复联网下载、不覆盖用户文件）
    if primary.is_file() and primary.stat().st_size > _MIN_VALID_PDF_BYTES:
        try:
            with open(primary, "rb") as f:
                if b"%PDF" in f.read(1024):
                    saved_at = _remember_staged(data_dir, pid, primary.name)
                    return {
                        "ok": True, "already_exists": True, "file_name": primary.name,
                        "vault_rel_path": f"_staging/{primary.name}", "size_bytes": primary.stat().st_size,
                        "saved_at": saved_at,
                    }
        except OSError:
            pass

    target = primary
    if target.exists():
        aid = re.sub(r"[^A-Za-z0-9.\-]", "", str(paper.get("arxiv_base_id") or ""))
        suffix = aid[:20] or hashlib.sha1(str(paper.get("title") or "").encode("utf-8")).hexdigest()[:6]
        n = 0
        while True:
            cand = sp / f"{base_name}-{suffix}{f'-{n}' if n else ''}.pdf"
            if not cand.exists():
                target = cand
                break
            n += 1

    urls = _candidate_urls(paper)
    if not urls:
        raise RuntimeError("该论文没有可尝试的 PDF 链接，可点「官方页面 ↗」在浏览器中查看。")

    dns_cache: dict[str, bool] = {}
    tmp_path = sp / f".pd-tmp-{uuid.uuid4().hex}.pdf"
    size_bytes = 0
    last_err = ""
    try:
        for u in urls:
            try:
                size_bytes = _stream_download(u, tmp_path, dns_cache)
                break
            except Exception as exc:
                last_err = str(exc)
                tmp_path.unlink(missing_ok=True)
        else:
            raise RuntimeError(f"未能下载到开放获取 PDF（{last_err[:80] or '网络或权限限制'}）。可点「官方页面 ↗」在浏览器中查看。")
        os.replace(tmp_path, target)
    finally:
        tmp_path.unlink(missing_ok=True)

    saved_at = _remember_staged(data_dir, pid, target.name)
    return {
        "ok": True, "already_exists": False, "file_name": target.name,
        "vault_rel_path": f"_staging/{target.name}", "size_bytes": size_bytes,
        "saved_at": saved_at,
    }
