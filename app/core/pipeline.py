"""检索 -> 去重 -> LLM 初筛 -> 中文精读 -> 人工确认 -> PDF 与登记 的任务流水线。"""
from __future__ import annotations

import heapq
import re
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from functools import lru_cache
from datetime import datetime, timedelta, timezone

from .arxiv_client import HTTP, fetch_fulltext_excerpt, scan_manual_ids, search_topic
from .conf_client import (
    CATALOG_BY_ID, ConfHTTP, ensure_abstracts, is_supported_conference, load_or_fetch_index,
    persist_abstract_cache, resolve_conference_year,
)
from .llm_client import LLMClient
from .pdf_export import TZ, render_pdf
from .storage import deduplicate_papers, identity_keys, read_json

EDITORIAL_FIELDS = ("tag", "venue", "problem", "method", "results", "questions", "evidence")


def bj_date(iso: str) -> str:
    try:
        return datetime.fromisoformat(iso).astimezone(TZ).strftime("%Y-%m-%d %H:%M")
    except Exception:
        return iso or "未知"


def venue_fallback(p: dict) -> str:
    if p.get("source_type") == "conference":
        return p.get("venue_official", "")
    if p.get("journal_ref"):
        return f"{p['journal_ref']}（据 arXiv 期刊引用字段）"
    if p.get("comment"):
        c = p["comment"][:90]
        if any(k in c.lower() for k in ("accepted", "cvpr", "iccv", "eccv", "aaai", "acm", "ieee", "neurips", "iclr", "icml")):
            return f"{c}（据 arXiv 备注，录用信息请再核对）"
    return "预印本；录用未确认"


def fallback_editorial(p: dict, reason: str = "") -> dict:
    base_ev = "已读会议官方摘要（模型字段兜底）" if p.get("source_type") == "conference" else "已读 arXiv 摘要（模型字段兜底）"
    return {
        "tag": "待人工整理",
        "venue": venue_fallback(p),
        "problem": "模型精读未完整返回，请点击“编辑解读”结合英文摘要补充研究动机、挑战或现有方法缺陷。",
        "method": "模型精读未完整返回，请点击“编辑解读”补充针对动机提出的核心方法与关键创新。",
        "results": "模型精读未完整返回，请结合原文核对所用数据集、指标数值及相对 SOTA 的提升幅度。",
        "questions": "该方法的核心假设在什么边界条件下会失效，原文实验是否验证了这些场景？",
        "evidence": f"{base_ev}（{reason[:60]}）" if reason else base_ev,
        "needs_review": True,
    }


STOPWORDS = {
    "with", "from", "based", "using", "their", "have", "into", "under", "over", "between",
    "towards", "toward", "approach", "methods", "method", "study", "learning", "via", "model",
}
TITLE_WORD_RE = re.compile(r"[A-Za-z][A-Za-z\-]{3,}")


class _TopicScorer:
    """单个主题的本地预筛参数预编译器：分词/正则只算一次，避免对整届数千篇逐篇重复分词。"""

    def __init__(self, topic: dict):
        terms = []
        for term in (topic.get("terms") or [])[:20]:
            t = term.casefold().strip()
            if t:
                terms.append((t, 9.0 + min(len(t.split()), 4) * 1.5))
        self.terms = terms
        rss_pat = topic.get("rss")
        self.rss_re = None
        if rss_pat:
            try:
                self.rss_re = re.compile(rss_pat, re.I)
            except re.error:
                self.rss_re = None
        self.feed_terms = tuple(term.casefold() for term in topic.get("terms", [])[:8])
        raw_words = {w.casefold().strip("-") for w in TITLE_WORD_RE.findall(topic.get("title", "") or "")}
        self.words = sorted(w for w in raw_words if w not in STOPWORDS and len(w) >= 4)[:30]  # 排序保证跨进程浮点累加顺序完全确定

    def score(self, p: dict) -> float:
        title_raw = p.get("title") or ""
        title = title_raw.casefold()
        abs_text = (p.get("abstract") or "").casefold()
        score = 0.0
        for t, w_score in self.terms:
            if t in title:
                score += w_score
            if abs_text and t in abs_text:
                score += 2.5
        feed_hit = False
        if self.rss_re is not None:
            try:
                feed_hit = self.rss_re.search(title_raw) is not None
            except Exception:
                feed_hit = False
        if not feed_hit:
            feed_hit = any(ft in title for ft in self.feed_terms)
        if feed_hit:
            score += 5.0
        for w in self.words:
            if w in title:
                score += 1.3
            elif abs_text and w in abs_text:
                score += 0.25
        return score


def _topic_key(topic: dict) -> tuple:
    return (
        topic.get("title") or "",
        tuple(topic.get("terms") or ()), topic.get("rss") or "",
    )


@lru_cache(maxsize=32)
def _scorer_for_key(key: tuple) -> _TopicScorer:
    title, terms, rss = key
    return _TopicScorer({"title": title, "terms": list(terms), "rss": rss})


def get_topic_scorer(topic: dict) -> _TopicScorer:
    return _scorer_for_key(_topic_key(topic))


def local_match_score(p: dict, topic: dict) -> float:
    """会议整届目录的本地关键词预筛（复用预编译主题打分器，分数口径保持不变）。"""
    return get_topic_scorer(topic).score(p)


def _extra_focus_booster(extra_focus: str):
    """本次临时特别方向：提取其中英文词做轻量本地预筛加权，帮助细分方向进入送 AI 的候选前 100。"""
    words = tuple(sorted(
        {w.casefold().strip("-") for w in TITLE_WORD_RE.findall(extra_focus or "")} - STOPWORDS
    ))[:8]
    if not words:
        return None

    def boost(p: dict) -> float:
        t_low = (p.get("title") or "").casefold()
        a_low = (p.get("abstract") or "").casefold()
        total = 0.0
        for w in words:
            if w in t_low:
                total += 4.0
            elif w in a_low:
                total += 0.8
        return total
    return boost


def archive_previous_unremoved(storage, max_scan: int = 25) -> dict:
    """下次正式推送开始前调用：把最近一批未归档、非 demo 的推送结果中仍保留（未被移出）的论文写入有价值库并打推送时间标签，同时进入去重库。"""
    with _REPLACE_LOCK:
        # 先用轻量 status.json 过滤 demo 并排序（只读几 KB 元信息，不把所有 result.json 全文解析进内存）；
        # 正式任务串行执行，created_at 先后顺序与 end 完成先后一致。
        cands = []
        for path in storage.jobs_dir.glob("*/result.json"):
            st = read_json(path.parent / "status.json", None)
            st = st if isinstance(st, dict) else {}
            if st.get("demo"):
                continue
            ts = None
            if st.get("created_at"):
                try:
                    ts = datetime.fromisoformat(str(st["created_at"]).replace("Z", "+00:00")).timestamp()
                except (ValueError, TypeError):
                    ts = None
            if ts is None:
                try:
                    ts = path.stat().st_mtime
                except OSError:
                    continue
            cands.append((ts, path))
        cands.sort(key=lambda x: x[0], reverse=True)
        # 只针对最近的一期正式结果；result.json 每次只读入当前候选这一份，用完迭代即释放
        for _, path in cands[:max(1, int(max_scan))]:
            res = read_json(path, None)
            if not isinstance(res, dict) or res.get("demo") or not res.get("job_id"):
                continue
            if res.get("valuable_archived_at"):
                break
            entries = []
            for t in res.get("topics") or []:
                for p in t.get("papers") or []:
                    entries.append({"paper": p, "topic_id": t.get("id", ""), "topic_title": t.get("title", "")})
            out = storage.commit_valuable_papers(entries, pushed_at_iso=str(res.get("end") or ""))
            res["valuable_archived_at"] = datetime.now(timezone.utc).isoformat()
            res["valuable_archived_count"] = len(entries)
            storage.save_job_result(res["job_id"], res)
            out["source_job_id"] = res.get("job_id")
            return out
        return {"valuable_added": 0, "dedup_added": 0, "source_job_id": None}



class JobManager:
    def __init__(self, storage):
        self.storage = storage
        self._lock = threading.RLock()
        self._jobs: dict[str, dict] = {}
        self._last_disk_ts: dict[str, float] = {}
        self._reap_interrupted_jobs()

    def _reap_interrupted_jobs(self) -> None:
        """启动时把磁盘上残留的 queued/running（上次进程退出遗留的假运行状态）标记为中断，避免前端无限停在旧进度。"""
        try:
            files = sorted(self.storage.jobs_dir.glob("*/status.json"), key=lambda p: p.stat().st_mtime, reverse=True)[:50]
        except OSError:
            return
        for fp in files:
            jid = fp.parent.name
            st = self.storage.load_job_status(jid)
            if st and st.get("status") in ("queued", "running"):
                logs = list(st.get("logs") or [])
                logs.append({"time": datetime.now(TZ).strftime("%H:%M:%S"), "text": "上次任务因服务重启中断，该任务记录已终止。"})
                st.update({"status": "error", "stage": "已中断", "error": "服务重启导致任务中断，请重新发起检索推送。", "logs": logs[-120:]})
                self.storage.save_job_status(jid, st)

    def start(self, params: dict) -> str:
        settings = self.storage.get_settings()
        try:
            per_topic_val = int(params.get("per_topic") or settings.get("per_topic", 3))
            days_val = int(params.get("days") or 14)
        except (TypeError, ValueError):
            raise ValueError("推送篇数等数值参数格式不正确。") from None
        merged = {
            "days": days_val,
            "per_topic": per_topic_val,
            # 以下三个仅作后台内部预算保留兼容，不再作为用户可调门槛：
            "candidate_limit": 120,
            "min_relevance": 0.0,
            "read_fulltext": bool(params.get("read_fulltext", settings["read_fulltext"])),
            "ignore_history": bool(params.get("ignore_history", False)),
            "manual_ids": [str(x).strip() for x in (params.get("manual_ids") or []) if str(x).strip()][:30],
            "demo": bool(params.get("demo", False)),
            "extra_focus": str(params.get("extra_focus") or "").strip()[:120],
            "source_mode": str(params.get("source_mode") or settings.get("source_mode") or "arxiv").strip(),
            "conference": str(params.get("conference") or settings.get("conference") or "CVPR").strip(),
            "conference_year": params.get("conference_year", settings.get("conference_year", 0)),
        }
        if merged["source_mode"] not in ("arxiv", "conf"):
            raise ValueError("推送来源模式无效（只支持仅 arXiv 或仅会议）。")
        if merged["source_mode"] != "arxiv":
            if not is_supported_conference(merged["conference"]):
                raise ValueError("所选会议尚未接入稳定抓取源，请到「设置 → 推送来源」选择已支持的会议。")
            cy = merged["conference_year"]
            if cy in (None, "", 0, "0", "latest"):
                merged["conference_year"] = 0
            else:
                cy = int(cy)
                if not (2000 <= cy <= datetime.now().year + 1):
                    raise ValueError("会议年份超出范围。")
                merged["conference_year"] = cy
        else:
            merged["conference_year"] = int(merged.get("conference_year") or 0) if str(merged.get("conference_year") or "0").lstrip("-").isdigit() else 0
        if not 1 <= merged["per_topic"] <= 20:
            raise ValueError("推送篇数需在 1~20 之间。")
        topics = self.storage.get_topics()["active"]
        if isinstance(params.get("topic_ids"), list):
            wanted = {str(x) for x in params["topic_ids"]}
            topics = [t for t in topics if t["id"] in wanted]
        if not topics and not merged["manual_ids"]:
            raise ValueError("当前没有选中的追踪主题。请到「设置 → 追踪主题」添加主题，或填写手动补入的 arXiv ID。")
        if not merged["demo"]:
            # 提前验证 Key，避免抓完 arXiv 才发现没配模型。
            LLMClient(settings)
        job_id = uuid.uuid4().hex[:12]
        status = {
            "id": job_id, "status": "queued", "stage": "排队中", "progress": 0,
            "logs": [], "error": "", "demo": merged["demo"], "has_result": False,
            "created_at": datetime.now(timezone.utc).isoformat(),
        }
        with self._lock:
            if any(j.get("status") in ("queued", "running") for j in self._jobs.values()):
                raise ValueError("已有正在运行的筛选任务，请等待它完成后再发起，避免重复消耗模型额度。")
            self._jobs[job_id] = status  # status 已是 queued，先原子占位防并发重入
            self._evict_finished_locked()
        if not merged["demo"]:
            # 归档在 self._lock 之外执行，避免阻塞前端 /api/status 轮询；当前任务已占位，期间并发新任务仍会被拒绝
            try:
                archive_previous_unremoved(self.storage)
            except Exception as exc:
                import sys as _sys
                print(f"[warn] 自动归档上一期有价值论文失败（不影响本次推送）：{exc}", file=_sys.stderr, flush=True)
        self.storage.save_job_status(job_id, status)
        with self._lock:
            self._last_disk_ts[job_id] = time.monotonic()
        t = threading.Thread(target=self._run, args=(job_id, topics, merged, settings), daemon=True)
        t.start()
        return job_id

    def active_job_ids(self) -> set[str]:
        """返回当前内存中处于 queued/running 的任务编号（供磁盘清理跳过运行中任务）。"""
        with self._lock:
            return {jid for jid, j in self._jobs.items() if j.get("status") in ("queued", "running")}

    def get_status(self, job_id: str) -> dict | None:
        with self._lock:
            if job_id in self._jobs:
                s = self._jobs[job_id]
                return {**s, "logs": list(s["logs"][-120:])}
        saved = self.storage.load_job_status(job_id)
        if saved:
            return {**saved, "logs": saved.get("logs", [])[-120:]}
        return None

    def _evict_finished_locked(self) -> None:
        """_jobs 只保留在跑任务和最近完成的任务（磁盘 status.json 已持久化，旧任务按需读盘即可，不常驻内存）。"""
        if len(self._jobs) <= 10:
            return
        done_ids = [jid for jid, s in self._jobs.items() if s.get("status") in ("done", "error")]
        done_ids.sort(key=lambda jid: self._jobs[jid].get("created_at") or "")
        for jid in done_ids[: max(0, len(self._jobs) - 10)]:
            self._jobs.pop(jid, None)
            self._last_disk_ts.pop(jid, None)

    def _update(self, job_id: str, **changes) -> None:
        with self._lock:
            status = self._jobs[job_id]
            status.update(changes)
            snapshot = {**status, "logs": list(status["logs"][-120:])}
            self._last_disk_ts[job_id] = time.monotonic()
        self.storage.save_job_status(job_id, snapshot)

    def _log(self, job_id: str, text: str, progress: int | None = None, stage: str | None = None) -> None:
        line = {"time": datetime.now(TZ).strftime("%H:%M:%S"), "text": text}
        snapshot = None
        with self._lock:
            status = self._jobs.get(job_id)
            if status is None:
                return
            status["logs"].append(line)
            if len(status["logs"]) > 200:
                status["logs"] = status["logs"][-150:]
            if progress is not None:
                status["progress"] = max(int(status["progress"]), min(100, int(progress)))
            if stage:
                status["stage"] = stage
            # 前端轮询读内存即时可见；磁盘 status.json 节流至最多 2 秒写一次，避免每条日志都重写文件
            now_m = time.monotonic()
            if now_m - self._last_disk_ts.get(job_id, 0.0) >= 2.0:
                self._last_disk_ts[job_id] = now_m
                snapshot = {**status, "logs": list(status["logs"][-120:])}
        if snapshot is not None:
            self.storage.save_job_status(job_id, snapshot)

    def _run(self, job_id: str, topics: list[dict], params: dict, settings: dict) -> None:
        self._update(job_id, status="running")
        try:
            result = self._pipeline(job_id, topics, params, settings)
            self.storage.save_job_result(job_id, result)
            self._log(job_id, f"全部完成：本期共入选 {result['summary']['total_selected']} 篇，已直接展示在网页卡片中（需要 PDF 时再手动点击生成）。", progress=100, stage="已生成网页推送")
            self._update(job_id, status="done", has_result=True)
        except Exception as exc:
            msg = str(exc) or type(exc).__name__
            self._log(job_id, f"任务中止：{msg}")
            self._update(job_id, status="error", error=msg, stage="出错中止")

    def _pipeline(self, job_id: str, topics: list[dict], params: dict, settings: dict) -> dict:
        per_topic = params["per_topic"]
        now = datetime.now(timezone.utc)
        if not topics and params["manual_ids"]:
            topics = [{"id": "manual_import", "title": "手动补入论文", "terms": [], "builtin": False}]
        extra_focus = params.get("extra_focus", "")
        extra_boost = _extra_focus_booster(extra_focus)
        if extra_focus:
            # 仅内存副本挂载本次临时方向（不落 topics.json、不污染打分器缓存），同时传给初筛与精读
            topics = [dict(t, extra_focus=extra_focus) for t in topics]
            self._log(job_id, f"本次特别方向（仅本次生效）：{extra_focus}", progress=6)
        http = HTTP(timeout=25, retries=1)
        rss_cache: dict = {}
        seen_filtered_ids = set()

        source_mode = params.get("source_mode") or "arxiv"
        use_arxiv = source_mode == "arxiv"
        use_conf = source_mode == "conf"

        coverage = {t["id"]: {"complete": True, "backend": "arxiv_api", "warnings": [], "total_hits": 0,
                              "raw_candidates": 0, "candidates_after_history": 0} for t in topics}
        arxiv_pool: dict[str, dict[str, dict]] = {t["id"]: {} for t in topics}
        manual_pool: list[dict] = []
        covered_days: dict[str, int] = {t["id"]: 0 for t in topics}
        ok_ranges: dict[str, list[tuple[int, int]]] = {t["id"]: [] for t in topics}

        def contiguous_days(tid: str) -> int:
            """从第 0 天起连续已成功覆盖的最大天数；中间失败区间之后的分段不算连续覆盖。"""
            merged: list[list[int]] = []
            for a, b in sorted(ok_ranges[tid]):
                if a >= b:
                    continue
                if merged and a <= merged[-1][1]:
                    if b > merged[-1][1]:
                        merged[-1][1] = b
                else:
                    merged.append([a, b])
            reach = 0
            for a, b in merged:
                if a <= reach:
                    reach = max(reach, b)
                else:
                    break
            return reach

        def _fetch_range(t: dict, span_days: int, min_days: int) -> dict:
            """查询 [min_days, span_days] 天区间；若命中超 limit 被截断，自动按天二分细分直到完整覆盖，杜绝静默漏段。"""
            limit = params["candidate_limit"]
            try:
                part = search_topic(http, t, now, span_days, limit, rss_cache, min_days=min_days)
            except Exception as exc:
                part = {"papers": [], "complete": False, "backend": "error", "total_hits": 0,
                        "warnings": [f"本主题 arXiv 检索异常：{exc}"], "truncated": False}
            api_ok = part.get("backend") == "arxiv_api"
            truncated = bool(part.get("truncated")) or int(part.get("total_hits") or 0) > limit
            if api_ok and truncated and span_days - min_days >= 2:
                mid = (min_days + span_days) // 2
                left = _fetch_range(t, mid, min_days)
                right = _fetch_range(t, span_days, mid)
                merged_rows, seen_b = [], set()
                for p in list(left.get("papers") or []) + list(right.get("papers") or []):
                    bid = p.get("arxiv_base_id")
                    if bid and bid not in seen_b:
                        seen_b.add(bid)
                        merged_rows.append(p)
                return {
                    "papers": merged_rows,
                    "complete": bool(left.get("complete", True)) and bool(right.get("complete", True)),
                    "backend": "arxiv_api",
                    "total_hits": int(left.get("total_hits") or 0) + int(right.get("total_hits") or 0),
                    "warnings": (list(left.get("warnings") or []) + list(right.get("warnings") or []))[:8],
                    "_range_ok": bool(left.get("_range_ok")) and bool(right.get("_range_ok")),
                }
            if api_ok and truncated and span_days - min_days < 2:
                part["warnings"] = list(part.get("warnings") or []) + [
                    f"单日区间内命中 {part.get('total_hits')} 篇过密，已取前 {limit} 篇，该细分区间标记覆盖不完整。"
                ]
            part["_range_ok"] = bool(api_ok and (not truncated or span_days - min_days < 2))
            return part

        def fetch_arxiv_slices(jobs: list[tuple[dict, int, int]]) -> dict[str, int]:
            """jobs = [(topic, span_days, min_days)]，只检索该天数区间并去重并入池，返回各主题新增未推送篇数。"""
            added_map: dict[str, int] = {t["id"]: 0 for t, _, _ in jobs}
            if not jobs:
                return added_map

            def _one(item):
                t, span_days, min_days = item
                part = _fetch_range(t, span_days, min_days)
                part_papers = part.get("papers", [])
                if params["ignore_history"]:
                    kept = part_papers
                else:
                    kept, excluded_pids = self.storage.filter_unseen(part_papers)
                    seen_filtered_ids.update(excluded_pids)
                span_txt = f"第 {min_days}~{span_days} 天区间" if min_days else f"最近 {span_days} 天"
                return t, part, kept, span_txt, min_days, span_days

            with ThreadPoolExecutor(max_workers=min(3, len(jobs))) as pool:
                futs = [pool.submit(_one, j) for j in jobs]
                for fut in as_completed(futs):
                    t, part, kept, span_txt, min_d, span_d = fut.result()
                    tid = t["id"]
                    if part.get("_range_ok"):
                        ok_ranges[tid].append((int(min_d), int(span_d)))
                    fresh = 0
                    for p in kept:
                        bid = p["arxiv_base_id"]
                        if bid not in arxiv_pool[tid]:
                            arxiv_pool[tid][bid] = p
                            fresh += 1
                    raw_n = len(part.get("papers", []))
                    cov = coverage[tid]
                    cov["raw_candidates"] = cov.get("raw_candidates", 0) + raw_n
                    cov["complete"] = bool(cov.get("complete", True)) and bool(part.get("complete", True))
                    cov["warnings"] = (list(cov.get("warnings") or []) + list(part.get("warnings") or []))[:12]
                    cov["backend"] = part.get("backend") or cov.get("backend")
                    cov["total_hits"] = cov.get("total_hits", 0) + int(part.get("total_hits") or 0)
                    added_map[tid] += fresh
                    self._log(job_id, f"arXiv「{t['title']}」{span_txt}新增未推送候选 {fresh} 篇（该段原始命中 {raw_n} 篇）。")
            for tid in added_map:
                covered_days[tid] = contiguous_days(tid)
            return added_map

        init_spans: dict[str, int] = {t["id"]: 14 for t in topics}
        if use_arxiv:
            self._log(job_id, f"开始检索 arXiv：按各主题上次推送登记时间自动确定起始窗口（从未登记默认 14 天）；AI 判断相关不足 {per_topic} 篇时再向前回溯。",
                      progress=3, stage="检索 arXiv 候选")
            init_jobs: list[tuple[dict, int, int]] = []
            for t in topics:
                tid = t["id"]
                last_at = self.storage.last_pushed_at_for_topic(tid)
                span = 14
                if last_at:
                    try:
                        last_dt = datetime.fromisoformat(last_at.replace("Z", "+00:00"))
                        if last_dt.tzinfo is None:
                            last_dt = last_dt.replace(tzinfo=timezone.utc)
                        gap_d = max(0.0, (now - last_dt.astimezone(timezone.utc)).total_seconds() / 86400.0)
                        # 间隔超过 12 天把初始窗口拉长到 gap+2 天（重叠缓冲内的已登记论文由 SQLite 去重排除）；最长不超过 180 天
                        span = min(180, max(14, int(gap_d) + 2))
                        if span > 14:
                            self._log(job_id, f"「{t['title']}」距上次推送登记约 {gap_d:.1f} 天，本轮 arXiv 起始窗口自动设为最近 {span} 天（已登记论文自动排除）。")
                    except (ValueError, TypeError):
                        pass
                init_spans[tid] = span
                # 初始窗口大于 14 天时切成 <=14 天的小段并发拉取，超 120 条的段内部还会自动二分，不漏间隔中段论文
                for s in range(0, span, 14):
                    init_jobs.append((t, min(span, s + 14), s))
            fetch_arxiv_slices(init_jobs)
        else:
            self._log(job_id, f"开始检索会议论文（整届论文集检索，无时间窗口限制），共 {len(topics)} 个主题。",
                      progress=3, stage="检索会议论文")

        # 手动补入的 arXiv 编号不受窗口限制
        if params["manual_ids"]:
            manual_papers, mwarn = scan_manual_ids(http, params["manual_ids"], days=14)
            for w in mwarn:
                self._log(job_id, "手动补入提示：" + w)
            manual_kept, manual_excluded = (manual_papers, []) if params["ignore_history"] else self.storage.filter_unseen(manual_papers)
            for pid in manual_excluded:
                seen_filtered_ids.add(pid)
                self._log(job_id, f"手动补入 {pid} 已在已推送历史中，已按去重规则跳过。")
            for p in manual_kept:
                p["manual"] = True
                manual_pool.append(p)
            self._log(job_id, f"手动补入可用论文 {len(manual_pool)} 篇（将进入主题匹配筛选）。")

        # 会议整届目录只抓一次（不受时间窗口限制）
        conf_pool: dict[str, list[dict]] = {t["id"]: [] for t in topics}
        conf_short_label = None
        if use_conf:
            conf_candidates = {t["id"]: [] for t in topics}
            conf_cov = {t["id"]: {"complete": True, "backend": "conference", "warnings": [], "total_hits": 0,
                                  "raw_candidates": 0, "candidates_after_history": 0} for t in topics}
            conf_short_label, _ = self._collect_conference_candidates(
                job_id, topics, params, conf_candidates, conf_cov, seen_filtered_ids,
            )
            for t in topics:
                tid = t["id"]
                conf_pool[tid] = conf_candidates[tid]
                cov = coverage[tid]
                ccov = conf_cov[tid]
                cov["complete"] = bool(cov.get("complete", True)) and bool(ccov.get("complete", True))
                cov["warnings"] = list(cov.get("warnings") or []) + list(ccov.get("warnings") or [])
                cov["backend"] = ccov.get("backend") or "conference"

        scorers = {t["id"]: get_topic_scorer(t) for t in topics}

        def merged_for(tid: str, topic: dict) -> list[dict]:
            rows = list(arxiv_pool.get(tid, {}).values()) + list(conf_pool.get(tid, [])) + list(manual_pool)
            dd = deduplicate_papers(rows)
            sc = scorers[tid].score
            dd.sort(key=lambda p: (
                1 if p.get("manual") else 0,
                sc(p) + (extra_boost(p) if extra_boost else 0.0),
                p.get("first_submission_date") or "",
            ), reverse=True)
            return dd

        used_max_days = max(14, max(covered_days.values())) if use_arxiv else 14
        source_summary = self._source_summary_label(params, conf_short_label, used_max_days)
        window_label = self._window_range_label(params, conf_short_label, used_max_days)

        if params["demo"]:
            topic_candidates = {t["id"]: merged_for(t["id"], t) for t in topics}
            return self._demo_result(job_id, topics, topic_candidates, coverage, now, now - timedelta(days=used_max_days),
                                     params, seen_filtered_ids, source_summary, window_label)

        # 自适应窗口循环：初始窗口（跟随各主题上次登记间隔，≥14 天）→ 不足时继续按 28 / 56 / 112 / 180 天向前补查未覆盖区间
        loop_plan = [None, 28, 56, 112, 180] if use_arxiv else [None]
        satisfied_tids: set[str] = set()
        topic_lists: dict[str, list[dict]] = {t["id"]: [] for t in topics}
        nominees: dict[str, list[dict]] = {t["id"]: [] for t in topics}
        selection_errors: dict[str, str] = {}
        topic_candidates: dict[str, list[dict]] = {t["id"]: [] for t in topics}
        llm = LLMClient(settings)

        for step_idx, step in enumerate(loop_plan):
            refreshed_tids: set[str] = set()
            if step is None:
                refreshed_tids = {t["id"] for t in topics}
            else:
                span_days = int(step)
                targets = [t for t in topics if t["id"] not in satisfied_tids and covered_days.get(t["id"], 0) < span_days]
                if targets:
                    refreshed_tids = {t["id"] for t in targets}
                    min_vals = sorted({covered_days[t["id"]] for t in targets})
                    span_txt = "、".join(f"{m}~{span_days} 天" for m in min_vals)
                    self._log(
                        job_id,
                        f"部分主题当前 AI 相关论文不足 {per_topic} 篇，自动向前回溯 arXiv 第 {span_txt} 区间…",
                        progress=22, stage="自动回溯时间窗",
                    )
                    # 某一段为 0 不再提前判死刑（节假日周可能为空但更早区间仍有论文）；接口失败段不推进连续覆盖游标，下轮自动重试
                    fetch_arxiv_slices([(t, span_days, covered_days[t["id"]]) for t in targets])
                    used_max_days = max(used_max_days, max(covered_days[t["id"]] for t in targets))
            # 此前所有已入选论文（包括未满额主题上轮选中的）一律锁定保留，不会因本地分重排挤出前 100 而丢失
            assigned: dict[str, str] = {}
            prev_lists = topic_lists
            topic_lists = {}
            for t in topics:
                tid = t["id"]
                keep = []
                for p in prev_lists.get(tid) or []:
                    pid = p["arxiv_base_id"]
                    if pid not in assigned:
                        assigned[pid] = tid
                        keep.append(p)
                topic_lists[tid] = keep

            # 只对未满额且本轮候选池有新增的主题调 LLM；候选排除已锁定论文，减少无效 token
            need_topics = [t for t in topics if t["id"] not in satisfied_tids]
            llm_inputs: dict[str, list[dict]] = {}
            for t in need_topics:
                tid = t["id"]
                if tid not in refreshed_tids:
                    nominees[tid] = []
                    continue
                topic_candidates[tid] = merged_for(tid, t)
                llm_inputs[tid] = [p for p in topic_candidates[tid] if p["arxiv_base_id"] not in assigned][:100]  # 内部预算前 100，非用户门槛
                if not llm_inputs[tid]:
                    nominees[tid] = []
                    selection_errors[tid] = "检索范围内未找到更多未推送的新候选。"
                else:
                    selection_errors.pop(tid, None)

            select_targets = [t for t in need_topics if t["id"] in llm_inputs and llm_inputs[t["id"]]]
            if select_targets:
                self._log(job_id, "开始 AI 相关性初筛：由模型判断候选是否与主题真正相关，不设分数门槛、不强行凑数。",
                          progress=34, stage="AI 相关性初筛")
            done_count = 0
            if select_targets:
                with ThreadPoolExecutor(max_workers=min(3, len(select_targets))) as pool:
                    futs = {pool.submit(self._select_one_topic, llm, t, llm_inputs[t["id"]], per_topic): t
                            for t in select_targets}
                    for fut in as_completed(futs):
                        t = futs[fut]
                        tid = t["id"]
                        try:
                            nominees[tid], _note = fut.result()
                            selection_errors.pop(tid, None)
                            self._log(job_id, f"「{t['title']}」AI 判断新增相关候选 {len(nominees[tid])} 篇：{_note[:70]}")
                        except Exception as exc:
                            selection_errors[tid] = f"AI 初筛失败：{exc}"
                            nominees[tid] = []
                            self._log(job_id, f"主题「{t['title']}」初筛出错：{exc}")
                        done_count += 1
                        self._log(job_id, "初筛批次推进中…", progress=34 + int(20 * done_count / len(select_targets)))
                non_empty_targets = [t["id"] for t in select_targets]
                if non_empty_targets and all(tid in selection_errors and not nominees[tid] for tid in non_empty_targets):
                    first_err = next(selection_errors[tid] for tid in non_empty_targets if selection_errors[tid])
                    raise RuntimeError(f"AI 初筛未能完成（所有有候选的主题均失败）。首个错误：{first_err}")

            # 跨主题全局去重分配：只在未满足主题间为剩余名额分配新候选（已选保留项已在 assigned 中占位）
            paper_by_base = {}
            for plist in llm_inputs.values():
                for p in plist:
                    paper_by_base[p["arxiv_base_id"]] = p

            changed = True
            while changed:
                changed = False
                for topic in need_topics:
                    tid = topic["id"]
                    if len(topic_lists[tid]) >= per_topic:
                        continue
                    for cand in nominees.get(tid, []):
                        pid = cand["id"]
                        if pid in assigned or pid not in paper_by_base:
                            continue
                        assigned[pid] = tid
                        p = dict(paper_by_base[pid])
                        p["relevance_score"] = float(cand.get("relevance", 0) or 0)
                        p["selection_reason"] = cand.get("reason", "")
                        p["digest_topic"] = tid
                        p["digest_topic_title"] = topic["title"]
                        topic_lists[tid].append(p)
                        changed = True
                        break

            for t in topics:
                if len(topic_lists[t["id"]]) >= per_topic:
                    satisfied_tids.add(t["id"])
            short_tids = [t["id"] for t in topics if len(topic_lists[t["id"]]) < per_topic]
            self._log(job_id, f"本轮跨主题去重后累计入选 {sum(len(v) for v in topic_lists.values())} 篇。", progress=58)
            if not use_arxiv or not short_tids or step_idx >= len(loop_plan) - 1:
                break
            if short_tids and all(selection_errors.get(tid, "").startswith("AI 初筛失败") for tid in short_tids):
                break

        start = now - timedelta(days=used_max_days)
        source_summary = self._source_summary_label(params, conf_short_label, used_max_days)
        window_label = self._window_range_label(params, conf_short_label, used_max_days)
        if source_mode == "arxiv":
            scope_desc = f"arXiv 近 {used_max_days} 天未推送论文"
        else:
            scope_desc = f"{conf_short_label} 整届论文集"
        shortfall_reason: dict[str, str] = {}
        for t in topics:
            tid = t["id"]
            n = len(topic_lists[tid])
            if n >= per_topic:
                continue
            if selection_errors.get(tid) and not nominees.get(tid) and selection_errors[tid].startswith("AI 初筛失败"):
                shortfall_reason[tid] = f"{selection_errors[tid]}，未强行填充。"
            elif n == 0:
                shortfall_reason[tid] = f"没有相关的新论文了（已检索 {scope_desc}，AI 判断无符合主题的新论文，宁缺毋滥）。"
            else:
                shortfall_reason[tid] = f"实际收录 {n} 篇（目标 {per_topic} 篇）：检索 {scope_desc} 后 AI 判断无更多相关新论文，不再凑数。"

        assigned_papers = {p["arxiv_base_id"]: p for plist in topic_lists.values() for p in plist}
        shortlist_count = len(assigned_papers)

        # 可选：抓取 arXiv HTML 正文辅助精读（会议论文不调用 arXiv HTML 接口）
        arxiv_only = {pid: p for pid, p in assigned_papers.items() if p.get("source_type") != "conference"}
        fulltext_notes = {}
        if params["read_fulltext"] and arxiv_only:
            self._log(job_id, f"正在尝试读取 {len(arxiv_only)} 篇 arXiv 论文的 HTML 正文节选（失败自动退回摘要）…", progress=63, stage="核对原文与版本")
            plist = list(arxiv_only.values())
            with ThreadPoolExecutor(max_workers=3) as pool:
                futs = {pool.submit(fetch_fulltext_excerpt, http, p["arxiv_base_id"]): p["arxiv_base_id"] for p in plist}
                ok_n = 0
                for fut in as_completed(futs):
                    pid = futs[fut]
                    excerpt, ok = fut.result()
                    assigned_papers[pid]["fulltext_excerpt"] = excerpt
                    if ok:
                        ok_n += 1
            extra_note = f"另有 {len(assigned_papers) - len(arxiv_only)} 篇会议论文按官方摘要精读。" if len(assigned_papers) != len(arxiv_only) else "其余按摘要精读。"
            self._log(job_id, f"正文节选读取成功 {ok_n}/{len(plist)} 篇，{extra_note}")
        elif params["read_fulltext"] and assigned_papers:
            self._log(job_id, "本次入选均为会议正式论文，直接按官方摘要精读。", progress=63)
        else:
            self._log(job_id, "本次按标题与摘要精读（如需正文辅助可在首页勾选“读取 HTML 正文”）。", progress=63)

        # 3. LLM 中文精读
        self._log(job_id, "开始撰写中文精读卡片（每主题最多一组并行请求）…", progress=66, stage="撰写中文精读")
        editorial_by_id: dict[str, dict] = {}
        topic_notes: dict[str, str] = {}
        target_topics = [t for t in topics if topic_lists[t["id"]]]
        with ThreadPoolExecutor(max_workers=min(3, max(1, len(target_topics)))) as pool:
            futs = {pool.submit(self._editorial_one_topic, llm, t, topic_lists[t["id"]], per_topic): t for t in target_topics}
            for fut in as_completed(futs):
                t = futs[fut]
                tid = t["id"]
                try:
                    notes, items = fut.result()
                    topic_notes[tid] = notes
                    own_ids = {p["arxiv_base_id"] for p in topic_lists[tid]}
                    for item in items:
                        if item["id"] in own_ids:
                            editorial_by_id[item["id"]] = item
                except Exception as exc:
                    self._log(job_id, f"「{t['title']}」中文解读接口报错，已保留候选并提供占位字段供手动编辑：{exc}")
                    topic_notes[tid] = f"本主题模型精读请求失败（{str(exc)[:80]}），已保留入选候选，可点击“编辑解读”手动补充。"
                progress_now = min(95, 66 + int(29 * (len(editorial_by_id) / max(1, shortlist_count))))
                self._log(job_id, f"「{t['title']}」精读卡片处理完毕。", progress=progress_now)

        # 组装最终结构
        out_topics = []
        total_selected = 0
        for topic in topics:
            tid = topic["id"]
            papers = []
            for p in topic_lists[tid]:
                pid = p["arxiv_base_id"]
                ed = editorial_by_id.get(pid)
                if not ed:
                    ed = fallback_editorial(p)
                item = {k: str(ed.get(k) or fallback_editorial(p)[k]).strip() for k in EDITORIAL_FIELDS}
                merged_paper = {k: v for k, v in p.items() if k not in ("fulltext_excerpt", "_abstract_source", "_detail_url", "_pdf_url_index")}
                merged_paper.update(item)
                if merged_paper.get("source_type") == "conference":
                    # 会议来源以官方目录信息为准，避免模型误写为“预印本；录用未确认”
                    merged_paper["venue"] = venue_fallback(merged_paper)
                if ed.get("needs_review"):
                    merged_paper["needs_review"] = True
                merged_paper["digest_topic"] = tid
                merged_paper["digest_topic_title"] = topic["title"]
                papers.append(merged_paper)
            total_selected += len(papers)
            cov = coverage.get(tid, {"complete": True, "warnings": []})
            default_note = (f"检索候选 {len(topic_candidates.get(tid, []))} 篇，最终收录 {len(papers)} 篇。")
            short_msg = shortfall_reason.get(tid, "")
            final_note = topic_notes.get(tid) or default_note
            if short_msg and short_msg not in final_note:
                final_note = f"{final_note} {short_msg}".strip()
            out_topics.append({
                "id": tid, "title": topic["title"],
                "note": final_note, "empty_reason": (short_msg or "本主题没有符合要求的新论文。"),
                "complete": bool(cov.get("complete", True)), "warnings": cov.get("warnings", []),
                "candidates": len(topic_candidates.get(tid, [])), "papers": papers,
                "source_label": cov.get("source_label") or source_summary,
            })

        return {
            "job_id": job_id, "demo": False, "start": start.isoformat(), "end": now.isoformat(),
            "days": used_max_days, "per_topic": per_topic, "min_relevance": 0,
            "ignore_history": params["ignore_history"], "topics": out_topics,
            "source_mode": params.get("source_mode", "arxiv"),
            "extra_focus": params.get("extra_focus", ""),
            "source_label": source_summary, "window_label": window_label,
            "summary": {
                "total_selected": total_selected,
                "total_candidates": sum(len(v) for v in topic_candidates.values()),
                "filtered_seen": len(seen_filtered_ids),
            },
        }

    @staticmethod
    def _source_summary_label(params: dict, conf_short_label: str | None, days: int) -> str:
        mode = params.get("source_mode") or "arxiv"
        cid = params.get("conference") or "CVPR"
        cname = CATALOG_BY_ID.get(cid, {}).get("abbr") or cid
        cshort = conf_short_label or cname
        if mode == "arxiv":
            return "仅 arXiv（近 14 天）" if days <= 14 else f"仅 arXiv（本次检索至近 {days} 天）"
        return f"仅 {cshort}"

    @staticmethod
    def _window_range_label(params: dict, conf_short_label: str | None, days: int) -> str:
        mode = params.get("source_mode") or "arxiv"
        if mode == "arxiv":
            return f"范围：arXiv 近 {days} 天" + ("（起始随上次登记间隔调整，不足自动向前回溯）" if days > 14 else "（默认近 2 周）")
        return f"范围：{conf_short_label} 论文集（整届收录，无时间窗口限制）"

    def _collect_conference_candidates(self, job_id: str, topics: list[dict], params: dict,
                                       topic_candidates: dict, coverage: dict, seen_filtered_ids: set):
        """抓取选定 CCF A 会议整届论文目录 -> 各主题本地预筛 -> 合并候选补官方摘要 -> 按主题相关度排序入围。"""
        from .conf_client import CATALOG_BY_ID, display_abbr

        chttp = ConfHTTP(timeout=30, retries=2)
        cid = params["conference"]
        requested_year = params.get("conference_year") or 0
        try:
            year = resolve_conference_year(cid, requested_year, chttp)
        except Exception as exc:
            raise ValueError(f"无法确定 {cid} 的可用会议年份：{exc}") from None
        short_label = f"{display_abbr(cid)} {year}"
        self._log(job_id, f"正在载入 {short_label} 论文目录（年份来源：{'自动最新已发布' if not requested_year else '手动指定'}）…",
                  progress=8, stage="检索会议论文")
        cache_dir = self.storage.data_dir / "conf_cache"
        try:
            index_data, from_cache = load_or_fetch_index(
                cache_dir, cid, year, chttp,
                log=lambda msg: self._log(job_id, msg),
            )
        except ValueError:
            raise
        except Exception as exc:
            raise ValueError(f"{short_label} 目录抓取失败：{exc}（若为当年新会议请确认官网论文集是否已上架，或在设置中改选其他年份）") from None

        pool = index_data["papers"]
        if not pool:
            raise ValueError(f"{short_label} 官方目录为空，无法检索。请检查所选年份是否已正式出版。")

        self._log(job_id, f"{short_label} 目录共 {len(pool)} 篇正式论文（{'复用本地完整缓存目录' if from_cache else '已重新抓取更新目录'}）。",
                  progress=12)

        # 各主题本地预筛：预编译打分器 + 堆选择 Top-K（O(N log K)，不生成整届全量排序列表）
        conf_scorers = {t["id"]: get_topic_scorer(t) for t in topics}
        eb = _extra_focus_booster(params.get("extra_focus"))
        pre_n = min(len(pool), max(params["per_topic"] * 15, 60))
        per_topic_ranked: dict[str, list[tuple[float, dict]]] = {}
        for topic in topics:
            sc = conf_scorers[topic["id"]].score
            score_fn = (lambda p, _s=sc: _s(p) + eb(p)) if eb else sc
            # (-索引) 保证同分时仍按原目录顺序稳定排序，与原先全量稳定排序结果完全一致
            top = heapq.nlargest(pre_n, ((score_fn(p), -i, i) for i, p in enumerate(pool)))
            chosen = [(score, pool[i]) for score, _, i in top if score > 0]
            if not chosen and top:  # 全 0 冷门术语兜底前 20 篇交 AI 判断，不抛错也不强行入库
                chosen = [(top[k][0], pool[top[k][2]]) for k in range(min(20, len(top)))]
            per_topic_ranked[topic["id"]] = chosen

        # 轮转交织合并各主题预筛集，保证多主题公平且总量可控（<= 260 篇并发补摘要）
        union_list, union_ids = [], set()
        max_round = max(len(v) for v in per_topic_ranked.values())
        for r in range(max_round):
            for tid, rows in per_topic_ranked.items():
                if r < len(rows):
                    p = rows[r][1]
                    key = p["arxiv_base_id"]
                    if key not in union_ids:
                        union_ids.add(key)
                        union_list.append(p)
        union_cap = 160 if (CATALOG_BY_ID.get(cid) or {}).get("adapter") in ("crossref_acmmm", "tog_crossref") else 260
        union_list = union_list[:union_cap]

        total_need = len(union_list)
        state = {"logged_pct": 0}
        lock = threading.Lock()

        def on_progress(done, total):
            pct = int(100 * done / max(1, total))
            milestone = (pct // 20) * 20
            with lock:
                if milestone > state["logged_pct"] and milestone >= 20:
                    state["logged_pct"] = milestone
                    self._log(
                        job_id,
                        f"{short_label} 候选摘要补全进度 {done}/{total}（{milestone}%）…",
                        progress=20 + int(12 * done / max(1, total)),
                    )

        self._log(job_id, f"按各主题关键词从整届 {len(pool)} 篇中预筛出 {total_need} 篇候选，开始并发补全官方摘要与 PDF 链接…",
                  progress=21, stage="补全会议摘要")
        ensure_abstracts(union_list, chttp, on_progress)
        try:
            persist_abstract_cache(index_data, union_list)
        except Exception:
            pass

        has_abs = sum(1 for p in union_list if p.get("abstract"))
        no_abs = total_need - has_abs
        self._log(job_id, f"摘要补全完成：{has_abs} 篇有摘要，{no_abs} 篇未获取到公开摘要（无摘要条目不会送入 AI 精读）。",
                  progress=32)

        # 写回各主题候选：有摘要优先，按新（含摘要的）本地得分排序；历史去重在相关候选阶段执行
        union_by_id = {p["arxiv_base_id"]: p for p in union_list}
        union_history_excluded = set()
        for topic in topics:
            tid = topic["id"]
            ordered = []
            for score0, orig in per_topic_ranked[tid]:
                p = union_by_id.get(orig["arxiv_base_id"])
                if not p or not p.get("abstract"):
                    continue
                s_abs = conf_scorers[tid].score(p) + (eb(p) if eb else 0.0)
                ordered.append((s_abs, p))
            ordered.sort(key=lambda x: x[0], reverse=True)

            dedup_ordered, seen_local = [], set()
            for _, p in ordered:
                pid = p["arxiv_base_id"]
                if pid in seen_local:
                    continue
                seen_local.add(pid)
                dedup_ordered.append(p)
            kept, excl_ids = (dedup_ordered, []) if params["ignore_history"] else self.storage.filter_unseen(dedup_ordered)
            excluded_here = len(excl_ids)
            union_history_excluded.update(excl_ids)
            seen_filtered_ids.update(union_history_excluded)

            manual_part = [x for x in (topic_candidates.get(tid) or []) if x.get("manual")]
            topic_candidates[tid] = manual_part + kept

            cov = coverage[tid]
            cov["conference_label"] = short_label
            cov["raw_candidates"] = (cov.get("raw_candidates") or 0) + len(pool)
            cov["candidates_after_history"] = len(topic_candidates[tid])
            cov["backend"] = index_data.get("backend") or "conference"
            cov["complete"] = bool(index_data.get("complete", True))
            cov["warnings"] = list(index_data.get("warnings") or [])
            if no_abs and index_data.get("complete", True):
                cov["warnings"] = list(cov.get("warnings") or []) + [
                    f"预筛入围的 {total_need} 篇候选中有 {no_abs} 篇详情页未返回摘要，已自动跳过无摘要项。"
                ]

        return short_label, list(index_data.get("warnings") or [])

    def _demo_result(self, job_id, topics, topic_candidates, coverage, now, start, params, seen_filtered_ids,
                     source_label: str = "", window_label: str = "") -> dict:
        self._log(job_id, "演示模式：不调用模型 API，使用真实近期论文元数据填充示例文案以预览网页卡片效果。", progress=70, stage="生成演示预览")
        out_topics = []
        total = 0
        for t in topics:
            tid = t["id"]
            chosen = topic_candidates.get(tid, [])[: min(params["per_topic"], 2)]
            papers = []
            for p in chosen:
                q = dict(p)
                q.update({
                    "tag": "演示标签",
                    "venue": venue_fallback(p),
                    "problem": "【演示文案】研究动机占位：说明论文要解决什么挑战、现有方法有什么缺陷。" + (p.get("abstract") or "")[:50] + "…",
                    "method": "演示占位：正式运行时模型会合并说明核心方法与关键创新，讲清它如何回应研究动机。",
                    "results": "演示占位：正式运行时模型会列出数据集、指标结果和相对 SOTA 的提升幅度（摘要未报告则如实注明）。",
                    "questions": "在训练分布之外的复杂场景下，该方法的核心假设是否仍然成立，误差会如何变化？（演示提问）",
                    "evidence": "演示模式（真实标题/作者/链接/日期 + 模拟解读文案）",
                    "relevance_score": 9.0,
                    "selection_reason": "演示模式直接按提交日期选取。",
                    "digest_topic": tid,
                    "digest_topic_title": t["title"],
                })
                papers.append(q)
            total += len(papers)
            cov = coverage.get(tid, {"complete": True, "warnings": []})
            out_topics.append({
                "id": tid, "title": t["title"],
                "note": "演示预览：展示真实候选排版效果。点击“生成 PDF”可测试导出，登记功能仅对正式运行开放。",
                "complete": bool(cov.get("complete", True)), "warnings": cov.get("warnings", []),
                "candidates": len(topic_candidates.get(tid, [])), "papers": papers,
                "source_label": source_label,
            })
        return {
            "job_id": job_id, "demo": True, "start": start.isoformat(), "end": now.isoformat(),
            "days": max(1, round((now - start).total_seconds() / 86400)), "per_topic": params["per_topic"], "min_relevance": params["min_relevance"],
            "ignore_history": params["ignore_history"], "topics": out_topics,
            "source_mode": params.get("source_mode", "arxiv"), "extra_focus": params.get("extra_focus", ""),
            "source_label": source_label, "window_label": window_label,
            "summary": {"total_selected": total, "total_candidates": sum(len(v) for v in topic_candidates.values()), "filtered_seen": len(seen_filtered_ids)},
        }

    @staticmethod
    def _select_one_topic(llm: LLMClient, topic: dict, candidates: list[dict], per_topic: int):
        items = []
        for p in candidates:
            is_conf = p.get("source_type") == "conference"
            items.append({
                "id": p["arxiv_base_id"], "title": p["title"],
                "published": (f"{p.get('venue_official', '')} 正式会议论文" if is_conf else (p.get("first_submission_date") or "")[:10]),
                "source_type": "conference" if is_conf else "arxiv",
                "categories": (p.get("categories") or [])[:4],
                "comment": (p.get("comment") or "")[:200], "journal_ref": (p.get("journal_ref") or "")[:120],
                "abstract": (p.get("abstract") or "")[:1800], "manual": bool(p.get("manual")),
            })
        max_nominees = min(len(items), max(per_topic * 2, per_topic + 3))
        system = (
            "你是严格的科研文献初筛编辑。根据给定研究主题与英文检索关键词，从候选论文中挑出与主题真正相关的论文。\n"
            "规则：1) 排除标题或摘要碰巧含关键词但研究对象/任务不符的论文；纯上游方法只有在具备清晰迁移路径时才可入选。"
            "2) 按真实相关度从高到低排序返回，最多返回 max_return 篇。relevance 为 0~10 的相关度分数（仅用于排序展示）。"
            "严格把关、宁缺毋滥：只有研究对象、任务或方法与主题确实相关的论文才可入选，严禁为凑满数量而纳入勉强沾边或不相关的论文；"
            "若候选中没有真正相关的论文，selected 直接返回空数组 []，并在 topic_note 里说明未找到相关论文。"
            "3) 手动补入（manual=true）的候选用户已明确感兴趣，只要与任一主题相关就应优先保留并给出合适相关度。"
            "4) 只返回 JSON：{\"topic_note\":\"一句话概括本期候选整体情况或说明没有相关论文\",\"selected\":[{\"id\":\"候选的 id 原值\",\"relevance\":8.5,\"reason\":\"20字内中文理由\"}]}，id 必须原样取自候选的 id 字段（不要改写成 arXiv 链接）。"
        )
        extra_focus = (topic.get("extra_focus") or "").strip()
        payload = {"topic": topic["title"], "keywords": (topic.get("terms") or [])[:20], "max_return": max_nominees,
                   "candidates": items}
        if extra_focus:
            system += ("\n5) 本次用户临时指定了特别关注的细分方向（见输入 extra_focus）：在与研究主题及关键词相关的前提下，"
                       "优先挑选与 extra_focus 贴合的论文，并在 reason 中点明契合点；但仍严禁为迎合 extra_focus 选入偏离主题或勉强沾边的论文。")
            payload["extra_focus"] = extra_focus
        out = llm.chat_json(system, payload, max_tokens=4096, temperature=0.1)
        valid_ids = {p["arxiv_base_id"] for p in candidates}
        nominees, seen = [], set()
        for row in out.get("selected") or []:
            raw_id = str(row.get("id") or "").strip()
            pid = raw_id if raw_id in valid_ids else raw_id.replace("arXiv:", "").strip()
            if pid in valid_ids and pid not in seen:
                try:
                    rel = float(row.get("relevance", 7))
                except (TypeError, ValueError):
                    rel = 7.0
                seen.add(pid)
                nominees.append({"id": pid, "relevance": rel, "reason": str(row.get("reason") or "")[:120]})
            if len(nominees) >= max_nominees:
                break
        note = str(out.get("topic_note") or f"模型返回 {len(nominees)} 篇相关候选。")
        return nominees, note

    @staticmethod
    def _editorial_one_topic(llm: LLMClient, topic: dict, papers: list[dict], per_topic: int):
        items = []
        for p in papers:
            authors = p.get("authors") or []
            author_str = ", ".join(authors[:8]) + (f" et al.（共 {len(authors)} 人）" if len(authors) > 8 else "")
            row = {
                "id": p["arxiv_base_id"], "title": p["title"], "authors": author_str,
                "first_submission_bj": bj_date(p.get("first_submission_date", "")),
                "latest_version": p.get("latest_version", "v1"), "doi": p.get("doi", ""),
                "arxiv_comment": (p.get("comment") or "")[:300], "journal_ref": p.get("journal_ref") or "",
                "abstract": p.get("abstract") or "",
                "source_type": p.get("source_type", "arxiv"),
                "venue_official": p.get("venue_official", ""),
                "evidence_note": p.get("evidence_note") or "",
            }
            if p.get("fulltext_excerpt"):
                row["fulltext_excerpt"] = p["fulltext_excerpt"]
            items.append(row)
        has_ft = any(p.get("fulltext_excerpt") for p in papers)
        system = (
            "你是计算机视觉/人工智能方向的资深论文精读编辑，为研究生导师撰写中文论文推送卡片。\n"
            "硬性要求：\n"
            "1) 只能依据输入的摘要与提供的正文节选写作；严禁编造未报告的实验数字、数据集名称、提升幅度或会议录用状态。"
            "若 source_type='conference'（正式会议论文集论文），venue 直接写输入中的 venue_official（如 CVPR 2026），不要写预印本或附加其他标签；"
            "若为 arXiv 预印本，备注若明确提到会议名可写进 venue 并注明据作者备注，否则 venue 写“预印本；录用未确认”。\n"
            "2) 每篇论文恰好输出 tag、venue、problem、method、results、questions、evidence 七个字段，全部为非空字符串；"
            "不要输出 innovation、actual_work、takeaway、caution 或其他多余字段。\n"
            "3) 各内容字段写法要求（具体、不空泛、不夸大）：\n"
            "   - tag：4~10 个汉字的短标签（如“触觉多人网格”）。\n"
            "   - problem（研究动机）：2~3 句（约 60~120 字），写清方法动机——要解决什么具体挑战，或现有方法存在什么关键缺陷/局限（不要只写宽泛领域背景）。\n"
            "   - method（核心方法与创新）：3~4 句（约 100~170 字），把核心方法与主要创新合并成一段，讲清针对上述研究动机提出了什么关键机制、流程或设计，相对已有做法的新意是什么、如何回应这个动机。\n"
            "   - results（实验结果）：2~3 句（约 60~120 字），写清在什么数据集/基准上验证、取得了什么指标结果、相对现有 SOTA 好多少。只能写摘要/正文节选里明确出现的数字与对比结论；"
            "若摘要只给了指标数值没给相对 SOTA 提升幅度，必须如实写“摘要未给出相对 SOTA 的具体提升幅度”；若没提对比基线或数据集名称，也要明确指出摘要未说明，严禁自行推算或补造 SOTA 数字。\n"
            "   - questions（可能存在的问题或不足）：写 2~3 个值得读者打开原文核查的具体问题，用编号或换行分开，每个问题都必须以中文问号“？”结尾。"
            "一律用提问方式引导读者自己去看原文判断，严禁写成断言式的批评结论、改进建议或“作者应该……”的句式；"
            "问题要紧扣这篇论文可核查的点，例如核心假设在什么条件下成立、实验设置或基线对比是否公平充分、泛化/效率/失败案例是否报告、跨域迁移边界等，避免泛泛而谈的“未来工作展望”。\n"
            "4) evidence：会议论文写 evidence_note（若非空）或“已读官方会议摘要”，arXiv 论文写“已读 arXiv 摘要”或在提供正文节选时写“已读 arXiv 摘要与 HTML 正文节选”。\n"
            "5) note 用 1~2 句中文写本主题本期小结；若不足 3 篇或数量偏少，如实说明合格新论文数量情况。\n"
            "只返回 JSON：{\"note\":\"...\",\"papers\":[{\"id\":\"原样编号\",\"tag\":\"...\",\"venue\":\"...\",\"problem\":\"...\",\"method\":\"...\",\"results\":\"...\",\"questions\":\"...\",\"evidence\":\"...\"}]}"
        )
        payload = {"topic": topic["title"], "keywords": (topic.get("terms") or [])[:20], "max_per_topic": per_topic,
                   "has_fulltext": has_ft, "papers": items}
        extra_focus = (topic.get("extra_focus") or "").strip()
        if extra_focus:
            system += "\n补充：输入中的 extra_focus 是用户本次临时特别关注的细分方向，在贴合论文真实内容的前提下，method 的创新解读与主题 note 侧重该方向，questions 中至少一个问题围绕该方向提出。"
            payload["extra_focus"] = extra_focus
        out = llm.chat_json(system, payload, max_tokens=8192, temperature=0.2)
        clean_items = []
        for x in (out.get("papers") or []):
            if isinstance(x, dict) and str(x.get("id") or "").strip():
                item = dict(x)
                item["id"] = str(x["id"]).strip()
                clean_items.append(item)
        return str(out.get("note") or ""), clean_items


# ---------- PDF 交付与历史登记 ----------
def create_delivery(job_id: str, payload: dict, storage, settings: dict) -> dict:
    result = storage.load_job_result(job_id)
    if not result:
        raise ValueError("未找到该次筛选结果，请重新运行检索与筛选。")
    topic_meta = {t["id"]: t for t in result["topics"]}
    paper_meta = {}
    for t in result["topics"]:
        for p in t["papers"]:
            paper_meta[p["arxiv_base_id"]] = p

    notes_patch = payload.get("notes") or {}
    items_in = payload.get("papers") or []
    seen_keys = set()
    counts: dict[str, int] = {}
    selected_base: dict[str, dict] = {}
    selected_fields: dict[str, dict] = {}

    for raw in items_in:
        if not isinstance(raw, dict):
            continue
        pid = str(raw.get("id") or "").strip()
        topic_id = str(raw.get("topic") or "").strip()
        if pid not in paper_meta:
            raise ValueError(f"论文 {pid} 不属于本次筛选快照，不能写入 PDF。")
        if topic_id not in topic_meta:
            raise ValueError(f"论文 {pid} 指定的主题不存在。")
        keys = set(identity_keys(paper_meta[pid]))
        if seen_keys.intersection(keys):
            raise ValueError(f"论文 {pid} 在选择结果中重复（或跨 ID 重复）。")
        counts[topic_id] = counts.get(topic_id, 0) + 1
        if counts[topic_id] > int(result["per_topic"]):
            raise ValueError(f"主题「{topic_meta[topic_id]['title']}」超过每主题 {result['per_topic']} 篇上限，请取消勾选部分论文。")
        # 允许同一次筛选快照在网页登记后直接导出 PDF 复盘，不再因刚登记过而阻断导出
        cleaned = {}
        for field in EDITORIAL_FIELDS:
            val = str(raw.get(field) or paper_meta[pid].get(field) or "").strip()
            if not val:
                raise ValueError(f"论文 {pid} 的字段 {field} 为空，请用“编辑解读”补充后再生成 PDF。")
            cleaned[field] = val[:1200]
        seen_keys.update(keys)
        selected_base[pid] = paper_meta[pid]
        selected_fields[pid] = cleaned

    sections = []
    ordered_papers = []
    used_in_sections: set[str] = set()
    for t in result["topics"]:
        tid = t["id"]
        t_papers = []
        for raw in items_in:
            if not isinstance(raw, dict):
                continue
            pid = str(raw.get("id") or "")
            if pid in selected_base and pid not in used_in_sections and str(raw.get("topic")) == tid:
                used_in_sections.add(pid)
                merged = dict(selected_base[pid])
                merged.update(selected_fields[pid])
                merged["digest_topic"] = tid
                merged["digest_topic_title"] = t["title"]
                t_papers.append(merged)
                ordered_papers.append(merged)
        note = str(notes_patch.get(tid) or t.get("note") or "").strip()
        sections.append({"id": tid, "title": t["title"], "note": note, "empty_reason": t.get("empty_reason", ""),
                         "complete": t.get("complete", True), "papers": t_papers})

    delivery_id = uuid.uuid4().hex[:12]
    now_bj = datetime.now(TZ)
    date_dir = storage.reports_dir / now_bj.strftime("%Y-%m-%d")
    stem = f"{now_bj.strftime('%Y-%m-%d')}-前沿学术论文推送-{now_bj.strftime('%H%M%S')}"
    pdf_path = date_dir / f"{stem}.pdf"
    n = 1
    while pdf_path.exists():
        n += 1
        pdf_path = date_dir / f"{stem}-{n}.pdf"

    ctx = {
        "date_label": f"{now_bj.year}.{now_bj.month}.{now_bj.day}",
        "start": result["start"], "end": result["end"], "days": result["days"],
        "window_label": result.get("window_label") or "",
        "source_subtitle": f"LLM 筛选 · 跨期去重 · {result.get('source_label') or 'arXiv'}",
    }
    pages = render_pdf(ctx, sections, pdf_path, settings.get("font_path") or "")
    pdf_rel = "/reports/" + str(pdf_path.relative_to(storage.reports_dir)).replace("\\", "/")
    delivery = {
        "id": delivery_id, "job_id": job_id, "demo": bool(result.get("demo")),
        "created_at": datetime.now(timezone.utc).isoformat(),
        "pdf_rel": pdf_rel, "pdf_path": str(pdf_path), "pdf_name": pdf_path.name, "pages": pages,
        "papers": ordered_papers,
    }
    storage.save_delivery(delivery_id, delivery)

    recorded_ids = []
    auto_record = bool(payload.get("auto_record")) and not delivery["demo"]
    if auto_record and ordered_papers:
        rec = storage.record_delivery(delivery, [p["arxiv_base_id"] for p in ordered_papers])
        recorded_ids = rec["recorded"]

    return {
        "delivery_id": delivery_id, "pdf_url": pdf_rel, "pdf_path": str(pdf_path), "pdf_name": pdf_path.name,
        "pages": pages, "count": len(ordered_papers), "demo": delivery["demo"],
        "auto_recorded": auto_record and bool(ordered_papers), "recorded_ids": recorded_ids,
    }


def record_delivery_by_id(delivery_id: str, storage, ids: list[str] | None = None) -> dict:
    delivery = storage.load_delivery(delivery_id)
    if not delivery:
        raise ValueError("交付记录不存在或已失效。")
    return storage.record_delivery(delivery, ids)


def record_web_selection(job_id: str, payload: dict, storage) -> dict:
    """不生成 PDF，直接把网页上勾选的本次结果登记为已推送（用于默认网页阅读流程）。"""
    result = storage.load_job_result(job_id)
    if not result:
        raise ValueError("本次任务结果不存在，无法登记。")
    if result.get("demo"):
        raise ValueError("演示数据不写入已推送历史，以免污染正式去重。")
    paper_meta = {}
    for t in result["topics"]:
        for p in t["papers"]:
            paper_meta[p["arxiv_base_id"]] = (t, p)
    items = payload.get("papers") or []
    chosen, seen = [], set()
    for row in items:
        pid = str((row or {}).get("id") or "").strip()
        if not pid or pid in seen:
            continue
        if pid not in paper_meta:
            raise ValueError(f"论文 {pid} 不属于本次筛选结果，不能登记。")
        t, p = paper_meta[pid]
        q = dict(p)
        q["digest_topic"] = t["id"]
        q["digest_topic_title"] = t["title"]
        chosen.append(q)
        seen.add(pid)
    if not chosen:
        raise ValueError("当前未勾选任何论文，没有可登记的条目。")
    res = storage.record_delivery({"demo": False, "papers": chosen, "pdf_rel": ""},
                                  [p["arxiv_base_id"] for p in chosen])
    v_res = storage.commit_valuable_papers(
        [{"paper": p, "topic_id": p.get("digest_topic", ""), "topic_title": p.get("digest_topic_title", "")} for p in chosen],
        pushed_at_iso=str(result.get("end") or ""),
    )
    res["valuable_added"] = v_res.get("valuable_added", 0)
    res["valuable_total"] = v_res.get("valuable_total", 0)
    return res


_REPLACE_LOCK = threading.Lock()


def remove_and_replace_recommendation(job_id: str, paper_id: str, storage, settings: dict) -> dict:
    """移出推荐：先写入本地去重库永久排除该论文，再从当前结果移除，并为所属主题补找 1 篇新推荐（无相关新论文则如实不凑数）。"""
    job_id = str(job_id or "").strip()
    paper_id = str(paper_id or "").strip()
    if not job_id or not paper_id:
        raise ValueError("缺少任务编号或论文编号。")

    with _REPLACE_LOCK:
        result = storage.load_job_result(job_id)
        if not result:
            raise ValueError("本次任务结果不存在或已被清理，请重新运行检索。")
        if result.get("demo"):
            raise ValueError("演示预览数据不写入本地去重库；正式检索后可直接使用「移出推荐」。")

        block, removed = None, None
        for t in result["topics"]:
            for p in t.get("papers") or []:
                if p.get("arxiv_base_id") == paper_id:
                    block, removed = t, p
                    break
            if block is not None:
                break
        if removed is None or block is None:
            raise ValueError("该论文已不在当前推荐列表中（可能已被移出），请刷新或重新载入结果。")

        # 1) 先落库永久排除（立即对其他并发检索/后续补充生效），再更新本次结果文件
        storage.exclude_from_recommendations(removed, block["id"], block["title"])
        storage.delete_valuable_by_identity(removed)
        block["papers"] = [p for p in block["papers"] if p.get("arxiv_base_id") != paper_id]
        tstate = storage.get_topics()
        topic_cfg = None
        for t in [*(tstate.get("active") or []), *(tstate.get("presets") or [])]:
            if t.get("id") == block["id"]:
                topic_cfg = {"id": t["id"], "title": t.get("title") or block["title"], "terms": list(t.get("terms") or [])}
                break
        if topic_cfg is None:
            topic_cfg = {"id": block["id"], "title": block["title"], "terms": []}
        extra_focus = str(result.get("extra_focus") or "").strip()
        if extra_focus:
            topic_cfg["extra_focus"] = extra_focus

        current_keys = set()
        for tb in result["topics"]:
            for p in tb.get("papers") or []:
                current_keys.update(identity_keys(p))

        added_paper, message = None, ""
        try:
            llm = LLMClient(settings)
            candidates: list[dict] = []
            per_topic = int(result.get("per_topic") or 3)
            if result.get("source_mode") == "conf":
                cid = removed.get("conference_id") or settings.get("conference") or "CVPR"
                year = int(removed.get("conference_year") or settings.get("conference_year") or 0)
                chttp = ConfHTTP(timeout=30, retries=2)
                if year <= 0:
                    year = resolve_conference_year(cid, 0, chttp)
                index_data, _ = load_or_fetch_index(storage.data_dir / "conf_cache", cid, year, chttp)
                pool = index_data.get("papers") or []
                sc = get_topic_scorer(topic_cfg).score
                eb = _extra_focus_booster(extra_focus)
                score_fn = (lambda p: sc(p) + eb(p)) if eb else sc
                pre_cap = min(len(pool), max(240, per_topic * 50))
                top = heapq.nlargest(pre_cap, ((score_fn(p), -i, i) for i, p in enumerate(pool)))
                ranked = [(score, pool[i]) for score, _, i in top if score > 0]
                if not ranked and top:
                    ranked = [(0.0, pool[top[k][2]]) for k in range(min(30, len(top)))]
                prelim, seen_b = [], set()
                for _, p in ranked:
                    bid = p.get("arxiv_base_id")
                    if not bid or bid in seen_b:
                        continue
                    seen_b.add(bid)
                    if set(identity_keys(p)).intersection(current_keys):
                        continue
                    prelim.append(p)
                kept, _ = storage.filter_unseen(prelim)
                # 分最多 2 批（每批 40 篇）补摘要并交 AI 初筛，找到合格候选即停
                for start in range(0, min(len(kept), 80), 40):
                    batch = kept[start:start + 40]
                    ensure_abstracts(batch, chttp)
                    try:
                        persist_abstract_cache(index_data, batch)
                    except Exception:
                        pass
                    rows = [p for p in batch if p.get("abstract")]
                    if not rows:
                        continue
                    nominees, _ = JobManager._select_one_topic(llm, topic_cfg, rows, 1)
                    if nominees:
                        chosen = next(p for p in rows if p["arxiv_base_id"] == nominees[0]["id"])
                        candidates = [(chosen, nominees[0])]
                        break
            else:
                http = HTTP(timeout=25, retries=1)
                rss_cache: dict = {}
                now = datetime.now(timezone.utc)
                for span_days, min_days in ((14, 0), (45, 14)):
                    try:
                        part = search_topic(http, topic_cfg, now, span_days, 120, rss_cache, min_days=min_days)
                    except Exception:
                        continue
                    rows_raw = part.get("papers") or []
                    prelim, seen_b = [], set()
                    for p in rows_raw:
                        bid = p.get("arxiv_base_id")
                        if not bid or bid in seen_b or not p.get("abstract"):
                            continue
                        seen_b.add(bid)
                        if set(identity_keys(p)).intersection(current_keys):
                            continue
                        prelim.append(p)
                    kept, _ = storage.filter_unseen(prelim)
                    rows = kept[:40]
                    if not rows:
                        continue
                    nominees, _ = JobManager._select_one_topic(llm, topic_cfg, rows, 1)
                    if nominees:
                        chosen_id = nominees[0]["id"]
                        chosen = next(p for p in rows if p["arxiv_base_id"] == chosen_id)
                        candidates = [(chosen, nominees[0])]
                        break

            if candidates:
                chosen, nom = candidates[0]
                try:
                    _, ed_items = JobManager._editorial_one_topic(llm, topic_cfg, [chosen], per_topic)
                    ed = ed_items[0] if ed_items else {}
                except Exception:
                    ed = {}
                fallback = fallback_editorial(chosen)
                if not ed or ed.get("needs_review"):
                    fallback["needs_review"] = True
                item = {k: str(ed.get(k) or fallback[k]).strip() for k in EDITORIAL_FIELDS}
                merged_paper = {k: v for k, v in chosen.items()
                                if k not in ("fulltext_excerpt", "_abstract_source", "_detail_url", "_pdf_url_index")}
                merged_paper.update(item)
                if merged_paper.get("source_type") == "conference":
                    merged_paper["venue"] = venue_fallback(merged_paper)
                if ed.get("needs_review") or not ed:
                    merged_paper["needs_review"] = True
                merged_paper["relevance_score"] = round(float(nom.get("relevance") or 0), 1)
                merged_paper["selection_reason"] = nom.get("reason") or "移出后自动补找的相关论文"
                merged_paper["digest_topic"] = block["id"]
                merged_paper["digest_topic_title"] = block["title"]
                block["papers"].append(merged_paper)
                added_paper = merged_paper
                message = f"已移出并标记不再推荐；已为该主题补入 1 篇新论文：《{merged_paper.get('title', '')[:60]}》。"
            else:
                message = "已移出并标记以后不再推荐；该主题暂未找到更多相关的新论文（宁缺毋滥，未强行凑数）。"
        except Exception as exc:
            # 移出与永久排除已生效并落盘，补找异常不让用户丢失已移出的操作
            message = f"已移出并标记以后不再推荐，但自动补找新论文时出错（{str(exc)[:120]}），未补入新卡片。可重新运行检索或稍后再试。"

        result["summary"]["total_selected"] = sum(len(t.get("papers") or []) for t in result["topics"])
        if not block["papers"]:
            block["empty_reason"] = "该主题暂无可补充的相关新论文（被移出的论文已标记不再推荐）。"
        storage.save_job_result(job_id, result)
        return {"removed_id": paper_id, "added": added_paper, "message": message, "result": result}

