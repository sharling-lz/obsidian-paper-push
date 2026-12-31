"""本地持久化：设置、主题、SQLite 已推送历史数据库（按需查询、用完释放连接）、任务快照与交付记录。"""
from __future__ import annotations

import json
import os
import re
import shutil
import sqlite3
import tempfile
import threading
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
from pathlib import Path

_LOCAL_TZ = ZoneInfo("Asia/Shanghai")

BUILTIN_PRESETS = [
    {
        "id": "video_anomaly_detection",
        "title": "视频异常检测",
        "terms": [
            "video anomaly detection", "video anomaly understanding", "video anomaly",
            "abnormal event detection", "traffic anomaly reasoning",
        ],
        "rss": r"\b(video|surveillance|cctv)\b.*\b(anomal\w*|abnormal\w*)\b|\b(anomal\w*|abnormal\w*)\b.*\b(video|surveillance|cctv)\b",
        "rss_group": "main",
        "builtin": True,
    },
    {
        "id": "human_mesh_pose_recovery",
        "title": "人体网格恢复 / 姿态估计 / 动作捕捉",
        "terms": [
            "human mesh recovery", "human mesh reconstruction", "3d human pose estimation",
            "human motion capture", "monocular human reconstruction", "whole-body pose estimation",
        ],
        "rss": r"human mesh|human pose|human motion capture|whole.body pose|\bSMPL(?:-X)?\b",
        "rss_group": "main",
        "builtin": True,
    },
    {
        "id": "human_motion_generation",
        "title": "人体动作生成 / 动作编辑",
        "terms": [
            "human motion generation", "human motion editing", "text-to-motion",
            "motion synthesis", "human-object interaction generation", "motion retargeting",
        ],
        "rss": r"human motion generation|motion edit|text.to.motion|motion synthesis|motion retargeting",
        "rss_group": "main",
        "builtin": True,
    },
    {
        "id": "motor_fault_diagnosis",
        "title": "电机故障诊断",
        "terms": [
            "motor fault diagnosis", "bearing fault diagnosis", "rotating machinery fault diagnosis",
            "induction motor fault", "bearing fault detection", "rotating machinery fault",
        ],
        "rss": r"\b(?:motor|bearing|rotating machinery)\b.*\bfault\w*\b|\bfault\w*\b.*\b(?:motor|bearing|rotating machinery)\b",
        "rss_group": "extra",
        "builtin": True,
    },
    {
        "id": "spatial_intelligence_world_models",
        "title": "三维视觉 / 空间智能 / 世界模型",
        "terms": [
            "spatial intelligence", "3d scene reconstruction", "4d scene reconstruction",
            "dynamic gaussian splatting", "3d world model", "spatial world model", "camera trajectory editing",
        ],
        "rss": r"spatial intelligence|3d scene reconstruction|4d scene|dynamic gaussian|3d world model|spatial world model|camera trajectory edit",
        "rss_group": "main",
        "builtin": True,
    },
]

MAX_ACTIVE_TOPICS = 3

PROVIDER_DEFAULTS = {
    "deepseek": {"model": "deepseek-chat", "base_url": "https://api.deepseek.com"},
    "openai": {"model": "gpt-4o-mini", "base_url": "https://api.openai.com/v1"},
}

DEFAULT_SETTINGS = {
    "provider": "deepseek",
    "api_key": "",
    "model": "deepseek-chat",
    "base_url": "https://api.deepseek.com",
    "timeout": 180,
    "days": 14,
    "per_topic": 3,
    "candidate_limit": 40,
    "min_relevance": 6,
    "read_fulltext": False,
    "font_path": "",
    "source_mode": "arxiv",
    "conference": "CVPR",
    "conference_year": 0,
}


def clean_terms(value) -> list[str]:
    if isinstance(value, str):
        parts = re.split(r"[\n,，;；]+", value)
    elif isinstance(value, list):
        parts = []
        for item in value:
            parts.extend(re.split(r"[\n,，;；]+", str(item)))
    else:
        parts = []
    result, seen = [], set()
    for part in parts:
        term = part.strip().strip('"“”').strip()
        if term and term.casefold() not in seen:
            seen.add(term.casefold())
            result.append(term)
    return result[:20]


def atomic_json(path: Path, data, mode: int | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".tmp-", suffix=".json", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, separators=(",", ":"))  # 机器读写快照/缓存用紧凑格式，省 CPU 与磁盘
        if mode is not None:
            os.chmod(tmp, mode)
        os.replace(tmp, path)
        if mode is not None:
            os.chmod(path, mode)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


def read_json(path: Path, default):
    try:
        if not path.exists():
            return default
        return json.loads(path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return default


def _fmt_size(n: int) -> str:
    n = max(0, int(n or 0))
    if n < 1024:
        return f"{n} B"
    if n < 1024 * 1024:
        return f"{n / 1024:.1f} KB"
    if n < 1024 * 1024 * 1024:
        return f"{n / (1024 * 1024):.1f} MB"
    return f"{n / (1024 * 1024 * 1024):.2f} GB"


class Storage:
    def __init__(self, data_dir: Path):
        self.data_dir = Path(data_dir)
        self.reports_dir = self.data_dir / "reports"
        self.jobs_dir = self.data_dir / "jobs"
        self.deliveries_dir = self.data_dir / "deliveries"
        self.backups_dir = self.data_dir / "backups"
        for d in (self.data_dir, self.reports_dir, self.jobs_dir, self.deliveries_dir, self.backups_dir):
            d.mkdir(parents=True, exist_ok=True)
        self.history_db_path = self.data_dir / "pushed_history.db"
        self.lock = threading.RLock()
        self._init_topics()
        self._init_history_db()

    def _init_topics(self):
        path = self.data_dir / "topics.json"
        if not path.exists():
            # 首次打开：默认启用其中 3 个研究方向，其余预设主题留在候选池供手动添加。
            default_ids = {
                "video_anomaly_detection",
                "human_mesh_pose_recovery",
                "spatial_intelligence_world_models",
            }
            active = [dict(p) for p in BUILTIN_PRESETS if p["id"] in default_ids]
            atomic_json(path, {"active": active, "custom_candidates": []})
        else:
            raw = read_json(path, {"active": [], "custom_candidates": []})
            if len(raw.get("active", [])) > MAX_ACTIVE_TOPICS:
                raw["active"] = raw["active"][:MAX_ACTIVE_TOPICS]
                atomic_json(path, raw)

    # ---------- 设置 ----------
    def get_settings(self) -> dict:
        with self.lock:
            saved = read_json(self.data_dir / "settings.json", {})
            data = {**DEFAULT_SETTINGS, **{k: v for k, v in saved.items() if k in DEFAULT_SETTINGS}}
            # 旧版若曾保存混合模式 arxiv_conf，读取时归一为仅会议（混合推送已下线）
            if data["source_mode"] == "arxiv_conf":
                data["source_mode"] = "conf"
            elif data["source_mode"] not in ("arxiv", "conf"):
                data["source_mode"] = DEFAULT_SETTINGS["source_mode"]
            return data

    def public_settings(self) -> dict:
        s = self.get_settings()
        key = s.get("api_key") or ""
        s.pop("api_key", None)
        s["api_key_set"] = bool(key)
        s["api_key_masked"] = f"••••••••{key[-4:]}" if key else ""
        s["seen_count"] = self.history_count()
        s["data_dir"] = str(self.data_dir)
        return s

    def save_settings(self, patch: dict) -> dict:
        if not isinstance(patch, dict):
            raise ValueError("设置格式不正确")
        with self.lock:
            current = self.get_settings()
            provider = patch.get("provider", current["provider"])
            if provider not in PROVIDER_DEFAULTS:
                raise ValueError("API 提供方只支持 OpenAI 或 DeepSeek")
            # 切换提供方且用户未显式给出新模型/地址时，自动换为对应默认配置。
            if provider != current["provider"]:
                defaults = PROVIDER_DEFAULTS[provider]
                current["model"] = defaults["model"]
                current["base_url"] = defaults["base_url"]
            for field in ("model", "base_url", "font_path"):
                if field in patch and patch[field] is not None:
                    current[field] = str(patch[field]).strip()
            if not current["model"]:
                current["model"] = PROVIDER_DEFAULTS[provider]["model"]
            if not current["base_url"]:
                current["base_url"] = PROVIDER_DEFAULTS[provider]["base_url"]
            if "api_key" in patch and str(patch["api_key"]).strip():
                current["api_key"] = str(patch["api_key"]).strip()
            if patch.get("clear_api_key"):
                current["api_key"] = ""
            current["provider"] = provider
            current["read_fulltext"] = bool(patch.get("read_fulltext", current["read_fulltext"]))

            # 推送来源设置：仅 arXiv 或 仅 1 个会议（二选一）
            if "source_mode" in patch:
                sm_raw = str(patch.get("source_mode") or "").strip()
                sm_alias = {"conference": "conf", "only_arxiv": "arxiv", "only_conf": "conf"}
                sm = sm_alias.get(sm_raw, sm_raw)
                if sm not in ("arxiv", "conf"):
                    raise ValueError("推送来源只支持：仅 arXiv、仅一个会议。")
                current["source_mode"] = sm
            if "conference" in patch and patch["conference"] is not None:
                from .conf_client import CATALOG_BY_ID, is_supported_conference
                cid = str(patch["conference"]).strip()
                if cid not in CATALOG_BY_ID or not is_supported_conference(cid):
                    raise ValueError("所选会议不在已支持的会议抓取列表中。")
                current["conference"] = cid
            if "conference_year" in patch:
                raw_y = patch.get("conference_year")
                if raw_y in (None, "", 0, "0", "latest"):
                    current["conference_year"] = 0  # 0 表示每次自动使用最新已发布可用年份
                else:
                    try:
                        y = int(raw_y)
                    except (TypeError, ValueError):
                        raise ValueError("会议年份必须是有效年份数字") from None
                    if not (2000 <= y <= datetime.now().year + 1):
                        raise ValueError(f"会议年份应在 2000~{datetime.now().year + 1} 之间")
                    current["conference_year"] = y
            bounds = {
                "timeout": (30, 600), "days": (1, 60), "per_topic": (1, 20),
                "candidate_limit": (5, 150), "min_relevance": (0, 10),
            }
            for field, (lo, hi) in bounds.items():
                if field in patch:
                    try:
                        value = float(patch[field]) if field == "min_relevance" else int(patch[field])
                    except (TypeError, ValueError):
                        raise ValueError(f"参数 {field} 必须是数字") from None
                    if not lo <= value <= hi:
                        raise ValueError(f"参数 {field} 应在 {lo}~{hi} 之间")
                    current[field] = value
            atomic_json(self.data_dir / "settings.json", current, mode=0o600)
            return self.public_settings()

    # ---------- 主题 ----------
    def _topic_state_raw(self) -> dict:
        raw = read_json(self.data_dir / "topics.json", {"active": [], "custom_candidates": []})
        # 清理旧版遗留的 focus 字段，后续任何主题写盘都会同步去掉
        for key in ("active", "custom_candidates"):
            for t in raw.get(key, []):
                t.pop("focus", None)
        return raw

    def get_topics(self) -> dict:
        with self.lock:
            raw = self._topic_state_raw()
            active = []
            for t in raw.get("active", []):
                item = dict(t)
                item["terms"] = clean_terms(item.get("terms", []))
                item["builtin"] = bool(item.get("builtin"))
                active.append(item)
            active_ids = {t["id"] for t in active}
            presets = []
            for p in [*BUILTIN_PRESETS, *raw.get("custom_candidates", [])]:
                item = dict(p)
                item["in_active"] = item["id"] in active_ids
                presets.append(item)
            return {"active": active, "presets": presets}

    def add_preset_to_active(self, preset_id: str) -> dict:
        with self.lock:
            raw = self._topic_state_raw()
            pool = [*BUILTIN_PRESETS, *raw.get("custom_candidates", [])]
            preset = next((p for p in pool if p["id"] == preset_id), None)
            if not preset:
                raise ValueError("未找到该候选主题")
            if not any(t["id"] == preset_id for t in raw.get("active", [])):
                if len(raw.get("active", [])) >= MAX_ACTIVE_TOPICS:
                    raise ValueError(f"首页最多设置 {MAX_ACTIVE_TOPICS} 个主题。请先在「设置 → 追踪主题」移除一个后再添加。")
                raw.setdefault("active", []).append(dict(preset))
                atomic_json(self.data_dir / "topics.json", raw)
            return self.get_topics()

    def add_custom_topic(self, title: str, terms, add_to_active: bool = True) -> dict:
        title = (title or "").strip()
        terms_list = clean_terms(terms)
        if not title:
            raise ValueError("请填写主题名称")
        if len(title) > 60:
            raise ValueError("主题名称请控制在 60 字以内")
        if not terms_list:
            raise ValueError("请填写至少一个英文检索关键词（或点击“AI 生成检索词”）")
        with self.lock:
            raw = self._topic_state_raw()
            if add_to_active and len(raw.get("active", [])) >= MAX_ACTIVE_TOPICS:
                raise ValueError(f"首页最多设置 {MAX_ACTIVE_TOPICS} 个主题。请先移除一个，或仅保存到候选池。")
            topic = {
                "id": "custom_" + uuid.uuid4().hex[:8],
                "title": title,
                "terms": terms_list,
                "builtin": False,
            }
            raw.setdefault("custom_candidates", []).append(topic)
            if add_to_active:
                raw.setdefault("active", []).append(dict(topic))
            atomic_json(self.data_dir / "topics.json", raw)
            return self.get_topics()

    def update_active_topic(self, topic_id: str, patch: dict) -> dict:
        with self.lock:
            raw = self._topic_state_raw()
            target = next((t for t in raw.get("active", []) if t["id"] == topic_id), None)
            if not target:
                raise ValueError("该主题不在首页当前主题中")
            if "title" in patch:
                title = str(patch["title"]).strip()
                if not title:
                    raise ValueError("主题名称不能为空")
                target["title"] = title[:60]
            if "terms" in patch:
                terms = clean_terms(patch["terms"])
                if not terms:
                    raise ValueError("至少保留一个英文检索关键词")
                target["terms"] = terms
            atomic_json(self.data_dir / "topics.json", raw)
            return self.get_topics()

    def remove_active_topic(self, topic_id: str) -> dict:
        with self.lock:
            raw = self._topic_state_raw()
            raw["active"] = [t for t in raw.get("active", []) if t["id"] != topic_id]
            atomic_json(self.data_dir / "topics.json", raw)
            return self.get_topics()

    def reorder_active_topics(self, topic_ids: list) -> dict:
        """按给定 id 顺序重排首页主题并持久化到 topics.json；校验 id 集合完全一致，防止并发增删被覆盖。"""
        if not isinstance(topic_ids, list) or any(not isinstance(x, str) for x in topic_ids):
            raise ValueError("主题顺序参数格式无效")
        if len(set(topic_ids)) != len(topic_ids):
            raise ValueError("主题顺序中存在重复项")
        with self.lock:
            raw = self._topic_state_raw()
            cur_active = raw.get("active", [])
            cur_ids = [t["id"] for t in cur_active]
            if len(topic_ids) != len(cur_ids) or set(topic_ids) != set(cur_ids):
                raise ValueError("主题列表刚有变动，请刷新后重新调整顺序")
            by_id = {t["id"]: t for t in cur_active}
            raw["active"] = [by_id[tid] for tid in topic_ids]
            atomic_json(self.data_dir / "topics.json", raw)
            return self.get_topics()

    # ---------- 已推送历史与去重（SQLite 数据库，按需读取，用完立即关闭连接） ----------
    @contextmanager
    def _history_db(self):
        """每次操作独立打开短连接，退出时显式 commit/rollback 并 close，不常驻内存、不挂起句柄。"""
        conn = sqlite3.connect(str(self.history_db_path), timeout=30)
        try:
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA foreign_keys=ON")
            conn.execute("PRAGMA busy_timeout=30000")
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def _init_history_db(self) -> None:
        # WAL 模式提升并发读写稳定性（初始化阶段设置一次，写入数据库文件头）
        conn = sqlite3.connect(str(self.history_db_path), timeout=30)
        try:
            conn.execute("PRAGMA journal_mode=WAL")
        finally:
            conn.close()
        with self.lock, self._history_db() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS pushed_papers (
                    record_key TEXT PRIMARY KEY,
                    arxiv_base_id TEXT NOT NULL DEFAULT '',
                    source_type TEXT NOT NULL DEFAULT 'arxiv',
                    source_label TEXT NOT NULL DEFAULT '',
                    venue_official TEXT NOT NULL DEFAULT '',
                    title TEXT NOT NULL DEFAULT '',
                    title_normalized TEXT NOT NULL DEFAULT '',
                    authors_json TEXT NOT NULL DEFAULT '[]',
                    doi TEXT NOT NULL DEFAULT '',
                    first_submission_date TEXT NOT NULL DEFAULT '',
                    last_pushed_version TEXT NOT NULL DEFAULT 'v1',
                    topic_id TEXT NOT NULL DEFAULT '',
                    topic_title TEXT NOT NULL DEFAULT '',
                    last_pushed_at TEXT NOT NULL DEFAULT '',
                    pdf_url_local TEXT NOT NULL DEFAULT '',
                    abstract_url TEXT NOT NULL DEFAULT ''
                );
                CREATE TABLE IF NOT EXISTS pushed_keys (
                    key TEXT NOT NULL,
                    record_key TEXT NOT NULL,
                    PRIMARY KEY (key, record_key),
                    FOREIGN KEY (record_key) REFERENCES pushed_papers(record_key) ON DELETE CASCADE
                );
                CREATE INDEX IF NOT EXISTS idx_pushed_keys_key ON pushed_keys(key);
                CREATE INDEX IF NOT EXISTS idx_pushed_papers_time ON pushed_papers(last_pushed_at DESC);
                CREATE INDEX IF NOT EXISTS idx_pushed_papers_arxiv ON pushed_papers(arxiv_base_id);
                CREATE INDEX IF NOT EXISTS idx_pushed_papers_topic_time ON pushed_papers(topic_id, last_pushed_at DESC);
                CREATE TABLE IF NOT EXISTS valuable_papers (
                    vkey TEXT PRIMARY KEY,
                    arxiv_base_id TEXT NOT NULL DEFAULT '',
                    source_type TEXT NOT NULL DEFAULT 'arxiv',
                    venue_group TEXT NOT NULL DEFAULT '',
                    venue_official TEXT NOT NULL DEFAULT '',
                    pub_year INTEGER NOT NULL DEFAULT 0,
                    title TEXT NOT NULL DEFAULT '',
                    authors_text TEXT NOT NULL DEFAULT '',
                    topic_id TEXT NOT NULL DEFAULT '',
                    topic_title TEXT NOT NULL DEFAULT '',
                    pushed_at TEXT NOT NULL DEFAULT '',
                    pushed_ts INTEGER NOT NULL DEFAULT 0,
                    paper_json TEXT NOT NULL DEFAULT '{}'
                );
                CREATE INDEX IF NOT EXISTS idx_valuable_pushed_ts ON valuable_papers(pushed_ts DESC, vkey DESC);
                CREATE INDEX IF NOT EXISTS idx_valuable_topic_ts ON valuable_papers(topic_id, pushed_ts DESC);
                CREATE INDEX IF NOT EXISTS idx_valuable_group_year ON valuable_papers(venue_group, pub_year);
                CREATE INDEX IF NOT EXISTS idx_valuable_arxiv ON valuable_papers(arxiv_base_id);
                """
            )
            ver = int(conn.execute("PRAGMA user_version").fetchone()[0])
            if ver < 1:
                self._migrate_seen_json_locked(conn)
                conn.execute("PRAGMA user_version = 1")

    def _migrate_seen_json_locked(self, conn: sqlite3.Connection) -> None:
        """把旧版 seen_papers.json 一次性迁移进 SQLite，随后改名为 .migrated 备份，日常运行不再读写 JSON。"""
        legacy = self.data_dir / "seen_papers.json"
        if not legacy.exists():
            return
        raw = read_json(legacy, {})
        if isinstance(raw, list):
            rows_iter = raw
        elif isinstance(raw, dict):
            rows_iter = list(raw.values())
        else:
            rows_iter = []
        for row in rows_iter:
            if not isinstance(row, dict):
                continue
            rec_key = str(row.get("record_key") or (f"paper:{row['arxiv_base_id']}" if row.get("arxiv_base_id") else f"legacy:{uuid.uuid4().hex}"))
            keys = row.get("keys") or identity_keys(row)
            self._insert_history_row(conn, rec_key, row, keys)
        try:
            os.replace(str(legacy), str(self.data_dir / "seen_papers.json.migrated"))
        except OSError:
            pass

    @staticmethod
    def _insert_history_row(conn: sqlite3.Connection, rec_key: str, p: dict, keys) -> None:
        authors = p.get("authors") or []
        conn.execute(
            """INSERT OR REPLACE INTO pushed_papers
               (record_key, arxiv_base_id, source_type, source_label, venue_official, title, title_normalized,
                authors_json, doi, first_submission_date, last_pushed_version, topic_id, topic_title,
                last_pushed_at, pdf_url_local, abstract_url)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                rec_key,
                p.get("arxiv_base_id", ""),
                p.get("source_type", "arxiv"),
                (p.get("venue_official", "") if p.get("source_type") == "conference" else f"arXiv:{p.get('arxiv_base_id', '')}") if not p.get("source_label") else p.get("source_label", ""),
                p.get("venue_official", ""),
                p.get("title", ""),
                p.get("title_normalized") or normalize_title(p.get("title", "")),
                json.dumps(authors, ensure_ascii=False),
                p.get("doi", ""),
                p.get("first_submission_date", ""),
                p.get("last_pushed_version") or p.get("latest_version", "v1"),
                p.get("topic_id") or p.get("digest_topic", ""),
                p.get("topic_title") or p.get("digest_topic_title", ""),
                p.get("last_pushed_at") or time.strftime("%Y-%m-%dT%H:%M:%S%z"),
                p.get("pdf_url_local", ""),
                p.get("abstract_url", ""),
            ),
        )
        conn.execute("DELETE FROM pushed_keys WHERE record_key = ?", (rec_key,))
        conn.executemany(
            "INSERT OR IGNORE INTO pushed_keys (key, record_key) VALUES (?, ?)",
            [(k, rec_key) for k in dict.fromkeys(keys or []) if k],
        )

    def history_count(self) -> int:
        """只取 COUNT 聚合值，不读入任何记录行。"""
        with self._history_db() as conn:
            return int(conn.execute("SELECT COUNT(*) FROM pushed_papers").fetchone()[0])

    def last_pushed_at_for_topic(self, topic_id: str) -> str | None:
        """只读该主题最近一次推送登记的时间字符串（LIMIT 1 取单值，用完即关连接）。"""
        with self._history_db() as conn:
            row = conn.execute(
                "SELECT last_pushed_at FROM pushed_papers WHERE topic_id = ? AND last_pushed_at != '' "
                "ORDER BY last_pushed_at DESC LIMIT 1",
                (str(topic_id),),
            ).fetchone()
        return str(row[0]) if row and row[0] else None

    def is_pushed(self, paper: dict) -> bool:
        """单篇论文按 arXiv / DOI / 标题+一作索引键精确查重，SQL LIMIT 1，不返回记录本体。"""
        keys = list(dict.fromkeys(identity_keys(paper)))
        if not keys:
            return False
        ph = ",".join("?" for _ in keys)
        with self._history_db() as conn:
            row = conn.execute(f"SELECT 1 FROM pushed_keys WHERE key IN ({ph}) LIMIT 1", keys).fetchone()
        return row is not None

    def filter_unseen(self, papers: list[dict]) -> tuple[list[dict], list[str]]:
        """按需批量过滤候选论文：只为当前批次键值查询命中集合（每批 200 键），查完即关连接并释放临时集合。"""
        if not papers:
            return [], []
        key_map = [tuple(dict.fromkeys(identity_keys(p))) for p in papers]
        all_keys = sorted({k for keys in key_map for k in keys})
        matched_keys = set()
        if all_keys:
            with self._history_db() as conn:
                for i in range(0, len(all_keys), 200):
                    chunk = all_keys[i:i + 200]
                    ph = ",".join("?" for _ in chunk)
                    for row in conn.execute(f"SELECT key FROM pushed_keys WHERE key IN ({ph})", chunk):
                        matched_keys.add(row[0])
        kept, excluded = [], []
        for p, keys in zip(papers, key_map):
            if any(k in matched_keys for k in keys):
                excluded.append(p.get("arxiv_base_id", ""))
            else:
                kept.append(p)
        return kept, excluded

    def exclude_from_recommendations(self, paper: dict, topic_id: str = "", topic_title: str = "") -> dict:
        """把「移出推荐」的论文写入本地去重库（source_label 标为手动移出），以后自动排除；已在库的不重复覆盖。短连接用完即关。"""
        pid = str(paper.get("arxiv_base_id") or "").strip()
        if not pid:
            raise ValueError("缺少论文编号，无法标记不再推荐。")
        keys = list(dict.fromkeys(identity_keys(paper)))
        with self.lock, self._history_db() as conn:
            already = conn.execute("SELECT 1 FROM pushed_papers WHERE record_key = ? OR arxiv_base_id = ? LIMIT 1", (f"paper:{pid}", pid)).fetchone()
            if not already and keys:
                ph = ",".join("?" for _ in keys)
                already = conn.execute(f"SELECT 1 FROM pushed_keys WHERE key IN ({ph}) LIMIT 1", keys).fetchone()
            if already:
                return {"excluded": True, "already_in_history": True}
            row = dict(paper)
            row["source_label"] = "手动移出（不再推荐）"
            row["topic_id"] = topic_id or paper.get("digest_topic", "")
            row["topic_title"] = topic_title or paper.get("digest_topic_title", "")
            row["last_pushed_at"] = time.strftime("%Y-%m-%dT%H:%M:%S%z")
            self._insert_history_row(conn, f"paper:{pid}", row, keys)
        return {"excluded": True, "already_in_history": False}

    @staticmethod
    def _valuable_venue_group(paper: dict) -> str:
        if paper.get("source_type") != "conference":
            return "arXiv"
        vo = str(paper.get("venue_official") or paper.get("venue") or "").strip()
        group = re.sub(r"\s+\d{4}$", "", vo).strip()
        return group or str(paper.get("conference_id") or "会议")

    @staticmethod
    def _valuable_pub_year(paper: dict, pushed_dt: datetime) -> int:
        if paper.get("source_type") == "conference":
            cy = paper.get("conference_year")
            if str(cy or "").isdigit() and 2000 <= int(cy) <= 2100:
                return int(cy)
            m = re.search(r"\b(20\d{2})\b", str(paper.get("venue_official") or ""))
            if m:
                return int(m.group(1))
        fs = str(paper.get("first_submission_date") or "")[:4]
        return int(fs) if fs.isdigit() and 2000 <= int(fs) <= 2100 else pushed_dt.year

    @classmethod
    def _valuable_row_values(cls, paper: dict, topic_id: str, topic_title: str, pushed_dt: datetime, pushed_at: str) -> tuple:
        keys = identity_keys(paper)
        pid = str(paper.get("arxiv_base_id") or "")
        vkey = keys[0] if keys else f"pid:{pid}"
        clean = {k: v for k, v in paper.items() if not str(k).startswith("_") and k not in ("fulltext_excerpt", "vkey", "pushed_at_label")}
        return (
            vkey, pid, paper.get("source_type", "arxiv"), cls._valuable_venue_group(paper),
            paper.get("venue_official") or paper.get("venue") or "",
            cls._valuable_pub_year(paper, pushed_dt),
            paper.get("title") or "", ", ".join(paper.get("authors") or []),
            topic_id or paper.get("digest_topic", ""), topic_title or paper.get("digest_topic_title", ""),
            pushed_at, int(pushed_dt.timestamp()), json.dumps(clean, ensure_ascii=False),
        )

    _VALUABLE_COLS = (
        "vkey", "arxiv_base_id", "source_type", "venue_group", "venue_official", "pub_year",
        "title", "authors_text", "topic_id", "topic_title", "pushed_at", "pushed_ts", "paper_json",
    )

    def commit_valuable_papers(self, entries: list[dict], pushed_at_iso: str = "") -> dict:
        """把保留的有价值论文写入 valuable_papers（幂等，保留首次推送时间），并确保其身份键进入 pushed_keys 去重。单次短事务完成即释放。"""
        if not entries:
            with self.lock, self._history_db() as conn:
                total = int(conn.execute("SELECT COUNT(*) FROM valuable_papers").fetchone()[0])
            return {"valuable_added": 0, "dedup_added": 0, "valuable_total": total}
        try:
            dt = datetime.fromisoformat(str(pushed_at_iso).replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            dt = dt.astimezone(_LOCAL_TZ)
        except Exception:
            dt = datetime.now(_LOCAL_TZ)
        # valuable_papers 用标准带冒号时区的 ISO；pushed_papers.last_pushed_at 沿用原有本地紧凑时区格式（如 +0800），保持字典序=时间序一致
        pushed_at = dt.strftime("%Y-%m-%dT%H:%M:%S%z")
        if len(pushed_at) > 5 and pushed_at[-3] != ":":
            pushed_at = pushed_at[:-2] + ":" + pushed_at[-2:]
        pushed_at_compact = dt.strftime("%Y-%m-%dT%H:%M:%S%z")

        v_added, d_added = 0, 0
        with self.lock, self._history_db() as conn:
            for e in entries:
                paper = e.get("paper") or {}
                tid, tt = str(e.get("topic_id") or ""), str(e.get("topic_title") or "")
                row = self._valuable_row_values(paper, tid, tt, dt, pushed_at)
                pid = row[1]
                exists_v = conn.execute(
                    "SELECT 1 FROM valuable_papers WHERE vkey = ? OR (? != '' AND arxiv_base_id = ?) LIMIT 1",
                    (row[0], pid, pid),
                ).fetchone()
                if not exists_v:
                    ph = ",".join("?" for _ in self._VALUABLE_COLS)
                    conn.execute(f"INSERT INTO valuable_papers ({', '.join(self._VALUABLE_COLS)}) VALUES ({ph})", row)
                    v_added += 1

                # 同步进入去重库：以 pushed_keys 为准（与 filter_unseen / is_pushed 完全一致），已在库的不覆盖原有登记信息；
                # last_pushed_at 用该论文真正的推送完成时间而非当前时间，避免抹掉 arXiv 起始窗口的间隔天数。
                keys = list(dict.fromkeys(identity_keys(paper)))
                hit_d = False
                if keys:
                    kph = ",".join("?" for _ in keys)
                    hit_d = conn.execute(f"SELECT 1 FROM pushed_keys WHERE key IN ({kph}) LIMIT 1", keys).fetchone() is not None
                if not keys and pid:
                    hit_d = conn.execute("SELECT 1 FROM pushed_papers WHERE record_key = ?", (f"paper:{pid}",)).fetchone() is not None
                if not hit_d and (keys or pid):
                    rec_row = dict(paper)
                    rec_row["source_label"] = "有价值归档"
                    rec_row["last_pushed_at"] = pushed_at_compact
                    rec_row["topic_id"] = tid or paper.get("digest_topic", "")
                    rec_row["topic_title"] = tt or paper.get("digest_topic_title", "")
                    self._insert_history_row(conn, f"paper:{pid}" if pid else row[0], rec_row, keys)
                    d_added += 1
            total = int(conn.execute("SELECT COUNT(*) FROM valuable_papers").fetchone()[0])
        return {"valuable_added": v_added, "dedup_added": d_added, "valuable_total": total}

    # ---------- 存储占用统计与分类清理（只碰缓存/PDF/历史快照/备份日志，绝不触碰去重库、有价值库与配置） ----------

    _CLEANABLE_CATEGORIES = ("conf_cache", "pdfs", "jobs", "maintenance")

    @staticmethod
    def _path_bytes(p: Path) -> int:
        """累加文件字节数，不跟随目录符号链接，单文件 stat 失败跳过，用完即释放路径对象。"""
        try:
            if p.is_symlink():
                return p.lstat().st_size if p.exists() else 0
            if p.is_file():
                return p.stat().st_size
            if p.is_dir():
                total = 0
                for child in p.iterdir():
                    total += Storage._path_bytes(child)
                return total
        except OSError:
            return 0
        return 0

    def storage_usage(self, active_job_ids: set[str] | None = None) -> dict:
        """统计 data/ 下可清理文件与受保护核心数据的占用；单趟遍历顶层目录，不读入任何文件内容。"""
        active = {str(x) for x in (active_job_ids or set())}
        b_conf = b_pdf = b_jobs = b_maint = b_core = b_cfg = 0
        n_pdf = n_jobs_done = n_jobs_skip = n_backup = 0
        conf_dir = self.data_dir / "conf_cache"
        if conf_dir.is_dir():
            b_conf = self._path_bytes(conf_dir)
        for base in (self.reports_dir, self.deliveries_dir):
            if not base.exists():
                continue
            b_pdf += self._path_bytes(base)
            if base == self.reports_dir:
                n_pdf = sum(1 for _ in base.rglob("*.pdf"))
        if self.jobs_dir.is_dir():
            for d in self.jobs_dir.iterdir():
                if d.is_symlink():
                    b_jobs += self._path_bytes(d)
                    continue
                if d.is_dir():
                    st = read_json(d / "status.json", {}) or {}
                    is_running = d.name in active or (isinstance(st, dict) and st.get("status") in ("queued", "running"))
                    if is_running:
                        n_jobs_skip += 1
                        b_core += self._path_bytes(d)  # 正在运行的任务文件归入临时保护项，不计入可清理大小
                    else:
                        b_jobs += self._path_bytes(d)
                        n_jobs_done += 1
                else:
                    b_jobs += self._path_bytes(d)
        if self.backups_dir.is_dir():
            b_maint += self._path_bytes(self.backups_dir)
            n_backup = sum(1 for _ in self.backups_dir.iterdir())
        log_p = self.data_dir / "server.log"
        if log_p.exists():
            b_maint += self._path_bytes(log_p)
        for f in self.data_dir.glob("pushed_history.db*"):
            b_core += self._path_bytes(f)
        for name in ("settings.json", "topics.json", "server.pid"):
            f = self.data_dir / name
            if f.exists():
                b_cfg += self._path_bytes(f)

        protected = b_core + b_cfg
        data_total = b_conf + b_pdf + b_jobs + b_maint + protected
        cats = {
            "conf_cache": {"bytes": b_conf, "meta": "会议目录缓存文件", "size_label": _fmt_size(b_conf)},
            "pdfs": {"bytes": b_pdf, "meta": f"{n_pdf} 份 PDF 及交付记录", "count": n_pdf, "size_label": _fmt_size(b_pdf)},
            "jobs": {"bytes": b_jobs, "meta": f"{n_jobs_done} 期已结束任务快照" + (f"（另跳过 {n_jobs_skip} 个运行中任务）" if n_jobs_skip else ""), "count": n_jobs_done, "skipped_running": n_jobs_skip, "size_label": _fmt_size(b_jobs)},
            "maintenance": {"bytes": b_maint, "meta": f"{n_backup} 个数据库备份及运行日志", "count": n_backup, "size_label": _fmt_size(b_maint)},
        }
        return {
            "categories": cats, "data_total_bytes": data_total, "data_total_label": _fmt_size(data_total),
            "protected_bytes": protected, "protected_label": _fmt_size(protected),
            "db_core_label": _fmt_size(b_core), "data_dir": str(self.data_dir),
        }

    def cleanup_storage(self, categories: list, active_job_ids: set[str] | None = None) -> dict:
        """按勾选分类删除不再用的文件；全部限定在 data/ 的专用子目录内，不触碰任何 SQLite 表或配置。"""
        if not isinstance(categories, list):
            raise ValueError("清理项格式不正确。")
        clean = [c for c in dict.fromkeys(str(x) for x in categories) if c in self._CLEANABLE_CATEGORIES]
        if not clean:
            raise ValueError("请先勾选要清理的文件类型。")
        active = {str(x) for x in (active_job_ids or set())}
        before = self.storage_usage(active)

        if "conf_cache" in clean:
            d = self.data_dir / "conf_cache"
            d.mkdir(parents=True, exist_ok=True)
            for p in list(d.iterdir()):
                self._remove_fs_entry(p, d)

        if "pdfs" in clean:
            for pdf in list(self.reports_dir.rglob("*.pdf")):
                try:
                    if pdf.is_file() or pdf.is_symlink():
                        pdf.unlink()
                except OSError:
                    continue
            # 清理 reports 下的空日期子目录（保留 reports_dir 本身）
            subdirs = sorted([x for x in self.reports_dir.rglob("*") if x.is_dir()], key=lambda x: len(x.parts), reverse=True)
            for sd in subdirs:
                try:
                    sd.rmdir()  # 非空目录 rmdir 会失败并跳过，天然安全
                except OSError:
                    pass
            # 清理对应 PDF 已不存在的交付记录 JSON，不碰其它文件
            for jf in list(self.deliveries_dir.glob("*.json")):
                d = read_json(jf, None)
                dp = str((d or {}).get("pdf_path") or "") if isinstance(d, dict) else ""
                if not dp or not Path(dp).is_file():
                    try:
                        jf.unlink()
                    except OSError:
                        pass

        if "jobs" in clean:
            for d in list(self.jobs_dir.iterdir()):
                if d.is_symlink():
                    self._remove_fs_entry(d, self.jobs_dir)
                    continue
                if d.is_dir():
                    st = read_json(d / "status.json", {}) or {}
                    if d.name in active or (isinstance(st, dict) and st.get("status") in ("queued", "running")):
                        continue  # 运行中任务自动跳过
                    self._remove_fs_entry(d, self.jobs_dir)
                elif d.is_file():
                    self._remove_fs_entry(d, self.jobs_dir)

        if "maintenance" in clean:
            if self.backups_dir.exists():
                for p in list(self.backups_dir.iterdir()):
                    self._remove_fs_entry(p, self.backups_dir)
            # server.log 原地截断（而非 unlink），立即释放磁盘空间且当前服务的 append 句柄仍有效
            log_p = self.data_dir / "server.log"
            try:
                with open(log_p, "w", encoding="utf-8"):
                    pass
            except OSError:
                pass

        after = self.storage_usage(active)
        freed_total = sum(max(0, int(before["categories"][k]["bytes"]) - int(after["categories"][k]["bytes"])) for k in clean)
        return {"cleaned": clean, "freed_bytes": freed_total, "freed_label": _fmt_size(freed_total), "usage": after}

    @staticmethod
    def _remove_fs_entry(p: Path, expected_parent: Path) -> None:
        """安全删除单个已知父目录下的文件/子目录（校验父目录边界，不跟随链接到外部）。"""
        try:
            rp = p.resolve(strict=False)
            if rp.parent != expected_parent.resolve() and not p.is_symlink():
                return
            if p.is_dir() and not p.is_symlink():
                shutil.rmtree(p)
            else:
                p.unlink(missing_ok=True)
        except OSError:
            pass

    def list_valuable(self, topic_id: str = "", venue_group: str = "", pub_year=0, push_date: str = "",
                      q: str = "", page=1, page_size: int = 12) -> dict:
        """按主题/会议来源/发表年份/推送日期/关键词混合检索；SQL 侧 LIMIT/OFFSET 只解析当前页 paper_json，短连接用完即释放。"""
        topic_id = str(topic_id or "").strip()[:120]
        venue_group = str(venue_group or "").strip()[:80]
        push_date = str(push_date or "").strip()
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", push_date):
            push_date = ""
        q = str(q or "").strip()[:100]
        try:
            year_val = int(pub_year or 0)
        except (TypeError, ValueError):
            year_val = 0
        try:
            page = max(1, int(page or 1))
        except (TypeError, ValueError):
            page = 1
        page_size = max(1, min(50, int(page_size or 12)))

        where, params = [], []
        if topic_id:
            where.append("topic_id = ?")
            params.append(topic_id)
        if venue_group:
            where.append("venue_group = ?")
            params.append(venue_group)
        if 2000 <= year_val <= 2100:
            where.append("pub_year = ?")
            params.append(year_val)
        if push_date:
            where.append("pushed_at LIKE ?")
            params.append(push_date + "%")
        if q:
            like = f"%{q}%"
            where.append("(title LIKE ? OR authors_text LIKE ? OR paper_json LIKE ? OR venue_official LIKE ?)")
            params.extend([like, like, like, like])
        sql_where = ("WHERE " + " AND ".join(where)) if where else ""

        with self._history_db() as conn:
            total_all = int(conn.execute("SELECT COUNT(*) FROM valuable_papers").fetchone()[0])
            filtered = int(conn.execute(f"SELECT COUNT(*) FROM valuable_papers {sql_where}", params).fetchone()[0])
            total_pages = max(1, (filtered + page_size - 1) // page_size)
            if page > total_pages:
                page = total_pages
            offset = (page - 1) * page_size
            rows = conn.execute(
                f"SELECT vkey, pushed_at, paper_json FROM valuable_papers {sql_where} "
                f"ORDER BY pushed_ts DESC, vkey DESC LIMIT ? OFFSET ?",
                [*params, page_size, offset],
            ).fetchall()
        records = []
        for r in rows:
            try:
                p = json.loads(r["paper_json"] or "{}")
            except (json.JSONDecodeError, TypeError):
                p = {}
            if not isinstance(p, dict):
                p = {}
            p["vkey"] = r["vkey"]
            p["pushed_at_label"] = str(r["pushed_at"] or "")[:16].replace("T", " ")
            records.append(p)
        return {
            "records": records, "count": total_all, "filtered": filtered,
            "page": page, "page_size": page_size, "total_pages": total_pages,
        }

    def valuable_facets(self) -> dict:
        """返回主题、会议/来源分组、发表年份的可选值及总篇数（只读聚合，短连接）。"""
        with self._history_db() as conn:
            topics = conn.execute(
                "SELECT topic_id, MAX(topic_title) AS topic_title FROM valuable_papers "
                "WHERE topic_id != '' GROUP BY topic_id ORDER BY topic_title"
            ).fetchall()
            groups = [r[0] for r in conn.execute(
                "SELECT DISTINCT venue_group FROM valuable_papers WHERE venue_group != '' ORDER BY venue_group"
            ).fetchall()]
            years = [r[0] for r in conn.execute(
                "SELECT DISTINCT pub_year FROM valuable_papers WHERE pub_year > 0 ORDER BY pub_year DESC"
            ).fetchall()]
            count = int(conn.execute("SELECT COUNT(*) FROM valuable_papers").fetchone()[0])
        return {
            "topics": [{"id": r["topic_id"], "title": r["topic_title"]} for r in topics],
            "venues": groups, "years": years, "count": count,
        }

    def delete_valuable_papers(self, vkeys: list[str]) -> dict:
        """仅从有价值库移除（不影响去重库，被移除的论文仍不会重复推荐）。"""
        clean = [str(k) for k in (vkeys or []) if k][:500]
        with self.lock, self._history_db() as conn:
            for i in range(0, len(clean), 200):
                chunk = clean[i:i + 200]
                ph = ",".join("?" for _ in chunk)
                conn.execute(f"DELETE FROM valuable_papers WHERE vkey IN ({ph})", chunk)
            total = int(conn.execute("SELECT COUNT(*) FROM valuable_papers").fetchone()[0])
        return {"valuable_total": total, "requested": len(clean)}

    def delete_valuable_by_identity(self, paper: dict) -> None:
        pid = str(paper.get("arxiv_base_id") or "")
        vkeys = [k for k in identity_keys(paper) if k][:8]
        with self.lock, self._history_db() as conn:
            if pid:
                conn.execute("DELETE FROM valuable_papers WHERE arxiv_base_id = ?", (pid,))
            if vkeys:
                ph = ",".join("?" for _ in vkeys)
                conn.execute(f"DELETE FROM valuable_papers WHERE vkey IN ({ph})", vkeys)

    def list_history(self, page: int = 1, page_size: int = 30, q: str = "") -> dict:
        """分页按需读取已推送历史：每次只从数据库 LIMIT/OFFSET 取一页（默认 30 条）。"""
        page = max(1, int(page or 1))
        page_size = min(100, max(1, int(page_size or 30)))
        q = (q or "").strip()[:120]
        where, params = "", []
        if q:
            like = f"%{q}%"
            where = "WHERE title LIKE ? OR arxiv_base_id LIKE ? OR venue_official LIKE ? OR topic_title LIKE ?"
            params = [like, like, like, like]
        with self._history_db() as conn:
            total_all = int(conn.execute("SELECT COUNT(*) FROM pushed_papers").fetchone()[0])
            filtered = int(conn.execute(f"SELECT COUNT(*) FROM pushed_papers {where}", params).fetchone()[0])
            total_pages = max(1, (filtered + page_size - 1) // page_size)
            if page > total_pages:
                page = total_pages
            offset = (page - 1) * page_size
            rows = conn.execute(
                f"SELECT record_key, arxiv_base_id, source_type, source_label, venue_official, title, authors_json, "
                f"doi, first_submission_date, last_pushed_version, topic_id, topic_title, last_pushed_at, "
                f"pdf_url_local, abstract_url FROM pushed_papers {where} "
                f"ORDER BY last_pushed_at DESC, record_key DESC LIMIT ? OFFSET ?",
                [*params, page_size, offset],
            ).fetchall()
            records = []
            for r in rows:
                d = dict(r)
                try:
                    d["authors"] = json.loads(d.pop("authors_json") or "[]")
                except (json.JSONDecodeError, TypeError):
                    d.pop("authors_json", None)
                    d["authors"] = []
                records.append(d)
        try:
            db_bytes = self.history_db_path.stat().st_size
        except OSError:
            db_bytes = 0
        return {
            "records": records, "count": total_all, "filtered": filtered,
            "page": page, "page_size": page_size, "total_pages": total_pages,
            "db_bytes": db_bytes, "backups_dir": str(self.backups_dir),
            "recent_backups": len(self._recent_backup_files()),
        }

    def _recent_backup_files(self) -> list[Path]:
        try:
            rows = [p for p in self.backups_dir.glob("*.db") if p.is_file() and not p.name.startswith(".tmp-")]
            rows.sort(key=lambda p: p.stat().st_mtime, reverse=True)
            return rows[:5]
        except OSError:
            return []

    # ---------- 已推送数据库备份导出 / 导入 ----------
    def _sqlite_backup_to(self, target_path: Path) -> None:
        """用 SQLite 在线备份接口生成自包含单文件（自动并入 WAL，不依赖 -wal/-shm 文件）。"""
        tmp_path = self.backups_dir / f".tmp-{uuid.uuid4().hex}.db"
        src = sqlite3.connect(f"file:{self.history_db_path}?mode=ro", uri=True, timeout=30)
        dst = sqlite3.connect(str(tmp_path), timeout=30)
        try:
            src.backup(dst, pages=500)
        finally:
            dst.close()
            src.close()
        os.replace(str(tmp_path), str(target_path))

    def export_history_backup(self, prefix: str = "pushed_history") -> Path:
        """导出当前已推送数据库为一个独立 .db 备份文件，同时存放在 data/backups/ 下。"""
        self.backups_dir.mkdir(parents=True, exist_ok=True)
        stamp = time.strftime("%Y-%m-%d-%H%M%S")
        out_path = self.backups_dir / f"{prefix}-{stamp}.db"
        n = 1
        while out_path.exists():
            out_path = self.backups_dir / f"{prefix}-{stamp}-{n}.db"
            n += 1
        with self.lock:
            self._sqlite_backup_to(out_path)
        return out_path

    def _validate_backup_db(self, upload_path: Path):
        """只读校验上传文件：SQLite 头、完整性检查、必要表与字段；返回只读连接供后续分块读取（调用方负责 close）。"""
        try:
            with open(upload_path, "rb") as f:
                magic = f.read(16)
        except OSError as exc:
            raise ValueError(f"无法读取导入文件：{exc}") from None
        if magic != b"SQLite format 3\x00":
            raise ValueError("导入文件不是有效的 SQLite 数据库（文件头不符），请选择导出的 .db 备份文件。")
        conn = sqlite3.connect(f"file:{Path(upload_path).resolve()}?mode=ro", uri=True, timeout=30)
        try:
            row = conn.execute("PRAGMA integrity_check").fetchone()
            if not row or row[0] != "ok":
                raise ValueError("导入的 SQLite 文件完整性检查未通过（文件可能已损坏），当前数据库未做任何修改。")
            tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            if not {"pushed_papers", "pushed_keys"}.issubset(tables):
                raise ValueError("导入文件不是本应用的已推送数据库备份（缺少 pushed_papers / pushed_keys 表）。")
            cols = {r[1] for r in conn.execute("PRAGMA table_info(pushed_papers)")}
            required = {
                "record_key", "arxiv_base_id", "source_type", "source_label", "venue_official", "title",
                "title_normalized", "authors_json", "doi", "first_submission_date", "last_pushed_version",
                "topic_id", "topic_title", "last_pushed_at", "pdf_url_local", "abstract_url",
            }
            if not required.issubset(cols):
                raise ValueError("导入文件的 pushed_papers 表结构不完整，与当前应用版本不兼容。")
        except Exception as exc:
            conn.close()
            if isinstance(exc, ValueError):
                raise
            raise ValueError(f"导入文件数据库校验失败：{exc}") from None
        return conn

    @staticmethod
    def _paper_row_values(rec_key: str, d: dict) -> tuple:
        return (
            rec_key, d.get("arxiv_base_id", ""), d.get("source_type", "arxiv"), d.get("source_label", ""),
            d.get("venue_official", ""), d.get("title", ""), d.get("title_normalized", ""),
            d.get("authors_json") or "[]", d.get("doi", ""), d.get("first_submission_date", ""),
            d.get("last_pushed_version", "v1"), d.get("topic_id", ""), d.get("topic_title", ""),
            d.get("last_pushed_at", ""), d.get("pdf_url_local", ""), d.get("abstract_url", ""),
        )

    def import_history_backup(self, upload_path: Path, mode: str = "merge") -> dict:
        """导入备份：merge=合并并自动跳过已存在记录；overwrite=覆盖当前库。导入前自动备份当前库。"""
        if mode not in {"merge", "overwrite"}:
            raise ValueError("导入模式仅支持 merge（合并）或 overwrite（覆盖）。")
        # 先校验文件，再备份当前库（无效文件不会触发备份，也不改动现有数据库）
        src = self._validate_backup_db(Path(upload_path))
        try:
            before_safety = self.export_history_backup(prefix="before-import")
            added, skipped = 0, 0
            with self.lock, self._history_db() as conn:
                before_count = int(conn.execute("SELECT COUNT(*) FROM pushed_papers").fetchone()[0])
                if mode == "overwrite":
                    conn.execute("DELETE FROM pushed_keys")
                    conn.execute("DELETE FROM pushed_papers")
                scur = src.execute("SELECT * FROM pushed_papers")
                cols = [d[0] for d in scur.description]
                placeholders = ",".join("?" for _ in range(len(self._HISTORY_INSERT_COLS)))
                while True:
                    batch = scur.fetchmany(200)  # 每次只读 200 行进内存，用完随循环释放
                    if not batch:
                        break
                    rec_keys = [str(r[cols.index("record_key")]) for r in batch]
                    src_keys: dict[str, list[str]] = {k: [] for k in rec_keys}
                    ph = ",".join("?" for _ in rec_keys)
                    for rk, key_val in src.execute(f"SELECT record_key, key FROM pushed_keys WHERE record_key IN ({ph})", rec_keys):
                        if rk in src_keys and len(src_keys[rk]) < 64:
                            src_keys[rk].append(key_val)
                    for raw in batch:
                        d = dict(zip(cols, raw))
                        rec_key = str(d["record_key"])
                        cur = conn.execute(
                            f"INSERT OR IGNORE INTO pushed_papers ({', '.join(self._HISTORY_INSERT_COLS)}) VALUES ({placeholders})",
                            self._paper_row_values(rec_key, d),
                        )
                        if cur.rowcount == 0 and mode == "merge":
                            skipped += 1
                            continue
                        authors = []
                        try:
                            authors = json.loads(d.get("authors_json") or "[]")
                        except (json.JSONDecodeError, TypeError):
                            pass
                        rebuilt = identity_keys({"arxiv_base_id": d.get("arxiv_base_id", ""), "title": d.get("title", ""),
                                                "doi": d.get("doi", ""), "authors": authors})
                        all_keys = list(dict.fromkeys([*rebuilt, *src_keys.get(rec_key, [])]))
                        conn.execute("DELETE FROM pushed_keys WHERE record_key = ?", (rec_key,))
                        conn.executemany(
                            "INSERT OR IGNORE INTO pushed_keys (key, record_key) VALUES (?, ?)",
                            [(k, rec_key) for k in all_keys if k],
                        )
                        added += 1
                conn.execute("DELETE FROM pushed_keys WHERE record_key NOT IN (SELECT record_key FROM pushed_papers)")
                after_count = int(conn.execute("SELECT COUNT(*) FROM pushed_papers").fetchone()[0])
                valuable_added = 0
                has_val_table = bool(src.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='valuable_papers'").fetchone())
                if has_val_table:
                    if mode == "overwrite":
                        conn.execute("DELETE FROM valuable_papers")
                    vcols = self._VALUABLE_COLS
                    vph = ",".join("?" for _ in vcols)
                    vcur = src.execute(f"SELECT {', '.join(vcols)} FROM valuable_papers")
                    while True:
                        vb = vcur.fetchmany(200)
                        if not vb:
                            break
                        for tuple_row in vb:
                            cur = conn.execute(f"INSERT OR IGNORE INTO valuable_papers ({', '.join(vcols)}) VALUES ({vph})", tuple(tuple_row))
                            if cur.rowcount:
                                valuable_added += 1
            return {
                "mode": mode, "added": added, "skipped": skipped,
                "before": before_count, "count": after_count,
                "valuable_added": valuable_added,
                "safety_backup_name": before_safety.name,
            }
        finally:
            src.close()

    _HISTORY_INSERT_COLS = (
        "record_key", "arxiv_base_id", "source_type", "source_label", "venue_official", "title",
        "title_normalized", "authors_json", "doi", "first_submission_date", "last_pushed_version",
        "topic_id", "topic_title", "last_pushed_at", "pdf_url_local", "abstract_url",
    )

    def record_delivery(self, delivery: dict, ids: list[str] | None = None) -> dict:
        if delivery.get("demo"):
            raise ValueError("演示数据不写入已推送历史，以免污染正式去重；正式检索生成后再登记即可。")
        papers = delivery.get("papers", [])
        by_id = {p["arxiv_base_id"]: p for p in papers}
        target_ids = list(dict.fromkeys(ids or list(by_id.keys())))
        if not target_ids:
            raise ValueError("本次交付没有可登记的论文（全期 0 篇时无需登记）")
        unknown = [pid for pid in target_ids if pid not in by_id]
        if unknown:
            raise ValueError(f"以下 ID 不在本次推送清单中：{', '.join(unknown)}")
        with self.lock, self._history_db() as conn:
            conflicts = []
            prepared = []
            batch_seen: set[str] = set()
            for pid in target_ids:
                p = by_id[pid]
                keys = list(dict.fromkeys(identity_keys(p)))
                hit = None
                if keys:
                    ph = ",".join("?" for _ in keys)
                    hit = conn.execute(f"SELECT 1 FROM pushed_keys WHERE key IN ({ph}) LIMIT 1", keys).fetchone()
                if hit:
                    conflicts.append(f"{pid}（《{p.get('title', '')[:40]}》已在历史中）")
                elif batch_seen.intersection(keys):
                    conflicts.append(f"{pid}（《{p.get('title', '')[:40]}》与本次批次内另一篇重复）")
                else:
                    batch_seen.update(keys)
                    prepared.append((pid, p, keys))
            if conflicts:
                raise ValueError("登记被拒绝：以下论文已推送过，本次未写入任何记录。\n" + "\n".join(conflicts))
            now = time.strftime("%Y-%m-%dT%H:%M:%S%z")
            saved = []
            for pid, p, keys in prepared:
                rec_key = f"paper:{pid}"
                row = {
                    "arxiv_base_id": pid, "source_type": p.get("source_type", "arxiv"),
                    "venue_official": p.get("venue_official", ""), "title": p.get("title", ""),
                    "authors": p.get("authors") or [], "doi": p.get("doi", ""),
                    "first_submission_date": p.get("first_submission_date", ""),
                    "last_pushed_version": p.get("latest_version", "v1"),
                    "topic_id": p.get("digest_topic", ""), "topic_title": p.get("digest_topic_title", ""),
                    "last_pushed_at": now, "pdf_url_local": delivery.get("pdf_rel", ""),
                    "abstract_url": p.get("abstract_url", ""), "source_label": "",
                }
                self._insert_history_row(conn, rec_key, row, keys)
                saved.append(pid)
            total = int(conn.execute("SELECT COUNT(*) FROM pushed_papers").fetchone()[0])
        return {"recorded": saved, "count": total}

    def delete_history(self, record_keys: list[str]) -> dict:
        clean = [str(k) for k in (record_keys or []) if k][:2000]
        with self.lock, self._history_db() as conn:
            for i in range(0, len(clean), 200):
                chunk = clean[i:i + 200]
                ph = ",".join("?" for _ in chunk)
                conn.execute(f"DELETE FROM pushed_keys WHERE record_key IN ({ph})", chunk)
                conn.execute(f"DELETE FROM pushed_papers WHERE record_key IN ({ph})", chunk)
            total = int(conn.execute("SELECT COUNT(*) FROM pushed_papers").fetchone()[0])
        return {"count": total}

    def clear_history(self) -> dict:
        with self.lock, self._history_db() as conn:
            conn.execute("DELETE FROM pushed_keys")
            conn.execute("DELETE FROM pushed_papers")
        # 连接关闭后单独执行 VACUUM 回收数据库文件空间（VACUUM 不能放在事务内）
        vconn = sqlite3.connect(str(self.history_db_path), timeout=30)
        try:
            vconn.execute("VACUUM")
        finally:
            vconn.close()
        return {"count": 0}

    # ---------- 任务与交付快照 ----------
    def save_job_status(self, job_id: str, status: dict) -> None:
        atomic_json(self.jobs_dir / job_id / "status.json", status)

    def load_job_status(self, job_id: str) -> dict | None:
        return read_json(self.jobs_dir / job_id / "status.json", None)

    def save_job_result(self, job_id: str, result: dict) -> None:
        atomic_json(self.jobs_dir / job_id / "result.json", result)

    def load_job_result(self, job_id: str) -> dict | None:
        return read_json(self.jobs_dir / job_id / "result.json", None)

    def latest_job_id(self) -> str | None:
        latest, latest_id = 0.0, None
        for p in self.jobs_dir.glob("*/status.json"):
            try:
                mtime = p.stat().st_mtime
                if mtime > latest:
                    latest, latest_id = mtime, p.parent.name
            except OSError:
                continue
        return latest_id

    def latest_result_job_id(self) -> str | None:
        """最近一次成功且有 result.json 的任务 ID。按 result.json 写入时间倒序，逐个仅读 status.json 判定后即停，不把结果读入内存。"""
        cands = []
        for p in self.jobs_dir.glob("*/result.json"):
            try:
                cands.append((p.stat().st_mtime, p.parent.name))
            except OSError:
                continue
        cands.sort(key=lambda x: x[0], reverse=True)
        for _, jid in cands:
            status_path = self.jobs_dir / jid / "status.json"
            st = read_json(status_path, None)
            if st is None or st.get("status") == "done":
                return jid
        return None

    def save_delivery(self, delivery_id: str, data: dict) -> None:
        atomic_json(self.deliveries_dir / f"{delivery_id}.json", data)

    def load_delivery(self, delivery_id: str) -> dict | None:
        if not re.fullmatch(r"[A-Za-z0-9_-]+", delivery_id or ""):
            return None
        return read_json(self.deliveries_dir / f"{delivery_id}.json", None)


# ---------- 论文身份与跨 ID 去重 ----------
def normalize_title(title: str) -> str:
    import unicodedata
    return " ".join(re.sub(r"[^\w\s]", " ", unicodedata.normalize("NFKC", title or "").casefold()).split())


def parse_arxiv_id(value: str) -> tuple[str, str]:
    v = str(value or "").strip()
    v = re.sub(r"^(?:arxiv:|https?://(?:export\.)?arxiv\.org/(?:abs|pdf)/)", "", v, flags=re.I)
    v = v.split("?")[0].split("#")[0]
    v = re.sub(r"\.pdf$", "", v, flags=re.I)
    m = re.fullmatch(r"((?:\d{4}\.\d{4,5})|(?:[a-zA-Z.-]+/\d{7}))(v\d+)?", v)
    return (m.group(1), m.group(2) or "v1") if m else ("", "")


def normalize_doi(value: str) -> str:
    return re.sub(r"^(?:https?://(?:dx\.)?doi\.org/|doi:\s*)", "", value or "", flags=re.I).strip().lower()


def identity_keys(paper: dict) -> list[str]:
    base, _ = parse_arxiv_id(paper.get("arxiv_base_id") or paper.get("entry_id", ""))
    keys = []
    if base:
        keys.append(f"arxiv:{base}")
    doi = normalize_doi(paper.get("doi", ""))
    if doi and not doi.startswith("10.48550/arxiv."):
        keys.append(f"doi:{doi}")
    title = normalize_title(paper.get("title", ""))
    authors = paper.get("authors") or []
    first_author = normalize_title(authors[0]) if authors else ""
    if title and first_author:
        keys.append(f"ta:{title}|{first_author}")
    if not base and paper.get("arxiv_base_id"):
        keys.append(f"paperid:{paper['arxiv_base_id']}")
    return keys


def already_pushed(paper: dict, records: dict | None = None) -> bool:
    """兼容纯内存字典的辅助判断（正式去重请用 Storage.is_pushed / Storage.filter_unseen，避免整库读入内存）。"""
    if not records:
        return False
    keys = set(identity_keys(paper))
    if not keys:
        return False
    for rec in records.values():
        if rec.get("last_pushed_at") and keys.intersection(rec.get("keys") or identity_keys(rec)):
            return True
    return False


def deduplicate_papers(papers: list[dict]) -> list[dict]:
    seen, out = set(), []
    for p in papers:
        keys = identity_keys(p)
        # 任一身份键（base ID / DOI / 标题+一作）命中即跳过，否则整组键一次性加入集合
        if any(k in seen for k in keys):
            continue
        seen.update(keys)
        out.append(p)
    return out
