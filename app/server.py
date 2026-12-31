#!/usr/bin/env python3
"""前沿学术论文推送本地网页应用服务（arXiv / 主流学术会议；仅监听本机回环地址）。"""
from __future__ import annotations

import argparse
import atexit
import json
import os
import signal
import sys
import tempfile
import threading
import time
import traceback
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(BASE_DIR))

from core.conf_client import get_available_years, public_catalog
from core.llm_client import LLMClient
from core.pipeline import JobManager, create_delivery, record_delivery_by_id, record_web_selection, remove_and_replace_recommendation
from core.storage import PROVIDER_DEFAULTS, Storage
from core.staging_export import list_staged_papers, save_paper_pdf_to_staging

INDEX_HTML = BASE_DIR / "web" / "index.html"


class AppContext:
    def __init__(self, data_dir: Path):
        self.storage = Storage(data_dir)
        self.jobs = JobManager(self.storage)


def make_handler(ctx: AppContext):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):
            sys.stderr.write("[%s] %s\n" % (self.log_date_time_string(), fmt % args))

        # ---------- 安全与基础 IO ----------
        def _origin_ok(self) -> bool:
            host = (self.headers.get("Host") or "").split(":")[0].strip("[]").lower()
            if host not in {"127.0.0.1", "localhost", "::1"}:
                return False
            origin = self.headers.get("Origin")
            if origin:
                oh = (urllib.parse.urlparse(origin).hostname or "").lower()
                if oh not in {"127.0.0.1", "localhost", "::1"}:
                    return False
            return True

        def _send_bytes(self, code: int, body: bytes, content_type: str, extra_headers: dict | None = None):
            self.send_response(code)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            for k, v in (extra_headers or {}).items():
                self.send_header(k, v)
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

        def _json(self, data, code: int = 200):
            body = json.dumps(data, ensure_ascii=False).encode("utf-8")
            self._send_bytes(code, body, "application/json; charset=utf-8")

        def _send_file_download(self, path: Path, content_type: str = "application/octet-stream"):
            size = path.stat().st_size
            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(size))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Content-Disposition", f'attachment; filename="{path.name}"')
            self.end_headers()
            with open(path, "rb") as f:
                while True:
                    chunk = f.read(65536)
                    if not chunk:
                        break
                    self.wfile.write(chunk)

        def _error(self, code: int, message: str):
            self._json({"error": message}, code=code)

        def _read_json(self) -> dict:
            try:
                length = int(self.headers.get("Content-Length") or 0)
            except ValueError:
                raise ValueError("请求长度无效") from None
            if length <= 0:
                return {}
            if length > 5 * 1024 * 1024:
                raise ValueError("请求内容过大")
            raw = self.rfile.read(length)
            try:
                data = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                raise ValueError("请求 JSON 格式无效") from None
            if not isinstance(data, dict):
                raise ValueError("请求体必须是 JSON 对象")
            return data

        def _guard(self) -> bool:
            if not self._origin_ok():
                self._error(403, "拒绝非本机来源的请求。")
                return False
            return True

        # ---------- 路由 ----------
        def do_GET(self):
            if not self._guard():
                return
            path = urllib.parse.urlparse(self.path).path
            query = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            try:
                if path in {"/", "/index.html"}:
                    self._send_bytes(200, INDEX_HTML.read_bytes(), "text/html; charset=utf-8")
                    return
                if path == "/api/health":
                    self._json({"ok": True, "service": "arxiv-paper-web-digest", "version": "0.4.0", "name": "前沿学术论文推送"})
                    return
                if path == "/api/conferences":
                    self._json({"conferences": public_catalog()})
                    return
                if path.startswith("/api/conferences/") and path.endswith("/years"):
                    cid = path.split("/")[3]
                    refresh = (query.get("refresh") or ["0"])[0] in {"1", "true", "yes"}
                    try:
                        self._json(get_available_years(cid, refresh=refresh))
                    except ValueError as exc:
                        self._error(400, str(exc))
                    return
                if path == "/api/settings":
                    self._json(ctx.storage.public_settings())
                    return
                if path == "/api/topics":
                    self._json(ctx.storage.get_topics())
                    return
                if path == "/api/jobs/latest":
                    jid = ctx.storage.latest_job_id()
                    self._json({"job": ctx.jobs.get_status(jid) if jid else None})
                    return
                if path == "/api/jobs/latest-result":
                    jid = ctx.storage.latest_result_job_id()
                    self._json({"job": ctx.jobs.get_status(jid) if jid else None})
                    return
                if path.startswith("/api/jobs/"):
                    parts = path.strip("/").split("/")
                    job_id = parts[2] if len(parts) >= 3 else ""
                    if len(parts) == 4 and parts[3] == "result":
                        result = ctx.storage.load_job_result(job_id)
                        if result is None:
                            self._error(404, "该任务暂无结果数据。")
                        else:
                            self._json(result)
                        return
                    st = ctx.jobs.get_status(job_id)
                    if st is None:
                        self._error(404, "未找到该任务。")
                    else:
                        self._json(st)
                    return
                if path == "/api/storage/usage":
                    self._json(ctx.storage.storage_usage(ctx.jobs.active_job_ids()))
                    return
                if path == "/api/valuable/facets":
                    self._json(ctx.storage.valuable_facets())
                    return
                if path == "/api/valuable":
                    try:
                        v_page = int((query.get("page") or ["1"])[0])
                    except ValueError:
                        v_page = 1
                    self._json(ctx.storage.list_valuable(
                        topic_id=(query.get("topic_id") or [""])[0],
                        venue_group=(query.get("venue") or [""])[0],
                        pub_year=(query.get("year") or [""])[0],
                        push_date=(query.get("push_date") or [""])[0],
                        q=(query.get("q") or [""])[0],
                        page=v_page, page_size=12,
                    ))
                    return
                if path == "/api/history/export":
                    backup_file = ctx.storage.export_history_backup()
                    self._send_file_download(backup_file)
                    return
                if path == "/api/history":
                    try:
                        h_page = int((query.get("page") or ["1"])[0])
                    except ValueError:
                        h_page = 1
                    try:
                        h_size = int((query.get("page_size") or ["30"])[0])
                    except ValueError:
                        h_size = 30
                    h_q = (query.get("q") or [""])[0]
                    payload = ctx.storage.list_history(h_page, h_size, h_q)
                    payload["data_dir"] = str(ctx.storage.data_dir)
                    payload["db_path"] = str(ctx.storage.history_db_path)
                    self._json(payload)
                    return
                if path == "/api/reports":
                    files = []
                    for p in ctx.storage.reports_dir.rglob("*.pdf"):
                        try:
                            st = p.stat()
                            rel = "/" + str(p.relative_to(ctx.storage.reports_dir)).replace("\\", "/")
                            files.append({"name": p.name, "url": "/reports" + rel, "size": st.st_size, "mtime": st.st_mtime})
                        except OSError:
                            continue
                    files.sort(key=lambda x: x["mtime"], reverse=True)
                    self._json({"reports": files[:50]})
                    return
                if path.startswith("/reports/"):
                    rel = urllib.parse.unquote(path[len("/reports/"):])
                    target = (ctx.storage.reports_dir / rel).resolve()
                    root = ctx.storage.reports_dir.resolve()
                    if root not in target.parents or not target.is_file() or target.suffix.lower() != ".pdf":
                        self._error(404, "PDF 文件不存在。")
                        return
                    quoted = urllib.parse.quote(target.name)
                    disp = "attachment" if str((query.get("download") or [""])[0]) == "1" else "inline"
                    self._send_bytes(200, target.read_bytes(), "application/pdf",
                                     {"Content-Disposition": f"{disp}; filename*=UTF-8''{quoted}"})
                    return
                self._error(404, "接口不存在。")
            except Exception as exc:
                self._handle_exc(exc)

        def do_HEAD(self):
            self.do_GET()

        def do_POST(self):
            if not self._guard():
                return
            path = urllib.parse.urlparse(self.path).path
            query = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            try:
                if path == "/api/history/import":
                    try:
                        length = int(self.headers.get("Content-Length") or 0)
                    except ValueError:
                        length = -1
                    if length <= 0:
                        raise ValueError("导入文件为空或未读取到上传内容。")
                    if length > 512 * 1024 * 1024:
                        raise ValueError("导入文件超过 512 MB 上限。")
                    mode = (query.get("mode") or ["merge"])[0]
                    ctx.storage.backups_dir.mkdir(parents=True, exist_ok=True)
                    fd, tmp_name = tempfile.mkstemp(prefix=".upload-", suffix=".db", dir=str(ctx.storage.backups_dir))
                    tmp_path = Path(tmp_name)
                    try:
                        remaining = length
                        with os.fdopen(fd, "wb") as f:
                            while remaining > 0:
                                chunk = self.rfile.read(min(65536, remaining))
                                if not chunk:
                                    break
                                f.write(chunk)
                                remaining -= len(chunk)
                        if remaining != 0:
                            raise ValueError("上传数据不完整，请重新选择备份文件。")
                        result = ctx.storage.import_history_backup(tmp_path, mode)
                        self._json(result)
                    finally:
                        for suffix in ("", "-wal", "-shm"):
                            try:
                                Path(str(tmp_path) + suffix).unlink(missing_ok=True)
                            except OSError:
                                pass
                    return
                body = self._read_json()
                if path == "/api/settings":
                    self._json(ctx.storage.save_settings(body))
                    return
                if path == "/api/settings/test":
                    saved = ctx.storage.get_settings()
                    merged = dict(saved)
                    for k in ("provider", "model", "base_url"):
                        if body.get(k):
                            merged[k] = str(body[k]).strip()
                    if merged["provider"] != saved["provider"] and not body.get("model"):
                        merged["model"] = PROVIDER_DEFAULTS[merged["provider"]]["model"]
                    if merged["provider"] != saved["provider"] and not body.get("base_url"):
                        merged["base_url"] = PROVIDER_DEFAULTS[merged["provider"]]["base_url"]
                    if body.get("api_key") and not str(body["api_key"]).startswith("••"):
                        merged["api_key"] = str(body["api_key"]).strip()
                    if body.get("timeout"):
                        merged["timeout"] = int(body["timeout"])
                    result = LLMClient(merged).test_connection()
                    self._json(result)
                    return
                if path == "/api/topics/reorder":
                    self._json(ctx.storage.reorder_active_topics(body.get("topic_ids")))
                    return
                if path == "/api/topics":
                    if body.get("preset_id"):
                        self._json(ctx.storage.add_preset_to_active(str(body["preset_id"])))
                    else:
                        self._json(ctx.storage.add_custom_topic(
                            body.get("title", ""), body.get("terms", []),
                            add_to_active=bool(body.get("add_to_active", True)),
                        ))
                    return
                if path == "/api/topics/suggest-keywords":
                    title = str(body.get("title") or "").strip()
                    if not title:
                        raise ValueError("请先填写主题名称，再让 AI 生成检索词。")
                    terms = LLMClient(ctx.storage.get_settings()).suggest_keywords(title)
                    self._json({"terms": terms})
                    return
                if path == "/api/run":
                    job_id = ctx.jobs.start(body)
                    self._json({"job_id": job_id})
                    return
                if path == "/api/reports/reveal":
                    rel_url = str(body.get("pdf_url") or "")
                    if not rel_url.startswith("/reports/"):
                        raise ValueError("无效的 PDF 路径。")
                    rel = urllib.parse.unquote(rel_url[len("/reports/"):])
                    target = (ctx.storage.reports_dir / rel).resolve()
                    root = ctx.storage.reports_dir.resolve()
                    if root not in target.parents or not target.is_file() or target.suffix.lower() != ".pdf":
                        raise ValueError("PDF 文件不存在或已被移动。")
                    import subprocess as _sp
                    if sys.platform == "darwin":
                        _sp.Popen(["open", "-R", str(target)], stdout=_sp.DEVNULL, stderr=_sp.DEVNULL)
                    else:
                        _sp.Popen(["open" if sys.platform.startswith("linux") else "explorer", str(target.parent)], stdout=_sp.DEVNULL, stderr=_sp.DEVNULL)
                    self._json({"ok": True, "path": str(target)})
                    return

                if path == "/api/staging/save-pdf":
                    self._json(save_paper_pdf_to_staging(
                        body.get("paper") or {}, str(body.get("staging_dir") or ""), str(body.get("vault_root") or ""),
                        ctx.storage.data_dir,
                    ))
                    return
                if path == "/api/staging/status":
                    self._json(list_staged_papers(
                        body.get("paper_ids"), str(body.get("staging_dir") or ""), str(body.get("vault_root") or ""),
                        ctx.storage.data_dir,
                    ))
                    return
                if path == "/api/storage/cleanup":
                    self._json(ctx.storage.cleanup_storage(body.get("categories"), ctx.jobs.active_job_ids()))
                    return
                if path == "/api/valuable/delete":
                    self._json(ctx.storage.delete_valuable_papers(body.get("vkeys") or []))
                    return
                if path == "/api/recommend/remove":
                    self._json(remove_and_replace_recommendation(
                        str(body.get("job_id") or ""), str(body.get("paper_id") or ""),
                        ctx.storage, ctx.storage.get_settings(),
                    ))
                    return
                if path == "/api/deliver":
                    job_id = str(body.get("job_id") or "")
                    result = create_delivery(job_id, body, ctx.storage, ctx.storage.get_settings())
                    self._json(result)
                    return
                if path == "/api/record":
                    if body.get("job_id") and not body.get("delivery_id"):
                        result = record_web_selection(str(body["job_id"]), body, ctx.storage)
                    else:
                        result = record_delivery_by_id(str(body.get("delivery_id") or ""), ctx.storage, body.get("ids"))
                    self._json(result)
                    return
                if path == "/api/history/delete":
                    self._json(ctx.storage.delete_history([str(k) for k in (body.get("keys") or [])]))
                    return
                if path == "/api/history/clear":
                    self._json(ctx.storage.clear_history())
                    return
                self._error(404, "接口不存在。")
            except Exception as exc:
                self._handle_exc(exc)

        def do_PUT(self):
            if not self._guard():
                return
            path = urllib.parse.urlparse(self.path).path
            try:
                body = self._read_json()
                if path.startswith("/api/topics/"):
                    topic_id = path.rsplit("/", 1)[-1]
                    self._json(ctx.storage.update_active_topic(topic_id, body))
                    return
                self._error(404, "接口不存在。")
            except Exception as exc:
                self._handle_exc(exc)

        def do_DELETE(self):
            if not self._guard():
                return
            path = urllib.parse.urlparse(self.path).path
            try:
                if path.startswith("/api/topics/"):
                    topic_id = path.rsplit("/", 1)[-1]
                    self._json(ctx.storage.remove_active_topic(topic_id))
                    return
                self._error(404, "接口不存在。")
            except Exception as exc:
                self._handle_exc(exc)

        def _handle_exc(self, exc: Exception):
            if isinstance(exc, ValueError):
                self._error(400, str(exc))
            elif isinstance(exc, FileExistsError):
                self._error(409, str(exc))
            elif isinstance(exc, RuntimeError):
                self._error(400, str(exc))
            else:
                traceback.print_exc()
                self._error(500, f"服务器处理异常：{type(exc).__name__}: {exc}")

    return Handler


def main():
    parser = argparse.ArgumentParser(description="前沿学术论文推送网页应用")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8790)
    parser.add_argument("--data-dir", type=Path, default=Path(os.environ.get("PAPER_DIGEST_DATA_DIR", str(BASE_DIR / "data"))))
    parser.add_argument("--parent-pid", type=int, default=int(os.environ.get("PAPER_DIGEST_PARENT_PID") or 0))
    args = parser.parse_args()

    ctx = AppContext(args.data_dir)
    handler = make_handler(ctx)
    httpd = ThreadingHTTPServer((args.host, args.port), handler)
    httpd.daemon_threads = True

    pid_file = ctx.storage.data_dir / "server.pid"
    pid_file.write_text(str(os.getpid()), encoding="utf-8")

    def cleanup(*_):
        try:
            pid_file.unlink(missing_ok=True)
        except OSError:
            pass

    def _watch_parent(ppid: int):
        # 父进程（Obsidian 渲染进程）退出/被回收后自行退出，防止 Electron 退出时不回调 onunload 造成孤儿进程
        while True:
            time.sleep(2.0)
            try:
                if os.getppid() != ppid:
                    os.kill(os.getpid(), signal.SIGTERM)
                    return
            except Exception:
                return

    if args.parent_pid > 1:
        threading.Thread(target=_watch_parent, args=(args.parent_pid,), daemon=True).start()

    atexit.register(cleanup)
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    url = f"http://{args.host}:{httpd.server_address[1]}"
    print(f"前沿学术论文推送已启动：{url}（数据目录：{ctx.storage.data_dir}）", flush=True)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()


if __name__ == "__main__":
    main()
