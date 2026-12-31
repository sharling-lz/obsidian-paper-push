"""OpenAI / DeepSeek（及 OpenAI 兼容接口）调用客户端：统一处理 JSON 输出与可读报错。"""
from __future__ import annotations

import json
import re
import socket
import time
import urllib.error
import urllib.parse
import urllib.request

from .storage import clean_terms


def chat_endpoint(base_url: str, provider: str = "deepseek") -> str:
    base = (base_url or "").strip().rstrip("/")
    if base.endswith("/chat/completions"):
        return base
    if base.endswith("/v1"):
        return base + "/chat/completions"
    path = urllib.parse.urlparse(base).path
    if not path and provider == "openai":
        return base + "/v1/chat/completions"
    return base + "/chat/completions"


def extract_json(text: str) -> dict:
    raw = (text or "").strip()
    raw = re.sub(r"^```(?:json)?\s*", "", raw, flags=re.I)
    raw = re.sub(r"\s*```$", "", raw)
    try:
        obj = json.loads(raw)
        if isinstance(obj, dict):
            return obj
    except json.JSONDecodeError:
        pass
    start, end = raw.find("{"), raw.rfind("}")
    if start >= 0 and end > start:
        obj = json.loads(raw[start:end + 1])
        if isinstance(obj, dict):
            return obj
    raise ValueError("模型未返回合法的 JSON 对象")


class LLMClient:
    def __init__(self, settings: dict):
        self.provider = settings.get("provider") or "deepseek"
        self.api_key = (settings.get("api_key") or "").strip()
        self.model = (settings.get("model") or "").strip()
        self.base_url = (settings.get("base_url") or "").strip()
        self.timeout = int(settings.get("timeout") or 180)
        if not self.api_key:
            raise ValueError("尚未填写 API Key：请点击右上角“设置”，填入 OpenAI 或 DeepSeek 的 API Key。")
        if not self.model:
            raise ValueError("模型名称不能为空")

    def _post(self, body: dict) -> dict:
        url = chat_endpoint(self.base_url, self.provider)
        parsed = urllib.parse.urlparse(url)
        if parsed.scheme != "https" and parsed.hostname not in {"127.0.0.1", "localhost"}:
            raise ValueError("模型接口地址必须使用 HTTPS（本机测试地址除外）")
        headers = {
            "Content-Type": "application/json",
            "Authorization": f"Bearer {self.api_key}",
        }
        req = urllib.request.Request(url, data=json.dumps(body, ensure_ascii=False).encode("utf-8"), headers=headers, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            raw = exc.read(6000).decode("utf-8", errors="replace")
            safe_raw = raw.replace(self.api_key, "***")[:600]
            detail = ""
            try:
                detail = (json.loads(raw).get("error") or {}).get("message") or ""
            except Exception:
                detail = ""
            detail = str(detail or safe_raw)[:400].replace(self.api_key, "***")
            code = exc.code
            # 兼容部分模型参数差异：response_format / max_completion_tokens
            if code == 400 and "response_format" in body and ("response_format" in raw or "json_object" in raw):
                raise _RetryableParamError("response_format") from None
            if code == 400 and "max_tokens" in body and "max_completion_tokens" in raw:
                raise _RetryableParamError("max_tokens") from None
            hints = {
                400: "请求参数被拒绝", 401: "API Key 无效、过期或不属于该平台",
                402: "账户余额不足，请先充值", 403: "API Key 无权限访问该模型",
                404: "模型名称或接口地址不存在，请检查 Model 和 Base URL",
                429: "触发接口限流或额度耗尽，请稍后重试或降低候选数量",
            }
            hint = hints.get(code, f"模型服务端错误（HTTP {code}）" if code >= 500 else f"HTTP {code}")
            raise RuntimeError(f"{hint}。{detail}") from None
        except (urllib.error.URLError, TimeoutError, socket.timeout) as exc:
            reason = getattr(exc, "reason", exc)
            if isinstance(reason, (TimeoutError, socket.timeout)):
                raise RuntimeError(f"连接模型服务超时（{self.timeout} 秒），可检查网络/代理或调大超时时间。") from None
            raise RuntimeError(f"无法连接模型接口（{self.base_url}）。若使用 OpenAI，请确认当前网络可访问或配置可用代理地址。{reason}") from None

    def chat_text(self, messages: list[dict], max_tokens: int = 8192, json_mode: bool = True, temperature: float = 0.2) -> str:
        body = {
            "model": self.model,
            "messages": messages,
            "temperature": temperature,
            "max_tokens": max_tokens,
        }
        if json_mode:
            body["response_format"] = {"type": "json_object"}
        use_completion_tokens = False
        for _ in range(4):
            try:
                data = self._post(body)
                break
            except _RetryableParamError as err:
                if err.param == "response_format":
                    body.pop("response_format", None)
                elif err.param == "max_tokens" and not use_completion_tokens:
                    body["max_completion_tokens"] = body.pop("max_tokens")
                    use_completion_tokens = True
                else:
                    raise RuntimeError("模型接口参数不兼容，请更换模型（推荐 deepseek-chat 或 gpt-4o-mini）。") from None
        else:
            raise RuntimeError("模型接口参数重试失败")
        try:
            content = data["choices"][0]["message"]["content"]
        except (KeyError, IndexError, TypeError):
            raise RuntimeError("模型接口返回格式异常，未找到 choices[0].message.content") from None
        if not content or not str(content).strip():
            raise RuntimeError("模型返回了空内容，请重试或更换模型（如 deepseek-chat / gpt-4o-mini）")
        return str(content)

    def chat_json(self, system_prompt: str, payload: dict, max_tokens: int = 8192, temperature: float = 0.2) -> dict:
        sys_text = "你必须只输出一个合法的 JSON 对象，不要输出 Markdown 代码块标记，也不要输出任何 JSON 以外的文字。\n" + system_prompt
        messages = [
            {"role": "system", "content": sys_text},
            {"role": "user", "content": json.dumps(payload, ensure_ascii=False)},
        ]
        last_error = ""
        for attempt in range(2):
            content = self.chat_text(messages, max_tokens=max_tokens, json_mode=True, temperature=temperature)
            try:
                return extract_json(content)
            except (json.JSONDecodeError, ValueError) as exc:
                last_error = str(exc)
                messages.append({"role": "assistant", "content": content[:4000]})
                messages.append({"role": "user", "content": "上次输出不是可解析的 JSON。请重新完整输出合法 JSON 对象，字段齐全，不要截断，不要附加说明。"})
        raise RuntimeError(f"模型两次输出均未通过 JSON 解析：{last_error}。建议降低单次处理数量或换用 deepseek-chat / gpt-4o-mini。")

    def test_connection(self) -> dict:
        t0 = time.time()
        out = self.chat_json(
            "这是一个连通性测试。请返回 {\"ok\": true, \"reply\": \"连接成功\"}。",
            {"ping": "hello"}, max_tokens=512, temperature=0,
        )
        return {"ok": bool(out.get("ok", True)), "reply": str(out.get("reply", "连接成功")), "model": self.model,
                "latency_ms": int((time.time() - t0) * 1000)}

    def suggest_keywords(self, title: str) -> list[str]:
        out = self.chat_json(
            "你是 arXiv 检索专家。根据用户给出的中文研究主题，给出 5~8 个适合在 arXiv 标题或摘要中精确匹配的英文短语。"
            "要求：每个短语 2~5 个英文单词，使用领域真实常用术语（避免过于宽泛的单个单词），只返回 JSON：{\"terms\": [\"...\"]}。",
            {"title": title}, max_tokens=1024, temperature=0.2,
        )
        terms = clean_terms(out.get("terms", []))
        if not terms:
            raise RuntimeError("模型未给出可用的英文检索词")
        return terms


class _RetryableParamError(Exception):
    def __init__(self, param: str):
        self.param = param
