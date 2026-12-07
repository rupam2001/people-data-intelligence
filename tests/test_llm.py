# tests for src/llm.py: settings per provider, and what is sent to / read from each API.
# a tiny local http server stands in for OpenAI / Gemini / LM Studio, so no keys or network are needed.
# run: python -m pytest tests/test_llm.py -q

import json
import time
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from src import llm

CFG = {"llm": {
    "provider": "lmstudio", "timeout_s": 5,
    "providers": {
        "lmstudio": {"type": "openai_compatible", "base_url": "http://x/v1", "api_key": "lm-studio"},
        "openai": {"type": "openai", "base_url": "http://x/v1", "api_key_env": "TEST_OPENAI_KEY", "json_mode": True},
        "gemini": {"type": "gemini", "base_url": "http://x/v1beta", "api_key_env": "TEST_GEMINI_KEY",
                   "json_mode": True},
    },
    "tasks": {"enrichment": {
        "temperature": 0.0, "max_tokens": 100,
        "lmstudio": {"model": "gemma", "reasoning_effort": "none"},
        "openai": {"model": "gpt-x"},
        "gemini": {"model": "gemini-x", "reasoning_effort": "none"},
    }}}}

MESSAGES = [{"role": "system", "content": "be brief"}, {"role": "user", "content": "hi"},
            {"role": "assistant", "content": "{}"}, {"role": "user", "content": "again"}]


@pytest.fixture
def keys(monkeypatch):
    monkeypatch.setenv("TEST_OPENAI_KEY", "sk-test")
    monkeypatch.setenv("TEST_GEMINI_KEY", "g-test")
    monkeypatch.delenv("LLM_PROVIDER", raising=False)
    monkeypatch.delenv("LLM_BASE_URL", raising=False)
    for name in ["LLM_API_KEY", "LLM_MODEL", "LLM_PRICE_IN", "LLM_PRICE_OUT"]:
        monkeypatch.delenv(name, raising=False)


@pytest.fixture
def server():
    """records each request, answers like the real APIs"""
    seen = []

    class H(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            seen.append({"path": self.path, "headers": {k.lower(): v for k, v in self.headers.items()}, "body": body})
            if ":generateContent" in self.path:
                out = {"candidates": [{"content": {"parts": [{"text": "thinking...", "thought": True},
                                                             {"text": '{"ok": true}'}]}}],
                       "usageMetadata": {"promptTokenCount": 7, "candidatesTokenCount": 3}}
            else:
                out = {"choices": [{"message": {"content": '{"ok": true}'}, "finish_reason": "stop"}],
                       "usage": {"prompt_tokens": 7, "completion_tokens": 3}}
            data = json.dumps(out).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *a):
            pass

    srv = ThreadingHTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{srv.server_address[1]}", seen
    srv.shutdown()


def settings(provider, base):
    cfg = json.loads(json.dumps(CFG))
    cfg["llm"]["tasks"]["enrichment"]["provider"] = provider
    s = llm.llm_settings(cfg, "enrichment")
    s["base_url"] = base + ("/v1beta" if provider == "gemini" else "/v1")
    return s


def test_settings_pick_the_providers_model(keys):
    s = llm.llm_settings(CFG, "enrichment")
    assert (s["provider"], s["type"], s["model"], s["reasoning_effort"]) == ("lmstudio", "openai_compatible", "gemma", "none")
    cfg = json.loads(json.dumps(CFG))
    cfg["llm"]["provider"] = "openai"  # one word switches the task
    s = llm.llm_settings(cfg, "enrichment")
    assert (s["model"], s["api_key"], s.get("reasoning_effort")) == ("gpt-x", "sk-test", None)
    assert "sk-test" not in llm.describe(s)


def test_env_switches_every_task(keys, monkeypatch):
    monkeypatch.setenv("LLM_PROVIDER", "gemini")
    assert llm.llm_settings(CFG, "enrichment")["model"] == "gemini-x"


@pytest.mark.parametrize("change, message", [
    (lambda c: c["llm"].update(provider="claude"), "isn't in config.toml"),
    (lambda c: c["llm"]["tasks"]["enrichment"].pop("openai") and c["llm"].update(provider="openai"), "no model"),
    (lambda c: c["llm"]["providers"]["lmstudio"].update(type="other"), "type must be one of"),
])
def test_config_mistakes_are_explained(keys, change, message):
    cfg = json.loads(json.dumps(CFG))
    change(cfg)
    with pytest.raises(SystemExit, match=message):
        llm.llm_settings(cfg, "enrichment")


def test_missing_key_is_explained(monkeypatch):
    monkeypatch.delenv("TEST_OPENAI_KEY", raising=False)
    monkeypatch.delenv("LLM_PROVIDER", raising=False)
    cfg = json.loads(json.dumps(CFG))
    cfg["llm"]["provider"] = "openai"
    with pytest.raises(SystemExit, match="set TEST_OPENAI_KEY"):
        llm.llm_settings(cfg, "enrichment")


def test_lmstudio_request(keys, server):
    base, seen = server
    text, usage = llm.chat(settings("lmstudio", base), MESSAGES)
    req = seen[0]
    assert req["path"] == "/v1/chat/completions" and req["body"]["model"] == "gemma"
    assert req["body"]["max_tokens"] == 100 and req["body"]["reasoning_effort"] == "none"
    assert "response_format" not in req["body"]
    assert (text, usage) == ('{"ok": true}', {"prompt_tokens": 7, "completion_tokens": 3})


def test_openai_request(keys, server):
    base, seen = server
    text, usage = llm.chat(settings("openai", base), MESSAGES)
    req = seen[0]
    assert req["headers"]["authorization"] == "Bearer sk-test"
    assert req["body"]["max_completion_tokens"] == 100 and "max_tokens" not in req["body"]
    assert req["body"]["response_format"] == {"type": "json_object"} and "reasoning_effort" not in req["body"]
    assert req["body"]["messages"] == MESSAGES
    assert usage == {"prompt_tokens": 7, "completion_tokens": 3}


def test_gemini_request(keys, server):
    base, seen = server
    text, usage = llm.chat(settings("gemini", base), MESSAGES)
    req = seen[0]
    assert req["path"] == "/v1beta/models/gemini-x:generateContent"
    assert req["headers"]["x-goog-api-key"] == "g-test" and "key=" not in req["path"]  # key not in the url
    body = req["body"]
    assert body["systemInstruction"] == {"parts": [{"text": "be brief"}]}
    assert [c["role"] for c in body["contents"]] == ["user", "model", "user"]
    assert body["generationConfig"] == {"temperature": 0.0, "maxOutputTokens": 100,
                                        "responseMimeType": "application/json", "thinkingConfig": {"thinkingBudget": 0}}
    assert text == '{"ok": true}'  # the "thought" part is left out
    assert usage == {"prompt_tokens": 7, "completion_tokens": 3}


def fake_api(responses):
    """a server that answers each POST with the next (status, body) from the list"""
    seen = []

    class H(BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers["Content-Length"]))
            seen.append(time.time())
            status, body = responses[min(len(seen), len(responses)) - 1]
            data = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *a):
            pass

    srv = ThreadingHTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, f"http://127.0.0.1:{srv.server_address[1]}", seen


OK = (200, {"candidates": [{"content": {"parts": [{"text": "{}"}]}}], "usageMetadata": {}})


def test_rate_limit_waits_as_long_as_the_api_says(keys):
    per_minute = (429, {"error": {"message": "Generate content requests per minute limit exceeded",
                                  "details": [{"retryDelay": "0.2s"}]}})
    srv, base, seen = fake_api([per_minute, OK])
    try:
        assert llm.chat(settings("gemini", base), MESSAGES)[0] == "{}"
        assert len(seen) == 2 and seen[1] - seen[0] >= 1.0  # waited retryDelay (+1 s margin)
    finally:
        srv.shutdown()


def test_daily_limit_stops_right_away(keys):
    per_day = (429, {"error": {"message": "Quota exceeded for GenerateRequestsPerDayPerProjectPerModel-FreeTier"}})
    srv, base, seen = fake_api([per_day, OK])
    try:
        with pytest.raises(SystemExit, match="daily quota"):
            llm.chat(settings("gemini", base), MESSAGES)
        assert len(seen) == 1
    finally:
        srv.shutdown()


def test_requests_per_minute_spaces_calls_out(keys):
    srv, base, seen = fake_api([OK])
    try:
        s = settings("gemini", base)
        s["requests_per_minute"] = 120  # -> 0.5 s apart
        for _ in range(3):
            llm.chat(s, MESSAGES)
        assert seen[1] - seen[0] >= 0.45 and seen[2] - seen[1] >= 0.45
    finally:
        srv.shutdown()


# ---- any OpenAI-compatible API from the environment only (the brief: "read the base URL, model and key from
# environment settings ... so we can run unseen inputs with our own key"). uses the real config.toml


def real_cfg():
    from src.config import load_config
    return load_config()


def test_env_alone_selects_an_openai_compatible_api(keys, monkeypatch, server):
    base, seen = server
    monkeypatch.setenv("LLM_BASE_URL", base + "/v1")
    monkeypatch.setenv("LLM_API_KEY", "reviewer-key")
    monkeypatch.setenv("LLM_MODEL", "their-model")
    cfg = real_cfg()
    for task in ["schema_mapping", "enrichment"]:
        s, why = llm.llm_or_none(cfg, task)
        assert why is None and (s["provider"], s["type"], s["model"]) == ("custom", "openai_compatible", "their-model")
    assert llm.llm_settings(cfg, "embedding")["provider"] != "custom"     # embeddings keep their own provider
    text, _ = llm.chat(llm.llm_settings(cfg, "enrichment"), MESSAGES)
    assert seen[0]["path"] == "/v1/chat/completions" and seen[0]["body"]["model"] == "their-model"
    assert seen[0]["headers"]["authorization"] == "Bearer reviewer-key" and text == '{"ok": true}'
    assert "reviewer-key" not in llm.describe(llm.llm_settings(cfg, "enrichment"))


def test_env_api_without_a_model_is_explained_and_llm_provider_still_wins(keys, monkeypatch):
    monkeypatch.setenv("LLM_BASE_URL", "http://127.0.0.1:9/v1")
    with pytest.raises(SystemExit, match="set LLM_MODEL"):
        llm.llm_settings(real_cfg(), "enrichment")
    monkeypatch.setenv("LLM_PROVIDER", "lmstudio")
    assert llm.llm_settings(real_cfg(), "enrichment")["provider"] == "lmstudio"


def test_env_api_price_counts_against_the_limit(keys, monkeypatch):
    from src import cost
    monkeypatch.setenv("LLM_BASE_URL", "http://127.0.0.1:9/v1")
    monkeypatch.setenv("LLM_MODEL", "their-model")
    assert cost.price_of(llm.llm_settings(real_cfg(), "enrichment")) == (0.0, 0.0)   # unknown: not counted (warned)
    monkeypatch.setenv("LLM_PRICE_IN", "0.4")
    monkeypatch.setenv("LLM_PRICE_OUT", "1.6")
    assert cost.price_of(llm.llm_settings(real_cfg(), "enrichment")) == (0.4, 1.6)
    monkeypatch.setenv("LLM_MODEL", "gpt-4.1-mini")                                  # listed in [llm.prices]
    monkeypatch.delenv("LLM_PRICE_IN")
    assert cost.price_of(llm.llm_settings(real_cfg(), "enrichment")) == (0.40, 1.60)
