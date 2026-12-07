# tests for embeddings: src/llm.embed (each provider, against a tiny fake server), the embedded text, pgvector format.
# no network, no model download, no db.
# run: python -m pytest tests/test_embed.py -q

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from src import llm
from src.destination import to_vector
from src.pipeline.embed import profile_text, text_hash

CFG = {"llm": {
    "provider": "gemini", "timeout_s": 5,
    "providers": {
        "local": {"type": "local"},
        "lmstudio": {"type": "openai_compatible", "base_url": "http://x/v1", "api_key": "lm-studio"},
        "openai": {"type": "openai", "base_url": "http://x/v1", "api_key_env": "TEST_OPENAI_KEY"},
        "gemini": {"type": "gemini", "base_url": "http://x/v1beta", "api_key_env": "TEST_GEMINI_KEY"},
    },
    "tasks": {"embedding": {
        "provider": "local",
        "local": {"model": "bge", "query_prefix": "Q: "},
        "lmstudio": {"model": "nomic", "document_prefix": "search_document: ", "query_prefix": "search_query: "},
        "openai": {"model": "text-embedding-3-small", "dimensions": 256},
        "gemini": {"model": "gemini-embedding-001", "dimensions": 768},
    }}}}


@pytest.fixture
def keys(monkeypatch):
    monkeypatch.setenv("TEST_OPENAI_KEY", "sk-test")
    monkeypatch.setenv("TEST_GEMINI_KEY", "g-test")
    monkeypatch.delenv("LLM_PROVIDER", raising=False)
    monkeypatch.delenv("LLM_BASE_URL", raising=False)


@pytest.fixture
def server():
    seen = []

    class H(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            seen.append({"path": self.path, "body": body})
            if "batchEmbedContents" in self.path:
                out = {"embeddings": [{"values": [3.0, 4.0]} for _ in body["requests"]]}
            else:  # openai: answers may come in any order, "index" says which input
                out = {"data": [{"index": i, "embedding": [0.0, 2.0] if i else [3.0, 4.0]}
                                for i in reversed(range(len(body["input"])))]}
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


def settings(provider, base=None):
    cfg = json.loads(json.dumps(CFG))
    cfg["llm"]["tasks"]["embedding"]["provider"] = provider
    s = llm.llm_settings(cfg, "embedding")
    if base:
        s["base_url"] = base + ("/v1beta" if provider == "gemini" else "/v1")
    return s


def test_embedding_task_has_its_own_provider(keys):
    s = llm.llm_settings(CFG, "embedding")  # [llm] provider is gemini, the task says local
    assert s["provider"] == "local" and s["model"] == "bge"


def test_local_provider_only_embeds(keys):
    with pytest.raises(SystemExit, match="only makes embeddings"):
        llm.chat(settings("local"), [{"role": "user", "content": "hi"}])


def test_local_embed_uses_query_prefix(keys, monkeypatch):
    got = []
    monkeypatch.setattr(llm, "_embed_local", lambda s, texts: got.extend(texts) or [[3.0, 4.0]] * len(texts))
    vecs = llm.embed(settings("local"), ["java"], kind="query")
    assert got == ["Q: java"] and vecs == [[0.6, 0.8]]  # unit length


def test_openai_compatible_embed(keys, server):
    base, seen = server
    vecs = llm.embed(settings("lmstudio", base), ["a", "b"])
    assert seen[0]["path"] == "/v1/embeddings"
    assert seen[0]["body"] == {"model": "nomic", "input": ["search_document: a", "search_document: b"]}
    assert vecs == [[0.6, 0.8], [0.0, 1.0]]  # put back in input order + unit length


def test_openai_embed_sends_dimensions(keys, server):
    base, seen = server
    llm.embed(settings("openai", base), ["a"])
    assert seen[0]["body"]["dimensions"] == 256


def test_gemini_embed(keys, server):
    base, seen = server
    vecs = llm.embed(settings("gemini", base), ["a", "b"], kind="query")
    assert seen[0]["path"] == "/v1beta/models/gemini-embedding-001:batchEmbedContents"
    req = seen[0]["body"]["requests"][0]
    assert req["taskType"] == "RETRIEVAL_QUERY" and req["outputDimensionality"] == 768
    assert req["content"] == {"parts": [{"text": "a"}]} and len(vecs) == 2


def test_profile_text_leaves_out_name_and_contacts():
    p = dict(name="Nikhil Bose", title="Lead Test Engineer", company="Vayu Mobility", location="Hyderabad",
             years_experience=7, seniority="lead", skills=["Java", "Selenium"],
             summary="Nikhil Bose here, mail nikhil@example.com or +91 98765 43210. Testing for 7 years.")
    text = profile_text(p)
    assert text.startswith("Lead Test Engineer at Vayu Mobility, Hyderabad. 7 years of experience. Seniority: lead. "
                           "Skills: Java, Selenium.")
    assert "Nikhil" not in text and "Bose" not in text
    assert "example.com" not in text and "98765" not in text and "<EMAIL_1>" in text


def test_profile_text_with_little_data():
    assert profile_text(dict(seniority="unknown", skills=[])) == "Professional."


def test_text_hash_changes_with_model():
    assert text_hash("local:a", "x") != text_hash("local:b", "x") and text_hash("m", "x") == text_hash("m", "x")


def test_to_vector():
    assert to_vector([0.6, 0.8, 1e-9]) == "[0.6,0.8,1e-09]"
