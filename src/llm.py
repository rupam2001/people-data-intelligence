"""
one way to call an LLM, whatever the provider. everything is set in config.toml:

    [llm]
    provider = "lmstudio"                 # used by every task that doesn't pick its own

    [llm.providers.<name>]                # how to reach a provider
    type = "openai_compatible" | "openai" | "gemini"
    base_url = "..."
    api_key_env = "OPENAI_API_KEY"        # the key is read from this env var (or .env) - never put keys in config
    json_mode = true                      # ask the API for JSON output (openai / gemini support it)

    [llm.tasks.<task>]                    # settings for one job (schema_mapping, enrichment, ...)
    provider = "lmstudio"                 # optional, else [llm] provider
    temperature = 0.0
    max_tokens = 4000
    [llm.tasks.<task>.<provider name>]    # the model (and model specific settings) for each provider
    model = "..."

switching a task to another provider = change one word (provider). env LLM_PROVIDER switches every task.

any OpenAI-compatible API without touching config.toml (the "custom" provider):
    LLM_BASE_URL=https://api.openai.com/v1  LLM_API_KEY=sk-...  LLM_MODEL=gpt-4.1-mini  python run.py --input <folder>
LLM_BASE_URL set (and no LLM_PROVIDER) -> every chat task (column mapping, enrichment) uses it. embeddings keep
their own provider. optional: LLM_PRICE_IN / LLM_PRICE_OUT (USD per 1M tokens) so the spending limit can count.

types:
    openai_compatible   LM Studio, ollama, vLLM ... (POST {base_url}/chat/completions)
    openai              the OpenAI API (same format, plus max_completion_tokens / json mode)
    gemini              the Google Gemini API (POST {base_url}/models/{model}:generateContent)

    chat(settings, messages) -> (text, {"prompt_tokens": n, "completion_tokens": n})
    messages = [{"role": "system" | "user" | "assistant", "content": "..."}]
"""

import json
import os
import re
import time
import urllib.error
import urllib.request

try:
    from dotenv import load_dotenv
    load_dotenv()  # API keys can live in .env
except ImportError:
    pass

TYPES = ["openai_compatible", "openai", "gemini", "local"]  # local = sentence-transformers, embeddings only


# ------------------------------------------------------------------ settings

def llm_settings(cfg, task):
    """[llm] + [llm.providers.<p>] + [llm.tasks.<task>] + [llm.tasks.<task>.<p>] + env"""
    llm = cfg["llm"]
    providers = llm.get("providers", {})
    task_cfg = llm.get("tasks", {}).get(task, {})
    name = provider_name(llm, task)
    if name not in providers:
        raise SystemExit(f"LLM provider '{name}' isn't in config.toml - add [llm.providers.{name}] "
                         f"(have: {', '.join(providers) or 'none'})")

    s = {k: v for k, v in llm.items() if not isinstance(v, dict)}  # timeout_s etc.
    s.update(providers[name])
    s.update({k: v for k, v in task_cfg.items() if not isinstance(v, dict)})
    s.update(task_cfg.get(name, {}))  # the model for this provider
    s["provider"], s["task"] = name, task
    if s.get("type") not in TYPES:
        raise SystemExit(f"[llm.providers.{name}] type must be one of {TYPES}")
    for key in ("base_url", "model", "api_key"):  # base_url_env / model_env / api_key_env: read from the env
        env = s.get(f"{key}_env")
        if env and os.getenv(env):
            s[key] = os.environ[env]
    if not s.get("model"):
        raise SystemExit(f"no model for task '{task}' with provider '{name}' - "
                         + (f"set {s['model_env']}" if s.get("model_env") else
                            f"add [llm.tasks.{task}.{name}] model = ..."))
    if s.get("base_url_env") and not s.get("base_url"):
        raise SystemExit(f"provider '{name}' needs a base url: set {s['base_url_env']}")
    if s.get("api_key_env") and not s.get("api_key") and not s.get("api_key_optional"):
        raise SystemExit(f"provider '{name}' needs an API key: set {s['api_key_env']} in your environment or .env")

    s["price"] = llm.get("prices", {}).get(s["model"])  # USD per 1M tokens {in, out} - src/cost.py
    if not s["price"] and s.get("price_in_env") and os.getenv(s["price_in_env"]):
        s["price"] = {"in": float(os.environ[s["price_in_env"]]), "out": float(os.getenv(s["price_out_env"], "0"))}
    if name == ENV_PROVIDER and not s["price"] and name not in _warned:
        _warned.add(name)
        print(f"   (no price for model {s['model']}: its spending isn't counted against the limit. "
              f"set {s.get('price_in_env')} / {s.get('price_out_env')} in USD per 1M tokens to count it)")
    return s


NO_LLM_ENV = "PDI_NO_LLM"
ENV_PROVIDER = "custom"   # [llm.providers.custom]: base url, key and model all come from the environment
_warned = set()


def provider_name(llm, task):
    """env LLM_PROVIDER > env LLM_BASE_URL (-> the custom provider, chat tasks only) > the task's own provider >
    [llm] provider"""
    if os.getenv("LLM_PROVIDER"):
        return os.getenv("LLM_PROVIDER")
    if os.getenv("LLM_BASE_URL") and task != "embedding" and ENV_PROVIDER in llm.get("providers", {}):
        return ENV_PROVIDER
    return llm.get("tasks", {}).get(task, {}).get("provider") or llm.get("provider", "lmstudio")


def llm_off():
    return os.getenv(NO_LLM_ENV, "").strip().lower() in ("1", "true", "yes", "on")


def llm_or_none(cfg, task):
    """-> (settings, None) or (None, why there's no LLM). never raises: callers fall back to rules.

    no LLM when: PDI_NO_LLM=1 (python run.py --no-llm), [llm] provider = "none", or the provider needs a key
    that isn't set. in that last case another provider whose key IS set is used instead (a reviewer with only
    OPENAI_API_KEY gets openai, not a dead end)"""
    if llm_off():
        return None, f"LLM turned off ({NO_LLM_ENV})"
    llm = cfg.get("llm") or {}
    if not llm:
        return None, "no [llm] section in the config"
    if provider_name(llm, task) == "none":
        return None, "LLM turned off ([llm] provider = \"none\")"
    try:
        return llm_settings(cfg, task), None
    except SystemExit as e:
        first_error = str(e)
    for name, prov in llm.get("providers", {}).items():
        has_model = name in llm.get("tasks", {}).get(task, {})
        if prov.get("api_key_env") and os.getenv(prov["api_key_env"]) and has_model and prov.get("type") != "local":
            os.environ["LLM_PROVIDER"] = name   # the rest of this run (and the steps it starts) use it too
            try:
                s = llm_settings(cfg, task)
                print(f"   ({first_error} -> using {name} instead: {prov['api_key_env']} is set)")
                return s, None
            except SystemExit:
                os.environ.pop("LLM_PROVIDER", None)
    return None, first_error


def describe(s):
    """for log lines - never includes the key"""
    return f"{s['provider']} ({s['type']}) model={s['model']}"


# ------------------------------------------------------------------ embeddings

_local_models = {}  # model name -> loaded sentence-transformers model (loading takes a few seconds)


def embed(s, texts, kind="document"):
    """-> list of unit-length vectors (lists of floats), one per text. s = llm_settings(cfg, "embedding").
    kind "document" (what gets stored) or "query" (a search) - some models want a different prefix for each"""
    if not texts:
        return []
    prefix = s.get(f"{kind}_prefix", "")
    texts = [prefix + t for t in texts]
    if s["type"] == "local":
        vectors = _embed_local(s, texts)
    elif s["type"] == "gemini":
        vectors = _embed_gemini(s, texts, kind)
    else:
        body = {"model": s["model"], "input": texts}
        if s.get("dimensions") and s["type"] == "openai":
            body["dimensions"] = s["dimensions"]
        resp = _post(s, s["base_url"].rstrip("/") + "/embeddings", body, {"Authorization": f"Bearer {s.get('api_key', '')}"})
        vectors = [d["embedding"] for d in sorted(resp["data"], key=lambda d: d["index"])]
    return [_unit(v) for v in vectors]


def _embed_local(s, texts):
    if s["model"] not in _local_models:
        try:
            from sentence_transformers import SentenceTransformer
        except ImportError:
            raise SystemExit("provider type 'local' needs sentence-transformers: pip install sentence-transformers")
        _local_models[s["model"]] = SentenceTransformer(s["model"])
    return _local_models[s["model"]].encode(texts, batch_size=len(texts), normalize_embeddings=True).tolist()


def _embed_gemini(s, texts, kind):
    task = "RETRIEVAL_QUERY" if kind == "query" else "RETRIEVAL_DOCUMENT"
    reqs = [{"model": f"models/{s['model']}", "content": {"parts": [{"text": t}]}, "taskType": task,
             **({"outputDimensionality": s["dimensions"]} if s.get("dimensions") else {})} for t in texts]
    resp = _post(s, f"{s['base_url'].rstrip('/')}/models/{s['model']}:batchEmbedContents", {"requests": reqs},
                 {"x-goog-api-key": s.get("api_key", "")})
    return [e["values"] for e in resp["embeddings"]]


def _unit(v):
    """scale to length 1, so cosine similarity = dot product (and models / providers compare the same way)"""
    n = sum(x * x for x in v) ** 0.5 or 1.0
    return [float(x) / n for x in v]


# ------------------------------------------------------------------ http

_last_call = {}  # provider -> time of the last request, for requests_per_minute
MAX_WAIT_S = 120


def _throttle(s):
    """[llm.providers.x] requests_per_minute = 15 -> at least 4 s between requests (free tiers)"""
    rpm = s.get("requests_per_minute")
    if not rpm:
        return
    wait = _last_call.get(s["provider"], 0) + 60 / rpm - time.time()
    if wait > 0:
        time.sleep(wait)
        from src import cost
        cost.waited(wait)
    _last_call[s["provider"]] = time.time()


def _retry_after(e, body):
    """seconds the API asks us to wait: Retry-After header (openai) or retryDelay in the body (gemini)"""
    if e.headers.get("Retry-After", "").replace(".", "").isdigit():
        return float(e.headers["Retry-After"])
    m = re.search(r'"retryDelay":\s*"([\d.]+)s"', body)
    return float(m.group(1)) if m else None


def _post(s, url, body, headers):
    """POST json. rate limits (429): wait as long as the API says and retry. server errors: retry a few times"""
    req = urllib.request.Request(url, data=json.dumps(body).encode(), headers={"Content-Type": "application/json",
                                                                              **headers})
    for attempt in range(5):
        _throttle(s)
        try:
            with urllib.request.urlopen(req, timeout=s.get("timeout_s", 120)) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            text = e.read().decode(errors="replace")
            detail = text[:300]
            if e.code == 429 and re.search(r"PerDay|per day|daily", text, re.I):
                raise SystemExit(f"{s['provider']}: daily quota used up - try again tomorrow, use another key / a paid "
                                 f"plan, or switch provider. ({detail[:200]})")
            if e.code in (429, 500, 502, 503) and attempt < 4:
                wait = min(_retry_after(e, text) or 2 * (attempt + 1), MAX_WAIT_S)
                print(f"   {s['provider']}: {e.code} {'rate limit' if e.code == 429 else 'server error'}, "
                      f"waiting {wait:.0f}s and trying again", flush=True)
                time.sleep(wait + 1)
                continue
            raise SystemExit(f"{s['provider']} error {e.code}: {detail}")
        except (urllib.error.URLError, TimeoutError) as e:
            hint = (" is LM Studio running with the local server started? (Developer tab -> Start Server)"
                    if s["type"] == "openai_compatible" else "")
            raise SystemExit(f"can't reach {s['provider']} at {s['base_url']} ({e}).{hint}")


def _empty_answer(s, reason):
    raise SystemExit(f"{s['provider']}: empty answer ({reason}). a thinking model may have used all "
                     f"max_tokens={s.get('max_tokens')} - set reasoning_effort = \"none\" for this task or raise max_tokens")


# ------------------------------------------------------------------ providers

def _chat_openai(s, messages):
    """openai_compatible (LM Studio, ollama) and the OpenAI API"""
    body = {"model": s["model"], "messages": messages, "temperature": s.get("temperature", 0)}
    if s["type"] == "openai":
        body["max_completion_tokens"] = s.get("max_tokens", 2000)  # openai's newer name for max_tokens
    else:
        body["max_tokens"] = s.get("max_tokens", 2000)
    if s.get("reasoning_effort"):  # thinking models only. "none" = answer directly
        body["reasoning_effort"] = s["reasoning_effort"]
    if s.get("json_mode"):
        body["response_format"] = {"type": "json_object"}
    resp = _post(s, s["base_url"].rstrip("/") + "/chat/completions", body,
                 {"Authorization": f"Bearer {s.get('api_key', '')}"})
    choice = resp["choices"][0]
    text = choice["message"].get("content") or ""
    if not text.strip():
        _empty_answer(s, choice.get("finish_reason"))
    u = resp.get("usage", {})
    return text, {"prompt_tokens": u.get("prompt_tokens", 0), "completion_tokens": u.get("completion_tokens", 0)}


def _chat_gemini(s, messages):
    system = "\n\n".join(m["content"] for m in messages if m["role"] == "system")
    contents = [{"role": "model" if m["role"] == "assistant" else "user", "parts": [{"text": m["content"]}]}
                for m in messages if m["role"] != "system"]
    gen = {"temperature": s.get("temperature", 0), "maxOutputTokens": s.get("max_tokens", 2000)}
    if s.get("json_mode"):
        gen["responseMimeType"] = "application/json"
    if s.get("reasoning_effort") == "none":
        gen["thinkingConfig"] = {"thinkingBudget": 0}  # gemini 2.5 flash "thinks" by default
    body = {"contents": contents, "generationConfig": gen}
    if system:
        body["systemInstruction"] = {"parts": [{"text": system}]}
    # key in a header, not in the url (urls end up in logs)
    resp = _post(s, f"{s['base_url'].rstrip('/')}/models/{s['model']}:generateContent", body,
                 {"x-goog-api-key": s.get("api_key", "")})
    if resp.get("promptFeedback", {}).get("blockReason"):
        raise SystemExit(f"gemini blocked the prompt: {resp['promptFeedback']['blockReason']}")
    cand = (resp.get("candidates") or [{}])[0]
    parts = cand.get("content", {}).get("parts", [])
    text = "".join(p.get("text", "") for p in parts if not p.get("thought"))
    if not text.strip():
        _empty_answer(s, cand.get("finishReason"))
    u = resp.get("usageMetadata", {})
    return text, {"prompt_tokens": u.get("promptTokenCount", 0), "completion_tokens": u.get("candidatesTokenCount", 0)}


def chat(s, messages):
    """-> (answer text, usage). s = llm_settings(cfg, task). every call is checked against the spending limit
    first and counted after (src/cost.py)"""
    from src import cost
    if s["type"] == "local":
        raise SystemExit(f"provider '{s['provider']}' (type local) only makes embeddings - pick another provider for '{s['task']}'")
    cost.check(s, messages)                      # BudgetExceeded if the worst case wouldn't fit
    start = time.time()
    text, usage = (_chat_gemini if s["type"] == "gemini" else _chat_openai)(s, messages)
    cost.record(s, usage, time.time() - start)
    return text, usage


def list_models(s):
    """model ids the provider offers (for health checks). raises on errors"""
    if s["type"] == "gemini":
        req = urllib.request.Request(s["base_url"].rstrip("/") + "/models?pageSize=1000",
                                     headers={"x-goog-api-key": s.get("api_key", "")})
        with urllib.request.urlopen(req, timeout=5) as r:
            return [m["name"].removeprefix("models/") for m in json.load(r).get("models", [])]
    req = urllib.request.Request(s["base_url"].rstrip("/") + "/models",
                                 headers={"Authorization": f"Bearer {s.get('api_key', '')}"})
    with urllib.request.urlopen(req, timeout=5) as r:
        return [m["id"] for m in json.load(r).get("data", [])]


def parse_json(text):
    """models like to wrap json in ```json fences or add chatter around it"""
    text = re.sub(r"```(json)?", "", text)
    start, end = text.find("{"), text.rfind("}")
    if start == -1 or end == -1:
        raise ValueError("no json object in reply")
    return json.loads(text[start:end + 1])


# ------------------------------------------------------------------ command line

def main():
    """python -m src.llm show | models <task> | ping <task>"""
    import argparse
    from src.config import load_config
    ap = argparse.ArgumentParser(description="check the LLM settings from config.toml")
    ap.add_argument("cmd", choices=["show", "models", "ping"])
    ap.add_argument("task", nargs="?", default="enrichment")
    ap.add_argument("--config")
    args = ap.parse_args()
    cfg = load_config(args.config)
    if args.cmd == "show":
        for task in cfg["llm"].get("tasks", {}):
            try:
                print(f"  {task:<18} {describe(llm_settings(cfg, task))}")
            except SystemExit as e:
                print(f"  {task:<18} ! {e}")
        return
    s = llm_settings(cfg, args.task)
    print(describe(s))
    if args.cmd == "models" and s["type"] == "local":
        print("local models are any sentence-transformers model name (huggingface), downloaded on first use")
    elif args.cmd == "models":
        models = list_models(s)
        print(f"{len(models)} models, '{s['model']}' {'is' if s['model'] in models else 'is NOT'} one of them")
        for m in models:
            print("  " + m)
    elif args.task == "embedding":
        start = time.time()
        vecs = embed(s, ["Senior Java engineer in Bengaluru", "Data scientist, Python"])
        sim = sum(a * b for a, b in zip(*vecs))
        print(f"2 vectors of {len(vecs[0])} dims, similarity {sim:.2f}   ({time.time() - start:.1f}s)")
    else:
        start = time.time()
        text, usage = chat(s, [{"role": "system", "content": "Answer with JSON only."},
                               {"role": "user", "content": 'Reply with {"ok": true}'}])
        print(f"answer: {text.strip()[:200]}   ({time.time() - start:.1f}s, {usage})")


if __name__ == "__main__":
    main()
