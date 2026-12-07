# talks to the LLM for one task in config.toml - LM Studio, OpenAI or Gemini, see src/llm.py
# - every answer is cached in postgres llm_cache: same model + prompt version + prompt -> no new call
#   (use_cache=False: always call the model, and don't save the answer)
# - an answer that isn't valid JSON is retried once, with the error, then LLMError
# - a lost database connection (postgres restarted) reconnects and repeats the cache lookup / save, so an answer
#   that was already paid for is never lost and never asked again (src/db.py retry_db)
# - every call (and every cache hit) is counted and logged: src/cost.py -> metadata table llm_calls. the spending
#   limit is checked in chat() before each call

import hashlib
import time

from src import cost
from src.db import retry_db
from src.llm import chat, llm_settings, parse_json


class LLMError(Exception):
    pass


class LLMClient:
    def __init__(self, cfg, conn, task, prompt_version, use_cache=True, settings=None):
        """use_cache: True = read + save, False = neither, "write" = always call the model but save the answer
        (for measuring the real cost of a run while filling the cache)"""
        self.settings = settings or llm_settings(cfg, task)
        self.conn = conn
        self.url = cfg.get("metadata", {}).get("url")
        self.task = task
        self.prompt_version = prompt_version
        self.use_cache = use_cache
        self.model = self.settings["model"]
        self.provider = self.settings["provider"]
        self.calls = self.cached = self.tokens_in = self.tokens_out = 0
        self.cost = 0.0
        cost.set_context(prompt_version=prompt_version)

    def _key(self, messages):
        text = "\n".join(m["role"] + ":" + m["content"] for m in messages)
        return hashlib.sha256(f"{self.model}|{self.prompt_version}|{text}".encode()).hexdigest()

    def ask_json(self, messages):
        """-> parsed JSON object. cached answers are reused"""
        key = self._key(messages)
        row = None
        if self.use_cache is True:
            row = self._db(lambda c: c.execute("SELECT response, tokens_in, tokens_out FROM llm_cache WHERE key=%s",
                                               (key,)).fetchone())
        if row:
            self.cached += 1
            cost.record_cached(self.settings, *(row[1:3] if len(row) >= 3 else (0, 0)))
            self._flush()
            return parse_json(row[0])

        for attempt in (1, 2):
            start = time.time()
            spent = cost.METER.spent
            try:
                text, usage = chat(self.settings, messages)
            finally:
                self._flush()
            self.cost += cost.METER.spent - spent
            self.calls += 1
            self.tokens_in += usage.get("prompt_tokens", 0)
            self.tokens_out += usage.get("completion_tokens", 0)
            try:
                answer = parse_json(text)
            except ValueError as e:  # json.JSONDecodeError is a ValueError too
                if attempt == 2:
                    raise LLMError(f"no valid JSON after a retry: {e}") from e
                messages = messages + [{"role": "assistant", "content": text},
                                       {"role": "user", "content": f"That was not valid JSON ({e}). "
                                                                   "Reply with the JSON object only."}]
                continue
            if not self.use_cache:
                return answer
            row = (key, self.task, self.model, self.prompt_version, text, usage.get("prompt_tokens"),
                   usage.get("completion_tokens"), round(time.time() - start, 2), self.provider)
            self._db(lambda c: (c.execute(
                "INSERT INTO llm_cache (key, task, model, prompt_version, response, tokens_in, tokens_out, seconds, "
                "provider) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (key) DO NOTHING", row), c.commit()))
            return answer

    def _flush(self):
        """ledger rows -> llm_calls. no database (e.g. the gate without one): they stay in memory"""
        if self.conn is None and not self.url:
            return
        try:
            self._db(cost.flush)
        except Exception as e:  # noqa: BLE001 - the ledger must never stop a run that already paid for its answers
            print(f"   (llm_calls ledger not written: {type(e).__name__}: {str(e)[:120]})")

    def _db(self, op):
        """op(conn) on the cache db, surviving a lost connection (op is safe to repeat: a select, or an insert that
        skips keys already there)"""
        result, self.conn = retry_db(self.url, self.conn, op, what="llm cache")
        return result
