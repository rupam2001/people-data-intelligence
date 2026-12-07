"""
what the LLM costs, and a hard limit on it. every chat() call (src/llm.py) goes through here:

    check(s, messages)        BEFORE the call: the worst case (this prompt + max_tokens of answer) must still fit
                              under the spending limit, else BudgetExceeded. so a run can never go over the limit
    record(s, usage, secs)    AFTER the call: the real cost (tokens x price) is added and the call is logged
    record_cached(...)        an answer from llm_cache: costs nothing, logged with what it would have cost (saved)
    flush(conn)               logged calls -> metadata table llm_calls (the ledger)

the limit: LLM_BUDGET_USD (env) or [llm] budget_usd (config.toml) or --budget on run.py / enrich; none = no limit.
it is per command (one process): python run.py ... is one budget for the whole pipeline. BudgetExceeded is a
SystemExit, so enrich does what it does when the LLM stops: the remaining records are read by the text rules.

prices: [llm.prices] in config.toml, USD per 1M tokens {in, out}. local servers (openai_compatible) cost 0. a paid
model (openai / gemini) with no price is refused while a limit is set: a limit that can't count isn't a limit.

    python -m src.cost                  # spend by day / task / model, from the ledger
    python -m src.cost --dataset dataset_07_mixed_content
"""

import os
import time

BUDGET_ENV = "LLM_BUDGET_USD"
CHARS_PER_TOKEN = 3.5  # a conservative guess for the check before a call (english text is ~4)


class BudgetExceeded(SystemExit):
    """the next call could take spending over the limit"""


class Meter:
    """what this process spent on the LLM. one per process: every step of python run.py shares it"""

    def __init__(self):
        self.reset()

    def reset(self):
        self.spent = self.saved = 0.0
        self.calls = self.cached = self.tokens_in = self.tokens_out = 0
        self.seconds = self.waited = 0.0  # time in API calls / time waiting for a free-tier rate limit
        self.pending = []                 # ledger rows not written yet
        self.context = {}                 # dataset / source provider / records of the calls being made

    def snapshot(self):
        return {k: getattr(self, k) for k in ("spent", "saved", "calls", "cached", "tokens_in", "tokens_out",
                                               "seconds", "waited")}


METER = Meter()


def set_context(**kw):
    """who the next calls are for (dataset, source_provider, records, prompt_version) - goes into the ledger"""
    METER.context.update(kw)


def budget(s=None):
    raw = os.getenv(BUDGET_ENV, "").strip()
    if raw:
        return float(raw)
    v = (s or {}).get("budget_usd")
    return None if v in (None, "") else float(v)


def price_of(s):
    """(USD per 1M tokens in, out) or None if unknown"""
    p = s.get("price")
    if p:
        return float(p.get("in", 0)), float(p.get("out", 0))
    if s.get("type") == "openai_compatible":
        return 0.0, 0.0  # your own server
    return None


def cost(s, tokens_in, tokens_out):
    p = price_of(s) or (0.0, 0.0)
    return (tokens_in * p[0] + tokens_out * p[1]) / 1_000_000


def check(s, messages):
    """raise BudgetExceeded if the worst case of this call doesn't fit under the limit"""
    limit = budget(s)
    if limit is None:
        return
    if price_of(s) is None:
        raise BudgetExceeded(f"spending limit set (${limit}) but no price for {s['provider']} model {s['model']} - "
                             f"add it to [llm.prices] in config.toml")
    est_in = sum(len(m["content"]) for m in messages) / CHARS_PER_TOKEN
    worst = cost(s, est_in, s.get("max_tokens", 2000))
    if METER.spent + worst > limit:
        raise BudgetExceeded(f"spending limit reached: ${METER.spent:.4f} spent of ${limit:.4f}, the next call could "
                             f"cost up to ${worst:.4f} ({BUDGET_ENV} / [llm] budget_usd / --budget)")


def _row(s, tokens_in, tokens_out, usd, seconds, cached, saved=0.0):
    c = METER.context
    return dict(task=s.get("task"), provider=s.get("provider"), model=s.get("model"),
                prompt_version=c.get("prompt_version"), dataset=c.get("dataset"),
                source_provider=c.get("source_provider"), records=c.get("records"), tokens_in=tokens_in,
                tokens_out=tokens_out, cost_usd=round(usd, 8), saved_usd=round(saved, 8), seconds=round(seconds, 2),
                cached=cached)


def record(s, usage, seconds):
    tin, tout = usage.get("prompt_tokens", 0), usage.get("completion_tokens", 0)
    usd = cost(s, tin, tout)
    METER.spent += usd
    METER.calls += 1
    METER.tokens_in += tin
    METER.tokens_out += tout
    METER.seconds += seconds
    METER.pending.append(_row(s, tin, tout, usd, seconds, False))
    return usd


def record_cached(s, tokens_in, tokens_out):
    saved = cost(s, tokens_in or 0, tokens_out or 0)
    METER.cached += 1
    METER.saved += saved
    METER.pending.append(_row(s, tokens_in or 0, tokens_out or 0, 0.0, 0.0, True, saved))


def waited(seconds):
    METER.waited += seconds


COLS = ["task", "provider", "model", "prompt_version", "dataset", "source_provider", "records", "tokens_in",
        "tokens_out", "cost_usd", "saved_usd", "seconds", "cached"]


def flush(conn):
    """logged calls -> llm_calls. safe to call often; a failure keeps the rows for the next try"""
    if not METER.pending or conn is None:
        return 0
    rows = METER.pending[:]
    sql = f"INSERT INTO llm_calls ({', '.join(COLS)}) VALUES ({', '.join(['%s'] * len(COLS))})"
    for r in rows:
        conn.execute(sql, tuple(r[c] for c in COLS))
    conn.commit()
    del METER.pending[:len(rows)]
    return len(rows)


# ------------------------------------------------------------------ report

def report(conn, dataset=None, days=None):
    where, params = [], []
    if dataset:
        where.append("dataset = %s")
        params.append(dataset)
    if days:
        where.append("at > now() - %s * interval '1 day'")
        params.append(days)
    w = ("WHERE " + " AND ".join(where)) if where else ""
    rows = conn.execute(f"""
        SELECT at::date, task, provider || ':' || model, count(*) FILTER (WHERE NOT cached),
               count(*) FILTER (WHERE cached), coalesce(sum(records) FILTER (WHERE NOT cached), 0),
               sum(tokens_in) FILTER (WHERE NOT cached), sum(tokens_out) FILTER (WHERE NOT cached),
               sum(cost_usd), sum(saved_usd)
        FROM llm_calls {w} GROUP BY 1, 2, 3 ORDER BY 1 DESC, 2, 3""", params).fetchall()
    conn.commit()
    return rows


def main(argv=None):
    import argparse

    from src.config import load_config, use_local
    from src.db import ensure_schema, get_conn
    ap = argparse.ArgumentParser(description="LLM spend from the ledger (llm_calls)")
    ap.add_argument("--dataset")
    ap.add_argument("--days", type=int)
    ap.add_argument("--local", action="store_true")
    ap.add_argument("--config")
    a = ap.parse_args(argv)
    use_local(a.local)
    cfg = load_config(a.config)
    conn = get_conn(cfg)
    ensure_schema(conn)
    rows = report(conn, a.dataset, a.days)
    if not rows:
        print("no LLM calls logged yet")
        return 0
    print(f"{'day':<11} {'task':<15} {'model':<28} {'calls':>6} {'cached':>7} {'records':>8} {'tokens in':>10} "
          f"{'out':>8} {'cost $':>9} {'saved $':>9}")
    total = [0.0, 0.0]
    for day, task, model, calls, cached, recs, tin, tout, usd, saved in rows:
        total[0] += float(usd or 0)
        total[1] += float(saved or 0)
        print(f"{day!s:<11} {task or '-':<15} {model:<28} {calls:>6} {cached:>7} {recs:>8} {tin or 0:>10} "
              f"{tout or 0:>8} {float(usd or 0):>9.4f} {float(saved or 0):>9.4f}")
    print(f"total: ${total[0]:.4f} spent, ${total[1]:.4f} saved by the cache")
    return 0


if __name__ == "__main__":
    import sys
    sys.exit(main())
