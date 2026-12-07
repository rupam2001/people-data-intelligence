"""
who is calling the MCP server, and what they may do.

callers are named in config.toml with their scopes; each caller's token is read from the env (never a file):

    [mcp.callers.agent]            token: env MCP_TOKEN_AGENT
    scopes = ["people:read"]
    [mcp.callers.reviewer]         token: env MCP_TOKEN_REVIEWER
    scopes = ["people:read", "contact:read", "corrections:review"]

scopes
    people:read           search people, read a person with the source of every fact, freshness, datasets
    contact:read          see emails and phone numbers (without it they are masked: n***@example.com, +91******6488)
    corrections:propose   propose a correction (it stays pending until a reviewer approves it)
    corrections:review    approve / reject corrections (never your own)

the caller's token comes from
    stdio   PDI_MCP_TOKEN in the server process's env (set by whoever starts the server = the client)
    http    the Authorization: Bearer <token> header of each request
a missing or unknown token is refused. tokens are compared in constant time and never logged.
"""

import hmac
import os

SCOPES = ["people:read", "contact:read", "corrections:propose", "corrections:review"]
TOKEN_ENV = "PDI_MCP_TOKEN"


class AuthError(Exception):
    pass


class Caller:
    def __init__(self, name, scopes):
        self.name, self.scopes = name, frozenset(scopes)

    def can(self, scope):
        return scope in self.scopes

    def need(self, scope):
        if scope not in self.scopes:
            raise AuthError(f"caller '{self.name}' doesn't have the {scope} scope")

    def __repr__(self):
        return f"Caller({self.name}, {sorted(self.scopes)})"


def token_env(name):
    return "MCP_TOKEN_" + "".join(ch if ch.isalnum() else "_" for ch in name).upper()


def load_callers(cfg, env=None):
    """-> {token: Caller} for every configured caller whose token env var is set"""
    env = os.environ if env is None else env
    out = {}
    for name, c in cfg.get("mcp", {}).get("callers", {}).items():
        bad = [s for s in c.get("scopes", []) if s not in SCOPES]
        if bad:
            raise SystemExit(f"[mcp.callers.{name}] unknown scope(s) {bad} - known: {', '.join(SCOPES)}")
        token = env.get(c.get("token_env") or token_env(name), "").strip()
        if token:
            if len(token) < 16:
                raise SystemExit(f"the token of mcp caller '{name}' is too short (16+ characters)")
            out[token] = Caller(name, c.get("scopes", []))
    return out


def identify(callers, token):
    """token -> Caller. constant-time comparison against every known token"""
    found = None
    for known, caller in callers.items():
        if token and hmac.compare_digest(known.encode(), token.encode()):
            found = caller
    if not found:
        raise AuthError("unknown or missing token" if token else
                        f"no token: set {TOKEN_ENV} (stdio) or send Authorization: Bearer <token> (http)")
    return found


def bearer(headers):
    """Authorization: Bearer <token> -> token (or None)"""
    value = (headers or {}).get("authorization") or (headers or {}).get("Authorization") or ""
    scheme, _, token = value.partition(" ")
    return token.strip() if scheme.lower() == "bearer" else None
