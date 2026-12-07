"""
contact details out of sight: masking emails / phones for callers without permission, and a log filter so they
never reach a log. used by the search API (src/api.py) and the MCP server (src/mcp_server/).

    mask_email("nikhil.bose@example.com")  -> "n***@example.com"
    mask_phone("(+91) 993 596 6488")        -> "+91******6488"
    mask_text("mail a.b@x.com, call +91 99359 66488")  -> "mail a***@x.com, call +91******6488"
"""

import logging
import re

from src.enrich.redact import EMAIL_RE, redact


def mask_email(e):
    if not e or "@" not in e:
        return e
    user, domain = e.split("@", 1)
    return f"{user[:1]}***@{domain}"


def mask_phone(p):
    """+919935966488 / (+91) 993 596 6488 -> +91******6488 (country code + last 4 digits)"""
    digits = re.sub(r"\D", "", p or "")
    if len(digits) <= 6:
        return p
    plus = "+" if "+" in p else ""
    return f"{plus}{digits[:2]}{'*' * (len(digits) - 6)}{digits[-4:]}"


def mask_text(t):
    """emails / phones inside free text -> masked"""
    if not t:
        return t
    text, found = redact(t)
    for token, original in found.items():
        text = text.replace(token, mask_email(original) if EMAIL_RE.fullmatch(original) else mask_phone(original))
    return text


class RedactLogs(logging.Filter):
    """no emails / phones in the server's logs (they could be in a query string)"""
    def filter(self, record):
        record.msg = mask_text(str(record.msg))
        if record.args:
            record.args = tuple(mask_text(a) if isinstance(a, str) else a for a in record.args)
        return True
