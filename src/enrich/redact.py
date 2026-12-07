# strip emails / phones before text goes into a prompt -> replace with <EMAIL_1>, <PHONE_1>
# (prompt injection detection comes in part 2)

import re

EMAIL_RE = re.compile(r"[\w.+-]+@[\w-]+(?:\.[\w-]+)+")
# indian style numbers: +91 86274 41578, (+91) 738 394 5181, 08627-441578, 8627441578 ...
PHONE_RE = re.compile(r"(?:\(?\+\d{1,3}\)?[\s-]?)?\(?\d[\d\s-]{7,14}\d")


def is_phone(s):
    return 10 <= len(re.sub(r"\D", "", s)) <= 13


def find_emails(text):
    return EMAIL_RE.findall(text or "")


def find_phones(text):
    return [m.strip() for m in PHONE_RE.findall(text or "") if is_phone(m)]


def redact(text):
    """returns (redacted text, {token: original})"""
    found = {}

    def swap(kind, original):
        for tok, orig in found.items():
            if orig == original:
                return tok
        tok = f"<{kind}_{sum(1 for t in found if t.startswith('<' + kind)) + 1}>"
        found[tok] = original
        return tok

    text = EMAIL_RE.sub(lambda m: swap("EMAIL", m.group()), text or "")
    text = PHONE_RE.sub(lambda m: swap("PHONE", m.group()) if is_phone(m.group()) else m.group(), text)
    return text, found


def unredact(text, found):
    for tok, orig in found.items():
        text = text.replace(tok, orig)
    return text
