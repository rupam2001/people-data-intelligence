# candidate pairs, so we don't compare every record with every other one.
# two records become a candidate pair if they share at least one "block key":
#   email, phone, name_key ("ravi kapoor"), first initial + last name ("r kapoor" - catches initials,
#   typos in the first name, nicknames that weren't expanded), first name + company (catches last-name typos)

from collections import defaultdict
from itertools import combinations

MAX_BLOCK = 50  # a key shared by more records than this is too common to be useful (e.g. a shared office phone)


def block_keys(r):
    keys = []
    if r.get("email"):
        keys.append("email:" + r["email"])
    if r.get("phone"):
        keys.append("phone:" + r["phone"])
    name = r.get("name_key")
    if name:
        keys.append("name:" + name)
        words = name.split()
        if len(words) > 1:
            keys.append(f"initial_last:{words[0][0]} {words[-1]}")
            if r.get("company"):
                keys.append(f"first_company:{words[0]}|{r['company'].lower()}")
    return keys


def candidate_pairs(records):
    """records = list of normalized rows -> set of (i, j) index pairs, i < j"""
    blocks = defaultdict(list)
    for i, r in enumerate(records):
        for k in block_keys(r):
            blocks[k].append(i)
    pairs = set()
    for members in blocks.values():
        if 1 < len(members) <= MAX_BLOCK:
            pairs.update(combinations(members, 2))
    return pairs
