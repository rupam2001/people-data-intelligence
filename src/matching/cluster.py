# pairs -> people.
# union-find over pairs at or above the threshold, strongest pairs first. a merge is refused when it would put two
# DIFFERENT phone numbers in one person ("cannot link") - that stops chains like A~B, B~C where A and C are
# different people. (different emails are NOT a reason: people often have a second email address.)
# a reviewer's decisions (src/review.py) come in as must-links (always one person, joined first, even with different
# phones) and cannot-links (never one person: no merge may bring the two together, directly or through a chain).
# they are applied on every run, so a fixed merge stays fixed.


class People:
    def __init__(self, records, cannot=()):
        self.parent = list(range(len(records)))
        self.phones = [{r["phone"]} if r.get("phone") else set() for r in records]
        self.members = [{i} for i in range(len(records))]
        self.never = [set() for _ in records]   # per root: records its people may never be joined with
        for i, j in cannot:
            self.never[i].add(j)
            self.never[j].add(i)

    def find(self, i):
        while self.parent[i] != i:
            self.parent[i] = self.parent[self.parent[i]]
            i = self.parent[i]
        return i

    def union(self, i, j, force=False):
        """-> True if merged, False if refused (a cannot-link, or different phones unless force) or already together"""
        a, b = self.find(i), self.find(j)
        if a == b:
            return False
        if self.never[a] & self.members[b]:
            return False
        if not force and self.phones[a] and self.phones[b] and not (self.phones[a] & self.phones[b]):
            return False
        self.parent[b] = a
        self.phones[a] |= self.phones[b]
        self.members[a] |= self.members[b]
        self.never[a] |= self.never[b]
        return True


def cluster(records, scored_pairs, threshold, must=(), cannot=()):
    """scored_pairs = [(score, i, j)], must / cannot = [(i, j)] from reviewers
    -> (cluster root per record, number of refused merges)"""
    people = People(records, cannot)
    refused = 0
    for i, j in must:
        if people.find(i) != people.find(j) and not people.union(i, j, force=True):
            refused += 1  # conflicts with a cannot-link: the "different" decision wins
    for s, i, j in sorted(scored_pairs, reverse=True):
        if s < threshold:
            break
        if people.find(i) != people.find(j) and not people.union(i, j):
            refused += 1
    return [people.find(i) for i in range(len(records))], refused
