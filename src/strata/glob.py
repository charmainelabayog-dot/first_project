"""Redis-style glob matching over bytes, for ``KEYS`` and ``SCAN MATCH``.

Supports ``*``, ``?``, character classes ``[abc]``, ranges ``[a-z]``,
negation ``[^a]`` and backslash escapes. Matching is iterative with a single
backtrack point, so it runs in O(len(pattern) * len(subject)) in the worst
case rather than exponential time.
"""

from __future__ import annotations

_STAR, _QMARK, _LBRACKET, _RBRACKET, _BACKSLASH, _CARET, _DASH = b"*?[]\\^-"


def _match_one(pat: bytes, p: int, c: int) -> tuple[bool, int]:
    """Match the single pattern token at ``p`` against byte ``c``. Returns
    (matched, index after the token)."""
    t = pat[p]
    if t == _QMARK:
        return True, p + 1
    if t == _BACKSLASH and p + 1 < len(pat):
        return pat[p + 1] == c, p + 2
    if t != _LBRACKET:
        return t == c, p + 1
    q = p + 1
    negate = q < len(pat) and pat[q] == _CARET
    if negate:
        q += 1
    matched = False
    while q < len(pat) and pat[q] != _RBRACKET:
        if pat[q] == _BACKSLASH and q + 1 < len(pat):
            matched |= pat[q + 1] == c
            q += 2
        elif q + 2 < len(pat) and pat[q + 1] == _DASH and pat[q + 2] != _RBRACKET:
            lo, hi = sorted((pat[q], pat[q + 2]))
            matched |= lo <= c <= hi
            q += 3
        else:
            matched |= pat[q] == c
            q += 1
    # An unterminated class runs to the end of the pattern, as in Redis.
    return matched != negate, min(q + 1, len(pat))


def match(pattern: bytes, subject: bytes) -> bool:
    p = i = 0
    star_p = star_i = -1
    while i < len(subject):
        if p < len(pattern) and pattern[p] == _STAR:
            while p < len(pattern) and pattern[p] == _STAR:
                p += 1
            if p == len(pattern):
                return True
            star_p, star_i = p, i
            continue
        if p < len(pattern):
            ok, nxt = _match_one(pattern, p, subject[i])
            if ok:
                p, i = nxt, i + 1
                continue
        if star_p < 0:
            return False
        star_i += 1  # let the last '*' swallow one more byte and retry
        p, i = star_p, star_i
    while p < len(pattern) and pattern[p] == _STAR:
        p += 1
    return p == len(pattern)
