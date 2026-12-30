from __future__ import annotations

import hashlib
import re

_NORM_STRIP_RE = re.compile(r"[\s\-_./:,;!?\"'()\[\]{}：，。！？（）【】《》]+")
_SLUG_INVALID_RE = re.compile(r"[^a-z0-9_-]+")
_SLUG_MULTI_DASH_RE = re.compile(r"-{2,}")


def normalize_name(raw: str) -> str:
    return _NORM_STRIP_RE.sub("", raw.strip().lower())


def to_slug(raw: str) -> str:
    cleaned = _SLUG_INVALID_RE.sub("-", raw.strip().lower())
    cleaned = _SLUG_MULTI_DASH_RE.sub("-", cleaned).strip("-_")
    if cleaned and cleaned[0].isalnum():
        return cleaned[:127]
    digest = hashlib.sha1(raw.strip().encode("utf-8")).hexdigest()[:10]
    return f"ds-{digest}"
