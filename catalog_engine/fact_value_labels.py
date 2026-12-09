"""Code -> Chinese labels for coded facts, served from the catalog tables built by
`scripts/build_fact_value_label_catalog.py`.

The fact engine keeps every row's `facts` exactly as read (the chain contract compares them verbatim) and adds a
sibling `fact_labels`:

    "facts":       {"order.complete_type": 1, "order.area": 1, "order.channel": 9}
    "fact_labels": {"order.complete_type": {"text": "司机正常结束订单", "source_id": "kb.upstream_source_constants"},
                    "order.area":          {"text": "北京市", "source_id": "catalog.city_pricing_opening_catalog"}}

A fact whose code has no admitted label gets no entry (the consumer shows the raw code), never a guess.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from typing import Any

LABEL_TABLE = "fact_value_label_catalog"
BINDING_TABLE = "fact_value_label_binding"
_INT_RE = re.compile(r"^-?\d+$")


def code_key(value: Any) -> str | None:
    """Canonical string form of a raw fact value, or None when the value is not a code."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        return str(int(value)) if value.is_integer() else None
    if isinstance(value, str):
        s = value.strip()
        if not s or len(s) > 64:
            return None
        return s
    return None


class FactValueLabels:
    """Index over the two label tables plus the catalog dictionaries they bind to."""

    def __init__(
        self,
        label_rows: Iterable[Mapping[str, Any]] | None = None,
        binding_rows: Iterable[Mapping[str, Any]] | None = None,
        dict_tables: Mapping[str, Iterable[Mapping[str, Any]]] | None = None,
    ) -> None:
        self._labels: dict[str, dict[str, dict[str, str]]] = {}
        for r in label_rows or []:
            if str(r.get("status") or "ACTIVE") != "ACTIVE":
                continue
            key, code, text = r.get("fact_key"), r.get("code"), r.get("label_text")
            if not (isinstance(key, str) and isinstance(code, str) and isinstance(text, str) and text):
                continue
            self._labels.setdefault(key, {})[code] = {"text": text, "source_id": str(r.get("source_id") or "")}

        self._bound: dict[str, dict[str, dict[str, str]]] = {}
        tables = dict(dict_tables or {})
        for b in binding_rows or []:
            if str(b.get("status") or "ACTIVE") != "ACTIVE":
                continue
            key = b.get("fact_key")
            rows = tables.get(str(b.get("dict_table") or ""))
            if not isinstance(key, str) or rows is None:
                continue
            ccol, lcol = str(b.get("code_column") or ""), str(b.get("label_column") or "")
            src = str(b.get("source_id") or "")
            m: dict[str, dict[str, str]] = {}
            for row in rows:
                ck = code_key(row.get(ccol))
                txt = row.get(lcol)
                if ck is not None and isinstance(txt, str) and txt:
                    m[ck] = {"text": txt, "source_id": src}
            self._bound[key] = m

    def __len__(self) -> int:
        return sum(len(v) for v in self._labels.values()) + sum(len(v) for v in self._bound.values())

    def keys(self) -> set[str]:
        return set(self._labels) | set(self._bound)

    def label(self, fact_key: str, value: Any) -> dict[str, str] | None:
        ck = code_key(value)
        if ck is None:
            return None
        hit = (self._labels.get(fact_key) or {}).get(ck) or (self._bound.get(fact_key) or {}).get(ck)
        return dict(hit) if hit else None

    def labels_for(self, facts: Mapping[str, Any] | None) -> dict[str, dict[str, str]]:
        out: dict[str, dict[str, str]] = {}
        if not isinstance(facts, Mapping):
            return out
        for k, v in facts.items():
            hit = self.label(str(k), v)
            if hit is not None:
                out[str(k)] = hit
        return out

    def annotate_section(self, section: dict[str, Any]) -> dict[str, Any]:
        """Add `fact_labels` next to `facts` on every row of a fact-fabric section (in place; returns it)."""
        if not self._labels and not self._bound:
            return section
        for row in section.get("rows") or []:
            if isinstance(row, dict) and isinstance(row.get("facts"), Mapping):
                lab = self.labels_for(row["facts"])
                if lab:
                    row["fact_labels"] = lab
        return section


def from_table_docs(docs: Mapping[str, Mapping[str, Any]]) -> FactValueLabels:
    """Build from loaded table documents keyed by table name (missing tables -> empty index)."""

    def rows(name: str) -> list[Mapping[str, Any]]:
        d = docs.get(name) or {}
        return list(d.get("rows") or [])

    binding_rows = rows(BINDING_TABLE)
    dict_names = {str(b.get("dict_table")) for b in binding_rows if b.get("dict_table")}
    return FactValueLabels(rows(LABEL_TABLE), binding_rows, {n: rows(n) for n in dict_names})
