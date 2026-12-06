"""Bounded queries over the published Canon trigger index."""

from __future__ import annotations

import re
from collections.abc import Iterator, Sequence
from functools import cache
from typing import Annotated

from pydantic import BaseModel, ConfigDict, StringConstraints, ValidationError
from workbay_protocol.canon_pin import CanonPin

from .canon_loader import TRIGGER_INDEX_PATH, CanonLoadError, Tier, load_query_sources

DEFAULT_LIMIT = 25
MAX_LIMIT = 100
_TIER_ORDER = {"B": 0, "S": 1, "J": 2}
_TOKEN = re.compile(r"[^\W_]+")
_VERIFICATION = re.compile(r"^## Verification[ \t]*\r?\n(.*?)(?=^#{1,2}[ \t]|\Z)", re.MULTILINE | re.DOTALL)
_Slug = Annotated[str, StringConstraints(pattern=r"^[a-z0-9]+(?:-[a-z0-9]+)*$")]


class TriggerEntry(BaseModel):
    model_config = ConfigDict(strict=True, frozen=True)

    id: str
    tier: Tier
    phase: Annotated[str, StringConstraints(pattern=r"^[a-z]+$")]
    lexicon: _Slug
    family: str
    routes: list[str]
    cards: list[_Slug]
    principles: list[int]
    trigger: str
    answers: str


def _entries(raw: bytes, expected_ids: set[str]) -> dict[str, TriggerEntry]:
    entries: dict[str, TriggerEntry] = {}
    for number, line in enumerate(raw.splitlines(), start=1):
        try:
            entry = TriggerEntry.model_validate_json(line)
        except ValidationError as exc:
            raise CanonLoadError(
                "trigger_index_invalid", f"Invalid trigger index record on line {number}", path=TRIGGER_INDEX_PATH
            ) from exc
        if entry.id in entries:
            raise CanonLoadError("trigger_index_invalid", f"Duplicate ID on line {number}", path=TRIGGER_INDEX_PATH)
        entries[entry.id] = entry
    if entries.keys() != expected_ids:
        raise CanonLoadError(
            "trigger_index_invalid", "Trigger index IDs differ from the manifest", path=TRIGGER_INDEX_PATH
        )
    return entries


def _tokens(text: str) -> set[str]:
    return set(_TOKEN.findall(text.casefold()))


def _page(total: int, limit: int) -> dict:
    return {"total": total, "limit": limit, "truncated": total > limit}


class CanonQuery:
    def __init__(self, pin: CanonPin) -> None:
        self._sources = load_query_sources(pin)
        active_ids = self._sources.rule_ids()
        self._entries = _entries(self._sources.trigger_index(), active_ids)
        self._withdrawn = self._sources.withdrawn_rules(active_ids)

    def _matching(self, route: str | None, tier: Tier | None) -> Iterator[TriggerEntry]:
        route_id = "_".join(route.casefold().split()) if route is not None else None
        return (
            entry
            for entry in self._entries.values()
            if (route_id is None or route_id in entry.routes) and (tier is None or entry.tier == tier)
        )

    def _entry_page(self, entries: Sequence[TriggerEntry], limit: int, *, route: str | None) -> dict:
        page = _page(len(entries), limit)
        page["results"] = [entry.model_dump(mode="json") for entry in entries[:limit]]
        if not entries and route is not None and next(self._matching(route, None), None) is None:
            page["unknown_route"] = True
        return page

    def list_routes(self, *, tier: Tier | None, limit: int) -> dict:
        routes = sorted({route for entry in self._matching(None, tier) for route in entry.routes})
        return {**_page(len(routes), limit), "routes": routes[:limit]}

    def route(self, name: str, *, tier: Tier | None, limit: int) -> dict:
        entries = sorted(self._matching(name, tier), key=lambda entry: (_TIER_ORDER[entry.tier], entry.id))
        return self._entry_page(entries, limit, route=name)

    def search(self, query: str, *, route: str | None, tier: Tier | None, limit: int) -> dict:
        normalized = query.strip().casefold()
        terms = _tokens(normalized)
        hits = []
        for entry in self._matching(route, tier):
            fields = (entry.id, entry.trigger, entry.answers, entry.family, entry.lexicon, *entry.routes)
            coverage = len(terms & _tokens(" ".join(fields)))
            if coverage:
                hits.append((entry.id.casefold() != normalized, _TIER_ORDER[entry.tier], -coverage, entry.id))
        hits.sort()
        return self._entry_page([self._entries[rule_id] for _, _, _, rule_id in hits], limit, route=route)

    def _verification(self, slug: str) -> dict:
        raw = self._sources.reasoning_card(slug)
        relative = f"reasoning/{slug}.md"
        try:
            text = raw.decode("utf-8")
        except UnicodeError as exc:
            raise CanonLoadError("reasoning_card_invalid", "Reasoning card is not UTF-8", path=relative) from exc
        section = _VERIFICATION.search(text)
        if section is None or not (excerpt := section[1].strip()):
            raise CanonLoadError("reasoning_card_invalid", "Reasoning card has no Verification excerpt", path=relative)
        return {"slug": slug, "source_locator": f"{relative}#verification", "verification": excerpt}

    def retrieve(self, rule_ids: Sequence[str], *, with_cards: bool) -> dict:
        lexicon_rows = cache(self._sources.lexicon_rows)
        verification = cache(self._verification)
        results = []
        for rule_id in map(str.upper, rule_ids):
            entry = self._entries.get(rule_id)
            if entry is None:
                if rule_id in self._withdrawn:
                    results.append({"id": rule_id, "status": "withdrawn", "superseded_by": self._withdrawn[rule_id]})
                else:
                    results.append({"id": rule_id, "status": "not_found"})
                continue

            relative = f"lexicons/{entry.lexicon}.md"
            row = lexicon_rows(entry.lexicon).get(rule_id)
            if row is None or row[1:] != (entry.tier, entry.phase):
                raise CanonLoadError(
                    "trigger_index_invalid", f"Lexicon row differs from the trigger index for {rule_id}", path=relative
                )
            result = entry.model_dump(mode="json")
            result.update(status="active", row=row[0].decode("utf-8"), source_locator=f"{relative}#{rule_id.lower()}")
            if with_cards:
                result["card_verifications"] = [verification(slug) for slug in sorted(entry.cards)]
            results.append(result)
        return {"results": results}
