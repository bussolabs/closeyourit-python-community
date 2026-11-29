"""Privacy-first recursive scrubbing for event payloads."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from urllib.parse import unquote_plus

from closeyourit.models import CIRCULAR, FilterParameter, JsonValue

FILTERED = "[FILTERED]"

_DENYLIST = (
    "pass",
    "secret",
    "token",
    "bearer",
    "apikey",
    "authorization",
    "cookie",
    "csrf",
    "session",
    "pin",
    "credit",
    "card",
    "cvv",
    "pan",
    "iban",
    "email",
    "phone",
    "telephone",
    "mobile",
    "dob",
    "birth",
    "ssn",
    "passport",
)
_SENSITIVE_HEADERS = frozenset(
    {
        "authorization",
        "proxyauthorization",
        "cookie",
        "setcookie",
        "xapikey",
        "xauthtoken",
        "xforwardedfor",
        "xrealip",
        "trueclientip",
        "forwarded",
    }
)
_URL_KEYS = frozenset({"url", "uri", "href", "location", "referer", "referrer"})
# HTTP authentication schemes that separate the type from the value with a space. The rule is
# contractual and shared across SDKs: the value becomes `[FILTERED]`, the scheme stays visible
# when it is not already covered by a sensitive key (CYPY-15).
_AUTH_SCHEMES = "bearer|basic|digest|token|apikey"
# A sensitive key's value can start with the scheme: without consuming it here, `[^\s&#]+`
# stops at `Bearer` and leaves the credential that follows it in the message.
# The key starts only where a run of key characters starts: a match from inside the run is always
# also found from its first character, so the result is the same, but a long run without `=` or `:`
# is tried once instead of once per character, which made the cost quadratic (CYPY-18).
_ASSIGNMENT = re.compile(
    rf"(?<![\w.\-])([\w.\-]+)\s*[=:]\s*(?:(?:{_AUTH_SCHEMES})[ \t]+)?([^\s&#]+)",
    re.IGNORECASE,
)
# Scheme quoted without a sensitive key in front. The space is `[ \t]` and not `\s`: in a multiline
# message the scheme must not hook the first word of the next line.
_SCHEME_CREDENTIAL = re.compile(
    rf"\b({_AUTH_SCHEMES})([ \t]+)([^\s&#]+)",
    re.IGNORECASE,
)
# After a scheme everything is redacted, except what is recognizable as a sentence word: only
# lowercase letters and either short or present in this list. The rule is fail-closed because the
# shape of the value does not tell a credential from a word — `supersecretpass` and
# `authentication` are both lowercase and of similar length — and letting a secret through costs
# more than redacting one extra word. Left out are the long words that recur in error messages.
_PROSE_AFTER_SCHEME = frozenset(
    {
        "algorithm",
        "authentication",
        "authorization",
        "challenge",
        "credential",
        "credentials",
        "expected",
        "mismatch",
        "provided",
        "required",
        "supported",
        "unsupported",
    }
)
_TRAILING_PUNCTUATION = ".,;:!?)]}'\""
_MIN_OPAQUE_LENGTH = 8

# Structured data quoted in the message (a request body copied into an error): `"password": …`,
# the backend's form 3 (CYPY-24). Only the key is recognized here; the value is read by
# `_quoted_value_end`, because it can be a nested block or a list that a regex cannot close. The
# backslashes before the closing quote are the same data quoted inside another text
# (`{\"password\":…}`): the opening quote must have as many, checked after the match. The
# backend's leading `(\\*)` would re-read a run of backslashes from every position in it, which is
# quadratic on a message made of backslashes. The name may contain Unicode escapes. Inside a
# candidate the only quotes are its own two, and the closing one is followed by `:`, so no key
# starts inside another candidate: one pass of `finditer` finds the same keys as the backend.
# ASCII `\w` and `\s`, as in the backend's Ruby regex: a name with other letters is not a key.
_QUOTED_KEY = re.compile(r'"((?:[\w.\-]|\\+u[0-9a-fA-F]{4})+)(\\*)"(\s*:\s*)', re.ASCII)
_UNICODE_ESCAPES = re.compile(r"(?:\\+u[0-9a-fA-F]{4})+")
_UNICODE_ESCAPE = re.compile(r"u([0-9a-fA-F]{4})")
# How far the reading of a quoted value goes, in characters (64 KiB in bytes on the backend): past
# it the value is considered open and redacted to the end of the text, which keeps the cost linear.
_QUOTED_VALUE_SCAN_MAX = 64 * 1024
# What the reading of a value stops on: a run of backslashes, a quote, a bracket of block or list.
_QUOTED_VALUE_TOKEN = re.compile(r'\\+|["{}\[\]]')
_BLOCK_DEPTH = {"{": 1, "[": 1, "}": -1, "]": -1}


def _is_prose(value: str) -> bool:
    """Recognizes the sentence word that follows the scheme, trailing punctuation excluded."""
    word = value.strip(_TRAILING_PUNCTUATION)
    if not word.isalpha() or not word.islower():
        return False
    return len(word) < _MIN_OPAQUE_LENGTH or word in _PROSE_AFTER_SCHEME


def _normalize(value: object) -> str:
    return re.sub(r"[^a-z0-9]", "", str(value).casefold())


def _quoted_key_name(raw: str) -> str:
    """The key name as whoever decodes the data reads it.

    A run of Unicode escapes is decoded as UTF-16, so a character outside the basic plane is a pair
    of escapes; a malformed escape becomes a replacement character, never an error.
    """

    def decode(escapes: re.Match[str]) -> str:
        units = b"".join(
            int(unit, 16).to_bytes(2, "big") for unit in _UNICODE_ESCAPE.findall(escapes.group(0))
        )
        return units.decode("utf-16-be", errors="replace")

    return _UNICODE_ESCAPES.sub(decode, raw)


def _quoted_value_end(text: str, start: int, level: int) -> int | None:
    """End of the quoted value at ``start``, or ``None`` when no text, block or list starts there.

    A value that does not close within `_QUOTED_VALUE_SCAN_MAX` characters — the text was cut
    before the scrub, or it is too long — ends at the end of the text: the value is never sent
    half-way. The quotes of this level have ``level`` backslashes in front (0 in plain data, 1 when
    quoted inside a text, 3 one level below): at each level every backslash doubles and one is
    added, so a delimiter has ``level`` backslashes plus a multiple of that doubling in front.
    """
    quote = "\\" * level + '"'
    in_string = text.startswith(quote, start)
    if not in_string and _BLOCK_DEPTH.get(text[start : start + 1]) != 1:
        return None
    scan_from = start + len(quote) if in_string else start
    period = 2 * (level + 1)
    depth = 0
    run_end = run_length = 0
    for token in _QUOTED_VALUE_TOKEN.finditer(text, scan_from, scan_from + _QUOTED_VALUE_SCAN_MAX):
        char = token.group(0)
        if char[0] == "\\":
            run_end, run_length = token.end(), len(char)
            continue
        if char == '"':
            backslashes = run_length if run_end == token.start() else 0
            if backslashes % period == level:
                in_string = not in_string
                if not in_string and depth == 0:
                    return token.end()
        elif not in_string:
            # Outside strings the first character read of a block is its opening bracket.
            depth += _BLOCK_DEPTH[char]
            if depth == 0:
                return token.end()
    return len(text)


@dataclass(frozen=True, slots=True)
class Scrubber:
    """Copy and sanitize values before they reach a queue, hook, or transport."""

    filter_parameters: tuple[FilterParameter, ...] = ()

    def is_sensitive_key(self, key: object) -> bool:
        normalized = _normalize(key)
        if any(token in normalized for token in _DENYLIST):
            return True

        return any(
            parameter.search(str(key)) is not None
            if isinstance(parameter, re.Pattern)
            else _normalize(parameter) in normalized
            for parameter in self.filter_parameters
        )

    def scrub(self, value: object) -> JsonValue:
        return self._scrub(value, seen=set())

    def scrub_message(self, message: str) -> str:
        """Redact credentials and sensitive data quoted in a free-form message.

        Two forms, both shared with the other SDKs: a pair with a sensitive key becomes
        `key=[FILTERED]` — authentication scheme included — and a scheme appearing on its own
        becomes `Bearer [FILTERED]`, so the diagnosis stays readable without the value.

        After a scheme everything that is not a known sentence word is redacted: the shape of the
        value does not tell a lowercase credential from a common word, and when in doubt it redacts.

        Structured data quoted in the message (`"password": "…"`, also escaped inside another
        text) runs first, as on the backend: see `_scrub_quoted_values`.
        """
        cleaned = self._scrub_quoted_values(message.replace("\x00", ""))

        def replace_assignment(match: re.Match[str]) -> str:
            key = match.group(1)
            return f"{key}={FILTERED}" if self.is_sensitive_key(key) else match.group(0)

        def replace_scheme(match: re.Match[str]) -> str:
            scheme, spacing, credential = match.groups()
            if _is_prose(credential):
                return match.group(0)
            return f"{scheme}{spacing}{FILTERED}"

        return _SCHEME_CREDENTIAL.sub(replace_scheme, _ASSIGNMENT.sub(replace_assignment, cleaned))

    def _scrub_quoted_values(self, text: str) -> str:
        """Under a sensitive quoted key the value becomes one `"[FILTERED]"` at its quote level.

        The value can be a text, a nested block or a list; numbers, booleans, null and anything
        not starting with a quote, `{` or `[` stay as they are. A value still open after 65,536
        characters, or never closed, is redacted to the end of the text. Under a benign key the
        reading resumes right after the key, so the secrets inside its block fall one by one. The
        key is sensitive by the shared denylist and by the application's `filter_parameters`,
        checked on the name with its Unicode escapes decoded.
        """
        if '"' not in text:
            return text
        parts: list[str] = []
        position = 0
        # A message repeats the same keys: each name is decoded and checked once.
        verdicts: dict[str, bool] = {}
        for match in _QUOTED_KEY.finditer(text):
            level = len(match.group(2))
            opening = match.start() - level
            if opening < position or not text.startswith("\\" * level, opening):
                continue
            raw_name = match.group(1)
            sensitive = verdicts.get(raw_name)
            if sensitive is None:
                sensitive = verdicts[raw_name] = self.is_sensitive_key(_quoted_key_name(raw_name))
            if not sensitive:
                continue
            value_end = _quoted_value_end(text, match.end(), level)
            if value_end is None:
                continue
            quote = "\\" * level + '"'
            parts.extend((text[position : match.end()], quote, FILTERED, quote))
            position = value_end
            if position == len(text):
                break
        parts.append(text[position:])
        return "".join(parts)

    def scrub_query_string(self, query: str) -> str:
        pairs: list[str] = []
        for pair in query.replace("\x00", "").split("&"):
            key, separator, _value = pair.partition("=")
            if self.is_sensitive_key(unquote_plus(key)):
                pairs.append(f"{key}={FILTERED}")
            else:
                pairs.append(pair if separator else key)
        return "&".join(pairs)

    def strip_url_query(self, url: str) -> str:
        return url.replace("\x00", "").split("?", 1)[0].split("#", 1)[0]

    def scrub_headers(self, headers: Mapping[object, object]) -> dict[str, JsonValue]:
        result: dict[str, JsonValue] = {}
        for name, value in headers.items():
            key = str(name).replace("\x00", "")
            result[key] = (
                FILTERED
                if _normalize(key) in _SENSITIVE_HEADERS or self.is_sensitive_key(key)
                else self._scrub(value, seen=set())
            )
        return result

    def _scrub(self, value: object, *, seen: set[int]) -> JsonValue:
        if value is None or isinstance(value, bool | int | float):
            return value
        if isinstance(value, str):
            return value.replace("\x00", "")
        if isinstance(value, bytes):
            return value.decode("utf-8", errors="replace").replace("\x00", "")

        if isinstance(value, Mapping):
            identity = id(value)
            if identity in seen:
                return CIRCULAR
            seen.add(identity)
            try:
                result: dict[str, JsonValue] = {}
                for raw_key, item in value.items():
                    key = str(raw_key).replace("\x00", "")
                    normalized = _normalize(key)
                    if self.is_sensitive_key(key):
                        result[key] = FILTERED
                    elif normalized in _URL_KEYS and isinstance(item, str):
                        result[key] = self.strip_url_query(item)
                    elif normalized == "querystring" and isinstance(item, str):
                        result[key] = self.scrub_query_string(item)
                    elif normalized == "headers" and isinstance(item, Mapping):
                        result[key] = self.scrub_headers(item)
                    else:
                        result[key] = self._scrub(item, seen=seen)
                return result
            finally:
                seen.remove(identity)

        if isinstance(value, Sequence):
            identity = id(value)
            if identity in seen:
                return CIRCULAR
            seen.add(identity)
            try:
                return [self._scrub(item, seen=seen) for item in value]
            finally:
                seen.remove(identity)

        return f"<{type(value).__name__}>"
