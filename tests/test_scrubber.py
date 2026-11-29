from __future__ import annotations

import random
import re
import time

import pytest

from closeyourit import scrubber as scrubber_module
from closeyourit.budget import ELLIPSIS, MAX_TEXT_CHARS, cap_text
from closeyourit.scrubber import FILTERED, Scrubber


@pytest.mark.parametrize(
    "key",
    [
        "password",
        "client_secret",
        "access_token",
        "bearer_token",
        "api_key",
        "authorization",
        "set-cookie",
        "session_id",
        "pin_code",
        "credit_card",
        "cvv",
        "card_pan",
        "iban",
        "user_email",
        "phone_number",
        "telephone",
        "mobile_number",
        "date_of_birth",
        "ssn",
        "passport_number",
    ],
)
def test_scrubber_redacts_every_canonical_sensitive_key(key: str) -> None:
    assert Scrubber().scrub({key: "private"}) == {key: FILTERED}


def test_scrubber_handles_zero_one_and_many_nested_items_without_mutating_input() -> None:
    original = {
        "empty": [],
        "single": [{"token": "one"}],
        "many": [{"name": "safe"}, {"card_number": "4242"}],
    }

    result = Scrubber().scrub(original)

    assert result == {
        "empty": [],
        "single": [{"token": FILTERED}],
        "many": [{"name": "safe"}, {"card_number": FILTERED}],
    }
    assert original["single"] == [{"token": "one"}]


def test_scrubber_applies_custom_string_and_regex_filters() -> None:
    scrubber = Scrubber(filter_parameters=("customer_reference", re.compile(r"^private_")))

    assert scrubber.scrub(
        {"customer-reference": "one", "private_note": "two", "public_note": "three"}
    ) == {
        "customer-reference": FILTERED,
        "private_note": FILTERED,
        "public_note": "three",
    }


def test_scrubber_sanitizes_complete_request_context() -> None:
    request = {
        "url": "https://example.com/orders?token=abc&view=full",
        "query_string": "token=abc&view=full&email=a%40b.com",
        "headers": {
            "accept": "application/json",
            "authorization": "Bearer abc",
            "X-Forwarded-For": "203.0.113.8",
        },
        "data": {"items": [{"card_number": "4242", "quantity": 1}]},
    }

    result = Scrubber().scrub(request)

    assert result == {
        "url": "https://example.com/orders",
        "query_string": f"token={FILTERED}&view=full&email={FILTERED}",
        "headers": {
            "accept": "application/json",
            "authorization": FILTERED,
            "X-Forwarded-For": FILTERED,
        },
        "data": {"items": [{"card_number": FILTERED, "quantity": 1}]},
    }


def test_scrubber_strips_queries_from_nested_url_keys() -> None:
    assert Scrubber().scrub(
        {"data": {"href": "https://example.com/path?email=a@b.com", "label": "safe"}}
    ) == {"data": {"href": "https://example.com/path", "label": "safe"}}


def test_scrubber_redacts_sensitive_assignments_in_messages() -> None:
    scrubber = Scrubber()

    assert scrubber.scrub_message("login password=hunter2 token: abc") == (
        f"login password={FILTERED} token={FILTERED}"
    )
    assert scrubber.scrub_message("password reset requested") == "password reset requested"


def test_scrubber_removes_null_bytes_recursively() -> None:
    assert Scrubber().scrub({"message": "bad\x00text", "items": ["a\x00b"]}) == {
        "message": "badtext",
        "items": ["ab"],
    }


def test_scrubber_handles_circular_structures_without_recursing_forever() -> None:
    value: dict[str, object] = {"id": 1}
    value["self"] = value

    assert Scrubber().scrub(value) == {"id": 1, "self": "[Circular]"}


def test_scrubber_normalizes_bytes_and_unknown_values() -> None:
    scrubber = Scrubber()

    assert scrubber.scrub(b"before\x00after") == "beforeafter"
    assert scrubber.scrub(object()) == "<object>"


def test_scrubber_handles_circular_sequences_without_recursing_forever() -> None:
    circular: list[object] = []
    circular.append(circular)

    assert Scrubber().scrub(circular) == ["[Circular]"]


# CYPY-15 — an access header quoted inside a free-form message. The assignment filter
# stopped at the first space: it hid the scheme (`Bearer`) and let the credential that
# follows it through. The cases below use placeholders, never real credentials.
EXAMPLE_CREDENTIAL = "EXAMPLE_NOT_A_CREDENTIAL"


def test_scrubber_redacts_the_credential_that_follows_an_auth_scheme() -> None:
    """An access header quoted in an error does not transmit the value after Bearer."""
    scrubber = Scrubber()

    assert scrubber.scrub_message(f"Authorization: Bearer {EXAMPLE_CREDENTIAL}") == (
        f"Authorization={FILTERED}"
    )


def test_scrubber_keeps_the_diagnostic_text_around_a_redacted_header() -> None:
    """The non-sensitive surroundings stay readable: the credential is lost, not the diagnosis."""
    result = Scrubber().scrub_message(
        f"401 while calling /orders with Authorization: Bearer {EXAMPLE_CREDENTIAL}"
    )

    assert EXAMPLE_CREDENTIAL not in result
    assert result.startswith("401 while calling /orders with")


@pytest.mark.parametrize(
    "message",
    [
        "Authorization: Bearer {credential}",
        "authorization:bearer {credential}",
        "AUTHORIZATION:   BEARER   {credential}",
        "Authorization: Basic {credential}",
        "Proxy-Authorization: Digest {credential}",
        "X-Api-Key: Token {credential}",
    ],
)
def test_scrubber_redacts_auth_schemes_regardless_of_case_and_spacing(message: str) -> None:
    """Uppercase, multiple spaces, missing space and an alternative scheme open no loophole."""
    result = Scrubber().scrub_message(message.format(credential=EXAMPLE_CREDENTIAL))

    assert EXAMPLE_CREDENTIAL not in result
    assert result.endswith(FILTERED)


def test_scrubber_redacts_an_auth_scheme_carried_by_a_non_sensitive_key() -> None:
    """The scheme stays readable for diagnosis, the credential does not."""
    assert Scrubber().scrub_message(f"retry with Bearer {EXAMPLE_CREDENTIAL} then stop") == (
        f"retry with Bearer {FILTERED} then stop"
    )


@pytest.mark.parametrize(
    "credential",
    ["dXNlcjpwYXNz", "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.c2ln", "abcdefghijklmnopqrstuvwx"],
)
def test_scrubber_recognizes_opaque_credential_shapes(credential: str) -> None:
    """Base64, JWT and long opaque tokens count as credentials even without a key."""
    assert Scrubber().scrub_message(f"header was Bearer {credential}") == (
        f"header was Bearer {FILTERED}"
    )


@pytest.mark.parametrize(
    "message",
    [
        "the bearer of bad news arrived",
        "Basic authentication failed",
        "Token expected but missing",
        "Digest algorithm unsupported",
    ],
)
def test_scrubber_leaves_ordinary_prose_untouched(message: str) -> None:
    """A common word after the scheme is prose, not a credential: it must not be redacted."""
    assert Scrubber().scrub_message(message) == message


def test_scrubber_redacts_auth_schemes_line_by_line_in_multiline_messages() -> None:
    """Across lines the redaction does not cross the line nor erase the diagnostic text."""
    message = (
        f"Authorization: Bearer {EXAMPLE_CREDENTIAL}\n"
        "GET /orders returned 401\n"
        "missing Bearer\ntoken in the retry"
    )

    assert Scrubber().scrub_message(message) == (
        f"Authorization={FILTERED}\nGET /orders returned 401\nmissing Bearer\ntoken in the retry"
    )


def test_scrubber_does_not_amplify_a_redacted_message() -> None:
    """The redacted text does not inflate the diagnostic payload compared to the original."""
    message = f"Authorization: Bearer {'a1' * 64}"

    assert len(Scrubber().scrub_message(message)) < len(message)


def test_scrubber_keeps_structured_headers_redacted_by_key() -> None:
    """The structured header stays protected by key: the new rule does not weaken it."""
    assert Scrubber().scrub({"headers": {"Authorization": f"Bearer {EXAMPLE_CREDENTIAL}"}}) == {
        "headers": {"Authorization": FILTERED}
    }


@pytest.mark.parametrize("credential", ["supersecretpass", "mysecretvalue", "chiavesegretissima"])
def test_scrubber_redacts_lowercase_credentials_after_a_scheme(credential: str) -> None:
    """An all-lowercase credential looks no different from a word: it is redacted anyway."""
    assert Scrubber().scrub_message(f"header was Bearer {credential}") == (
        f"header was Bearer {FILTERED}"
    )
    assert Scrubber().scrub_message(f"Token {credential} rejected") == (
        f"Token {FILTERED} rejected"
    )


def test_scrubber_leaves_prose_untouched_when_it_carries_final_punctuation() -> None:
    """Trailing punctuation must not turn a sentence word into a credential."""
    assert Scrubber().scrub_message("Basic authentication.") == "Basic authentication."


# CYPY-18 — the assignment rule tried a key from every character of a run without `=` or `:`, so a
# long code, hash or base64 block cost quadratic time while the application waited. The rule now
# starts a key only where a run of key characters starts. Below, the rule as it was is the oracle.
_LEGACY_ASSIGNMENT = re.compile(
    rf"([\w.\-]+)\s*[=:]\s*(?:(?:{scrubber_module._AUTH_SCHEMES})[ \t]+)?([^\s&#]+)",
    re.IGNORECASE,
)
_CUSTOM_FILTERS = ("customer.reference", "x-tenant-key", re.compile(r"^private[._-]"))
_PIECES = (
    *"aZ09.-=:",
    " ",
    "\t",
    "\n",
    "&",
    "#",
    "Bearer",
    "basic",
    "TOKEN",
    "apikey",
    "digest",
    "password",
    "api-key",
    "my.secret",
    "customer.reference",
    "x-tenant-key",
    "private.note",
    "private-id",
    "public",
    "caffè",
    EXAMPLE_CREDENTIAL,
)


def _legacy_scrub_message(scrubber: Scrubber, message: str, monkeypatch: pytest.MonkeyPatch) -> str:
    with monkeypatch.context() as patch:
        patch.setattr(scrubber_module, "_ASSIGNMENT", _LEGACY_ASSIGNMENT)
        return scrubber.scrub_message(message)


@pytest.mark.parametrize("filters", [(), _CUSTOM_FILTERS], ids=["default", "custom"])
def test_scrub_message_matches_the_legacy_rule_on_random_messages(
    filters: tuple[str | re.Pattern[str], ...], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Same output as before, character for character, on thousands of mixed messages."""
    scrubber = Scrubber(filter_parameters=filters)
    generator = random.Random(18)

    for _ in range(4_000):
        message = "".join(generator.choices(_PIECES, k=generator.randint(0, 40)))
        assert scrubber.scrub_message(message) == _legacy_scrub_message(
            scrubber, message, monkeypatch
        ), message


@pytest.mark.parametrize(
    ("message", "expected"),
    [
        ("customer.reference=4242 ok", f"customer.reference={FILTERED} ok"),
        ("x-tenant-key: abc-123 ok", f"x-tenant-key={FILTERED} ok"),
        ("X-Tenant-Key=Bearer abc ok", f"X-Tenant-Key={FILTERED} ok"),
        ("private.note=hidden&view=1", f"private.note={FILTERED}&view=1"),
        ("note.private_x=kept", "note.private_x=kept"),
        ("id-x-tenant-key=abc", f"id-x-tenant-key={FILTERED}"),
        ("..x-tenant-key=abc", f"..x-tenant-key={FILTERED}"),
        ("public.value=kept", "public.value=kept"),
    ],
)
def test_scrub_message_redacts_custom_keys_with_dots_and_hyphens(
    message: str, expected: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keys declared by the application, with `.` and `-`, stay hidden exactly as before."""
    scrubber = Scrubber(filter_parameters=_CUSTOM_FILTERS)

    assert scrubber.scrub_message(message) == expected
    assert _legacy_scrub_message(scrubber, message, monkeypatch) == expected


@pytest.mark.parametrize("length", [10_000, 100_000, 500_000, MAX_TEXT_CHARS])
@pytest.mark.parametrize(
    "unit",
    ["a", "7", "a1B2", "a.b-c", "x.", "-9", "abc.....-"],
    ids=["letters", "digits", "alnum", "dotted", "dots", "hyphens", "mixed"],
)
def test_scrub_message_runs_without_spaces_in_linear_time(length: int, unit: str) -> None:
    """A run without separators up to the text cap is scrubbed well within half a second."""
    run = (unit * (length // len(unit) + 1))[:length]
    scrubber = Scrubber(filter_parameters=_CUSTOM_FILTERS)

    started = time.perf_counter()
    result = scrubber.scrub_message(f"password={EXAMPLE_CREDENTIAL} {run}")
    elapsed = time.perf_counter() - started

    assert result == f"password={FILTERED} {run}"
    assert elapsed < 0.5


# CYPY-24 — structured data copied into a message (`{"password":"…"}`) left the application in
# clear: the assignment rule stops at the quote after the key. The quoted reading is the backend's
# form 3, and the cases below are the backend's own examples with the backend's expected output.
def _escape_unicode(text: str, *, backslashes: int = 1, upcase: bool = False) -> str:
    """Write each character as a Unicode escape, so nothing in the source can be decoded."""
    escapes = (f"{ord(char):04X}" if upcase else f"{ord(char):04x}" for char in text)
    return "".join("\\" * backslashes + "u" + hex_code for hex_code in escapes)


_LONE_SURROGATE_KEY = _escape_unicode("x").replace("0078", "d800")
_ESCAPED_TOKEN_KEY = "to" + _escape_unicode("k") + "en"
_DOUBLE_ESCAPED_PASSWORD_KEY = "pass" + _escape_unicode("w", backslashes=2) + "ord"
_DOUBLE_ESCAPED_PASSWORD = r"\"" + _DOUBLE_ESCAPED_PASSWORD_KEY + r"\""
_UPPERCASE_ESCAPED_TOKEN_KEY = _escape_unicode("TOKEN", upcase=True)
_ESCAPED_USER_KEY = _escape_unicode("user")
_SCAN_MAX = scrubber_module._QUOTED_VALUE_SCAN_MAX

_BACKEND_QUOTED_EXAMPLES = [
    (
        '{"password":"hunter2","user":"mario"}',
        '{"password":"[FILTERED]","user":"mario"}',
    ),
    (
        '{"token": {"value": "SECRET", "meta": {"exp": 1}}, "user": "mario"}',
        '{"token": "[FILTERED]", "user": "mario"}',
    ),
    (
        '{"tokens":["T1","T2","T3"],"area":"pay"}',
        '{"tokens":"[FILTERED]","area":"pay"}',
    ),
    (
        '{"session":{"note":"} ]","id":"SECRET"},"ok":1}',
        '{"session":"[FILTERED]","ok":1}',
    ),
    (
        r'body="{\"password\":\"hunter2\",\"user\":\"mario\"}"',
        r'body="{\"password\":\"[FILTERED]\",\"user\":\"mario\"}"',
    ),
    (
        r'{"payload":"{\"token\":{\"v\":\"SE\\\"CRET\"},\"user\":\"mario\"}"}',
        r'{"payload":"{\"token\":\"[FILTERED]\",\"user\":\"mario\"}"}',
    ),
    (
        '{"' + _ESCAPED_TOKEN_KEY + '":{"value":"SECRET"},"user":"mario"}',
        '{"' + _ESCAPED_TOKEN_KEY + '":"[FILTERED]","user":"mario"}',
    ),
    (
        'body="{' + _DOUBLE_ESCAPED_PASSWORD + r':{\"v\":\"hunter2\"},\"user\":\"mario\"}"',
        'body="{' + _DOUBLE_ESCAPED_PASSWORD + r':\"[FILTERED]\",\"user\":\"mario\"}"',
    ),
    (
        '{"' + _UPPERCASE_ESCAPED_TOKEN_KEY + '":"SECRET"}',
        '{"' + _UPPERCASE_ESCAPED_TOKEN_KEY + '":"[FILTERED]"}',
    ),
    (
        '{"' + _ESCAPED_USER_KEY + '":"mario"}',
        '{"' + _ESCAPED_USER_KEY + '":"mario"}',
    ),
    (
        '{"' + _LONE_SURROGATE_KEY + 'x":"chiaro","token":"SECRET"}',
        '{"' + _LONE_SURROGATE_KEY + 'x":"chiaro","token":"[FILTERED]"}',
    ),
    (
        '{"request":{"path":"/pay","api_key":"K","items":[1,2]}}',
        '{"request":{"path":"/pay","api_key":"[FILTERED]","items":[1,2]}}',
    ),
    (
        '{"pin":1234,"session":null,"token":true}',
        '{"pin":1234,"session":null,"token":true}',
    ),
    (
        'avvio {"token":{"value":"SEC',
        'avvio {"token":"[FILTERED]"',
    ),
    (
        '{"password":"hunt',
        '{"password":"[FILTERED]"',
    ),
    (
        '{"token":{"v":"' + "x" * (_SCAN_MAX + 10) + '"},"user":"mario"}',
        '{"token":"[FILTERED]"',
    ),
    (
        'città {"token":{"v":"è"}} però',
        'città {"token":"[FILTERED]"} però',
    ),
]


@pytest.mark.parametrize(("message", "expected"), _BACKEND_QUOTED_EXAMPLES)
def test_scrub_message_matches_the_backend_on_quoted_structured_data(
    message: str, expected: str
) -> None:
    """Same output as the backend, character for character, on the backend's own examples."""
    assert Scrubber().scrub_message(message) == expected


# The backend's rule as it is written, ported line by line: its key regex with the leading `(\\*)`
# and its value reading character by character. It is the oracle for the linear reading.
_BACKEND_QUOTED_KEY = re.compile(r'(\\*)"((?:[\w.\-]|\\+u[0-9a-fA-F]{4})+)\1"(\s*:\s*)', re.ASCII)
_BACKEND_BLOCK_DEPTH = {"{": 1, "[": 1, "}": -1, "]": -1}


def _backend_quoted_value_end(text: str, start: int, level: int) -> int | None:
    quote = "\\" * level + '"'
    in_string = text.startswith(quote, start)
    if not in_string and _BACKEND_BLOCK_DEPTH.get(text[start : start + 1]) != 1:
        return None
    scan_from = start + len(quote) if in_string else start
    period = 2 * (level + 1)
    depth = backslashes = 0
    scan_end = min(len(text), scan_from + scrubber_module._QUOTED_VALUE_SCAN_MAX)
    for index in range(scan_from, scan_end):
        char = text[index]
        if char == "\\":
            backslashes += 1
            continue
        if char == '"' and backslashes % period == level:
            in_string = not in_string
            if not in_string and depth == 0:
                return index + 1
        elif not in_string:
            depth += _BACKEND_BLOCK_DEPTH.get(char, 0)
            if depth == 0:
                return index + 1
        backslashes = 0
    return len(text)


def _backend_scrub_quoted_values(scrubber: Scrubber, text: str) -> str:
    parts: list[str] = []
    position = 0
    while (match := _BACKEND_QUOTED_KEY.search(text, position)) is not None:
        parts.append(text[position : match.end()])
        position = match.end()
        if not scrubber.is_sensitive_key(scrubber_module._quoted_key_name(match.group(2))):
            continue
        level = len(match.group(1))
        value_end = _backend_quoted_value_end(text, position, level)
        if value_end is None:
            continue
        quote = "\\" * level + '"'
        parts.append(f"{quote}{FILTERED}{quote}")
        position = value_end
    parts.append(text[position:])
    return "".join(parts)


_QUOTED_PIECES = (
    *'"\\:{}[], ',
    "x",
    "1",
    "null",
    "è",
    '\\"',
    '\\\\\\"',
    '"token":',
    '"user": ',
    '"password" : ',
    '"to\\u006ben":',
    '"customer.reference":',
    '"è":',
    '\\"token\\":',
    '\\"user\\":',
    '\\\\\\"api_key\\\\\\":',
    '\\"\\\\u0070ass\\":',
    '"x"',
    '\\"x\\"',
    '\\\\\\"x\\\\\\"',
)


@pytest.mark.parametrize("scan_max", [16, 64 * 1024])
@pytest.mark.parametrize("filters", [(), _CUSTOM_FILTERS], ids=["default", "custom"])
def test_quoted_reading_matches_the_backend_rule_on_random_messages(
    scan_max: int, filters: tuple[str | re.Pattern[str], ...], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The linear reading finds the same keys and values as the backend's rule, cap included."""
    monkeypatch.setattr(scrubber_module, "_QUOTED_VALUE_SCAN_MAX", scan_max)
    scrubber = Scrubber(filter_parameters=filters)
    generator = random.Random(24)
    redacted = 0

    for _ in range(4_000):
        message = "".join(generator.choices(_QUOTED_PIECES, k=generator.randint(0, 40)))
        result = scrubber._scrub_quoted_values(message)
        assert result == _backend_scrub_quoted_values(scrubber, message), message
        redacted += FILTERED in result

    assert redacted > 100


@pytest.mark.parametrize(
    ("message", "secret"),
    [
        ('{"user":"mario","password":"hunter2"}', "hunter2"),
        ('{"auth": {"Access-Token": "tk_live_42"}}', "tk_live_42"),
        (r'payload="{\"client_secret\":\"s3cr3t\"}"', "s3cr3t"),
        (r'"{\\\"api_key\\\":\\\"k-123\\\"}"', "k-123"),
        ('{"card_numbers": ["4242424242424242"]}', "4242424242424242"),
    ],
)
def test_scrub_message_hides_values_under_quoted_sensitive_keys(message: str, secret: str) -> None:
    """Plain, nested and doubly escaped quoted data: the value is not in the scrubbed text."""
    result = Scrubber().scrub_message(message)

    assert secret not in result
    assert FILTERED in result


def test_scrub_message_keeps_application_filters_on_quoted_keys() -> None:
    """The application's `filter_parameters` hide quoted keys too, escaped names included."""
    message = (
        '{"customer.reference":"4242","x-tenant-' + _escape_unicode("k") + 'ey":{"v":"abc"},'
        '"private.note":["a"],"public":"kept"}'
    )

    assert Scrubber(filter_parameters=_CUSTOM_FILTERS).scrub_message(message) == (
        '{"customer.reference":"[FILTERED]","x-tenant-' + _escape_unicode("k") + 'ey":"[FILTERED]",'
        '"private.note":"[FILTERED]","public":"kept"}'
    )
    assert Scrubber().scrub_message(message) == message


def test_scrub_message_reads_a_quoted_value_up_to_the_scan_limit() -> None:
    """A value closed within 65,536 characters ends at its quote; one more and it is open."""
    closed = '{"token":"' + "x" * (_SCAN_MAX - 1) + '","user":"mario"}'
    open_value = '{"token":"' + "x" * _SCAN_MAX + '","user":"mario"}'

    assert _SCAN_MAX == 65_536
    assert Scrubber().scrub_message(closed) == '{"token":"[FILTERED]","user":"mario"}'
    assert Scrubber().scrub_message(open_value) == '{"token":"[FILTERED]"'


def test_scrub_message_hides_a_password_cut_by_the_text_cap() -> None:
    """A message cut inside a quoted password hides everything from the value onwards."""
    message = 'login failed {"user":"mario","password":"' + "hunter2" * MAX_TEXT_CHARS
    capped = cap_text(message)

    assert capped.endswith(ELLIPSIS)
    assert Scrubber().scrub_message(capped) == (
        'login failed {"user":"mario","password":"[FILTERED]"'
    )


@pytest.mark.parametrize(
    "unit",
    [
        "\\",
        '"',
        '\\"',
        '"\\',
        '"a\\',
        '"a\\u',
        '"a":',
        '"token":',
        '"token":"',
        '"token":{',
        '"token":[',
        '"token":"x",',
        '\\"token\\":\\"',
        '\\\\\\"token\\":',
        '{"user":{"token":"\\',
    ],
)
def test_scrub_message_runs_on_backslashes_and_quotes_in_linear_time(unit: str) -> None:
    """A message of backslashes and quotes up to the text cap is scrubbed within half a second."""
    message = (unit * (MAX_TEXT_CHARS // len(unit) + 1))[:MAX_TEXT_CHARS]
    scrubber = Scrubber(filter_parameters=_CUSTOM_FILTERS)

    started = time.perf_counter()
    scrubber.scrub_message(message)
    elapsed = time.perf_counter() - started

    assert elapsed < 0.5
