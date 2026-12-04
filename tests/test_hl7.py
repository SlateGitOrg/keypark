from datetime import datetime

import pytest
from hypothesis import given
from hypothesis import strategies as st

from keypark.hl7 import (
    Location,
    ParseError,
    Separators,
    escape_text,
    parse_adt,
    render_adt,
    unescape,
)

from .conftest import load_samples

SAMPLES = load_samples()


def test_ten_fixture_messages():
    assert len(SAMPLES) == 10


@pytest.mark.parametrize(
    ("index", "control_id", "trigger", "patient", "family", "given", "location", "when"),
    [
        (
            0,
            "MSG000001",
            "A01",
            "P00001",
            "ABARA",
            "ADA",
            ("MED-1", "101", "1"),
            (2026, 11, 5, 8, 0),
        ),
        (
            1,
            "MSG000002",
            "A02",
            "P00001",
            "ABARA",
            "ADA",
            ("ICU-B", "204", "2"),
            (2026, 11, 5, 9, 30),
        ),
        (
            2,
            "MSG000003",
            "A03",
            "P00001",
            "ABARA",
            "ADA",
            ("ICU-B", "204", "2"),
            (2026, 11, 6, 14, 5),
        ),
        (
            4,
            "MSG000005",
            "A11",
            "P00003",
            "WALKER",
            "WILL",
            ("ORTH", "110", "2"),
            (2026, 11, 5, 11, 10),
        ),
        (8, "MSG000009", "A01", "P00007", "YILMAZ", "OMAR", ("ER", "", ""), (2026, 11, 5, 14, 0)),
        (
            9,
            "MSG000010",
            "A01",
            "P00008",
            "ZIELINSKI",
            "QUINN",
            ("MAT", "7", "2"),
            (2026, 11, 5, 15, 0),
        ),
    ],
)
def test_plain_fixtures_parse_to_expected_fields(
    index, control_id, trigger, patient, family, given, location, when
):
    msg = parse_adt(SAMPLES[index])
    assert msg.control_id == control_id
    assert msg.trigger == trigger
    assert msg.patient_id == patient
    assert (msg.family_name, msg.given_name) == (family, given)
    assert msg.location == Location(*location)
    assert msg.event_time == datetime(*when)


def test_name_with_component_and_subcomponent_escapes():
    msg = parse_adt(SAMPLES[3])
    assert msg.family_name == "SMITH^JONES&SONS"
    assert msg.given_name == "ANN&BETH"
    assert msg.patient_id == "P00002"


def test_non_default_field_and_component_separators():
    msg = parse_adt(SAMPLES[5])
    assert msg.trigger == "A01"
    assert msg.patient_id == "P00004"
    assert msg.family_name == "PETROV#KIRA"  # \F\ is the field separator, here "#"
    assert msg.given_name == "KIRA~JO"  # \R\ is the repetition separator
    assert msg.location == Location("PEDS", "12", "1")


def test_non_default_escape_character():
    msg = parse_adt(SAMPLES[6])
    assert msg.family_name == "WOW!WOW"  # !E! is the escape character itself
    assert msg.given_name == "LEO^X"  # !S! is the component separator


def test_malformed_fixture_names_segment_and_field():
    with pytest.raises(ParseError) as caught:
        parse_adt(SAMPLES[7])
    assert caught.value.segment == "PV1"
    assert caught.value.field == 3


def _replace(raw: str, old: str, new: str) -> str:
    assert old in raw
    return raw.replace(old, new)


@pytest.mark.parametrize(
    ("mutate", "segment", "field"),
    [
        (lambda s: "PID|1||P1\n" + s.split("\n", 1)[1], "MSH", 0),
        (lambda s: _replace(s, "EVN|A01|20261105080000\n", ""), "EVN", 0),
        (lambda s: _replace(s, "ADT^A01", "ADT^A99"), "MSH", 9),
        (lambda s: _replace(s, "ADT^A01", "ORU^R01"), "MSH", 9),
        (lambda s: _replace(s, "|MSG000001|", "||"), "MSH", 10),
        (lambda s: _replace(s, "EVN|A01|20261105080000", "EVN|A01|2026-11-05"), "EVN", 2),
        (lambda s: _replace(s, "EVN|A01|20261105080000", "EVN|A01|20261305080000"), "EVN", 2),
        (lambda s: _replace(s, "P00001^^^GENERAL^MR", ""), "PID", 3),
        (lambda s: _replace(s, "MED-1^101^1", "^101^1"), "PV1", 3),
        (lambda s: _replace(s, "ABARA^ADA", "ABA\\RA^ADA"), "PID", 5),
        (lambda s: _replace(s, "^~\\&", "^~"), "MSH", 2),
    ],
)
def test_parse_errors_name_their_location(mutate, segment, field):
    with pytest.raises(ParseError) as caught:
        parse_adt(mutate(SAMPLES[0]))
    assert (caught.value.segment, caught.value.field) == (segment, field)


def test_escape_round_trip_for_every_separator():
    seps = Separators()
    text = "a|b^c~d\\e&f"
    assert escape_text(text, seps) == "a\\F\\b\\S\\c\\R\\d\\E\\e\\T\\f"
    assert unescape(escape_text(text, seps), seps) == text


def test_unknown_escape_sequences_are_kept():
    assert unescape("x\\.br\\y", Separators()) == "x\\.br\\y"


@given(st.text(alphabet=st.characters(blacklist_characters="\r\n", blacklist_categories=["Cs"])))
def test_escape_then_unescape_is_identity(text):
    seps = Separators()
    assert unescape(escape_text(text, seps), seps) == text


def test_render_then_parse_round_trips_special_characters():
    raw = render_adt(
        control_id="MSG9",
        trigger="A08",
        patient_id="P|1",
        family="SMITH&JONES",
        given="O'BRIEN^X",
        location=Location("ICU-B", "2^1", "1"),
        event_time=datetime(2026, 11, 5, 8, 30, 15),
    )
    msg = parse_adt(raw)
    assert (msg.patient_id, msg.family_name, msg.given_name) == ("P|1", "SMITH&JONES", "O'BRIEN^X")
    assert msg.location == Location("ICU-B", "2^1", "1")
    assert msg.event_time == datetime(2026, 11, 5, 8, 30, 15)
