import re

import pytest
from typer.testing import CliRunner

from keypark.cli import app

runner = CliRunner()
ANSI = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")


def clean(output: str) -> str:
    return re.sub(r"\s+", " ", ANSI.sub("", output)).strip()


@pytest.fixture(scope="module")
def skip_output():
    result = runner.invoke(app, ["simulate", "--consumer", "skip", "--seed", "9"])
    assert result.exit_code == 0, result.output
    return clean(result.output)


def ghost_beds(text: str) -> int:
    return int(re.search(r"ghost_beds (\d+)", text).group(1))


def test_simulate_skip_reports_ghost_beds(skip_output):
    assert "consumer skip" in skip_output
    assert ghost_beds(skip_output) > 0


def test_simulate_parked_reports_zero_ghost_beds():
    result = runner.invoke(app, ["simulate", "--consumer", "parked", "--seed", "9"])
    text = clean(result.output)
    assert result.exit_code == 0
    assert "ghost_beds 0" in text
    assert "out_of_order 0" in text
    assert "patients_differing_from_truth 0" in text


def test_dlq_list_shows_dependency_and_poison_entries():
    result = runner.invoke(app, ["dlq", "list", "--seed", "9"])
    text = clean(result.output)
    assert result.exit_code == 0
    assert "control_id patient part offset error tries reason" in text
    assert "WardNotMapped: ward ICU-B is not mapped yet" in text
    assert re.search(r"poison 1 ", text)
    assert re.search(r"\d+ waiting$", text)


def test_dlq_replay_of_an_unknown_id_fails_cleanly():
    result = runner.invoke(app, ["dlq", "replay", "MSG999999"])
    assert result.exit_code == 1


def test_unknown_consumer_is_rejected():
    result = runner.invoke(app, ["simulate", "--consumer", "nope"])
    assert result.exit_code != 0


def test_bad_scenario_path_exits_with_a_message(tmp_path):
    result = runner.invoke(app, ["simulate", "--scenario", str(tmp_path / "missing.toml")])
    assert result.exit_code == 2


def test_dlq_replay_resolves_the_entry_and_releases_the_patient():
    listing = runner.invoke(app, ["dlq", "list", "--seed", "9", "--limit", "1"])
    control_id = clean(listing.output).split("reason ")[1].split(" ")[0]
    result = runner.invoke(app, ["dlq", "replay", control_id, "--seed", "9"])
    text = clean(result.output)
    assert result.exit_code == 0, result.output
    assert f"replayed {control_id}" in text
    assert "dead-letter status is now resolved" in text
    assert "patient before: None" in text  # an admit that had never been applied
    assert re.search(r"messages applied for this patient: (\d+) of \1$", text)


def test_dlq_replay_of_a_poison_message_says_it_failed_again():
    listing = runner.invoke(app, ["dlq", "list", "--seed", "9"])
    row = next(
        line for line in re.split(r"(?= MSG\d{6} )", clean(listing.output)) if " poison 1 " in line
    )
    control_id = row.split()[0]
    result = runner.invoke(app, ["dlq", "replay", control_id, "--seed", "9"])
    text = clean(result.output)
    assert result.exit_code == 0, result.output
    assert "it failed again and is still waiting in the dead-letter queue" in text
    assert "dead-letter status is now" not in text
