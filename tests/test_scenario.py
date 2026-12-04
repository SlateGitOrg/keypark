import pytest

from keypark.scenario import OperatorAction, load_scenario, parse_scenario


def test_default_scenario_matches_the_documented_one():
    sc = load_scenario()
    assert sc.feed.encounters == 4000 and sc.feed.partitions == 4 and sc.feed.malformed == 12
    assert sc.transient_rate == 0.03
    assert sc.unmapped_until == {"ICU-B": 12 * 3600.0}
    assert (sc.crash.partition, sc.crash.after_seq) == (2, 9000)
    assert sc.operator == (
        OperatorAction("replay_all", 13 * 3600.0),
        OperatorAction("skip_poison", None),
    )
    assert sc.retry.base == 1.0 and sc.retry.cap == 60.0 and sc.skip_attempts == 5


def test_scenario_file_overrides_defaults(tmp_path):
    path = tmp_path / "s.toml"
    path.write_text(
        'name = "tiny"\n[feed]\nencounters = 10\n[faults]\ntransient_rate = 0.5\n'
        '[faults.unmapped_until_hours]\n"ICU-B" = 1\n[retry]\nmax_attempts = 3\nskip_attempts = 2\n'
        '[[operator]]\nat_hour = 2\naction = "replay_all"\n'
    )
    sc = load_scenario(path)
    assert sc.name == "tiny" and sc.feed.encounters == 10 and sc.crash is None
    assert sc.unmapped_until == {"ICU-B": 3600.0}
    assert sc.retry.max_attempts == 3 and sc.skip_attempts == 2
    assert sc.failure_schedule(7).seed == 7 and sc.failure_schedule(7).transient_rate == 0.5


@pytest.mark.parametrize(
    "data",
    [
        {"operator": [{"action": "replay_all"}]},
        {"operator": [{"at": "end", "action": "explode"}]},
        {"operator": [{"at": "end", "action": "replay"}]},
    ],
)
def test_bad_operator_entries_are_rejected(data):
    with pytest.raises(ValueError):
        parse_scenario(data)
