import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "phase2_streaming" / "function"))
from alerts import find_alerts  # noqa: E402

GOOD = '{"category":"Laptops","AvgMetricValue":0.2}'
LOW = '{"category":"Tablets","AvgMetricValue":-0.1}'


def test_only_low_windows_alert():
    alerts, bad = find_alerts(GOOD + "\n" + LOW + "\n")
    assert [a["category"] for a in alerts] == ["Tablets"] and bad == 0


def test_zero_is_not_an_alert():
    assert find_alerts('{"category":"A","AvgMetricValue":0}') == ([], 0)


def test_bad_lines_are_counted_not_fatal():
    alerts, bad = find_alerts("not json\n\n" + '{"category":"A"}' + "\n" + LOW)
    assert len(alerts) == 1 and bad == 2
