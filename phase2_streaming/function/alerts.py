"""Alert rule kept separate so it can be tested without Azure."""
import json

THRESHOLD = 0.0    # coursework threshold, not a real company policy


def find_alerts(text):
    """text = newline-separated JSON windows. Return (alerts, bad_line_count)."""
    alerts, bad = [], 0
    for line in text.splitlines():
        if not line.strip():
            continue
        try:
            window = json.loads(line)
            low = float(window["AvgMetricValue"]) < THRESHOLD
        except (ValueError, KeyError, TypeError):
            bad += 1
            continue
        if low:
            alerts.append(window)
    return alerts, bad
