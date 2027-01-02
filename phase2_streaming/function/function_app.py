import json
import logging

import azure.functions as func

from alerts import THRESHOLD, find_alerts

app = func.FunctionApp()


@app.blob_trigger(arg_name="blob", path="streaming-sink/{name}", connection="SINK_STORAGE")
def validate_window(blob: func.InputStream):
    text = blob.read().decode("utf-8-sig")
    alerts, bad = find_alerts(text)
    for window in alerts:
        logging.warning("LOW_SATISFACTION %s", json.dumps({
            "category": window.get("category"),
            "window_end": window.get("WindowEnd"),
            "average": window["AvgMetricValue"],
            "threshold": THRESHOLD,
            "blob": blob.name,
        }))
    logging.info("WINDOW_FILE %s", json.dumps({"blob": blob.name, "alerts": len(alerts), "bad_lines": bad}))
