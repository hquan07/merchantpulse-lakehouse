"""Read the dashboard API from acceptance scripts with the read-only service token."""

import os
from urllib.request import Request, urlopen


def open_api(url, timeout):
    token = os.environ.get("MP_DASHBOARD_SERVICE_TOKEN")
    if not token:
        raise SystemExit("Set MP_DASHBOARD_SERVICE_TOKEN to the value the Flask process uses")
    return urlopen(Request(url, headers={"Authorization": "Bearer " + token}), timeout=timeout)
