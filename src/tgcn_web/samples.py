"""Request samples shown next to each API route in the ReDoc docs.

ReDoc reads them from the `x-codeSamples` OpenAPI extension and shows one
tab per sample in its right panel. That panel is narrow: Python lines up to
43 characters fit on a laptop screen. curl samples keep full URLs on one
line so they're easy to copy, even if they run past the edge.

TODO: replace HOST with the public hostname once we have one.
"""

CIRCULARS = [
    {
        "lang": "Shell",
        "label": "curl",
        "source": """\
# Latest circular
curl "https://HOST/v1/circulars?limit=1"

# Save the latest 1000 circulars
curl -o latest.json "https://HOST/v1/circulars?limit=1000"

# Circulars about one event
curl -G "https://HOST/v1/circulars" \\
  --data-urlencode "eventId=GRB 260607A"

# Older circulars
curl "https://HOST/v1/circulars?before=43000"
""",
    },
    {
        "lang": "Python",
        "label": "Python: event",
        "source": """\
# Circulars about one event
import json
from urllib.parse import urlencode
from urllib.request import urlopen
from tgcn import Output

API = "https://HOST/v1"
event = {"eventId": "GRB 260607A"}
url = f"{API}/circulars?{urlencode(event)}"
with urlopen(url) as response:
    for item in json.load(response):
        print(Output.model_validate(item))
""",
    },
    {
        "lang": "Python",
        "label": "Python: all",
        "source": """\
# Download all circulars
import json
from urllib.request import urlopen
from tgcn import Output

API = "https://HOST/v1"
query = "limit=1000"
while True:
    url = f"{API}/circulars?{query}"
    with urlopen(url) as response:
        page = json.load(response)
    for item in page:
        print(Output.model_validate(item))
    if len(page) < 1000:
        break
    last = page[-1]["info"]["circularId"]
    query = f"limit=1000&before={last}"
""",
    },
]

CIRCULAR = [
    {
        "lang": "Shell",
        "label": "curl",
        "source": """\
curl "https://HOST/v1/circulars/43284"
""",
    },
    {
        "lang": "Python",
        "label": "Python",
        "source": """\
# Download a circular by its ID
from urllib.request import urlopen
from tgcn import Output

API = "https://HOST/v1"
url = f"{API}/circulars/43284"
with urlopen(url) as response:
    data = response.read()
print(Output.from_json(data))
""",
    },
]

EVENTS = [
    {
        "lang": "Shell",
        "label": "curl",
        "source": """\
# Latest events
curl "https://HOST/v1/events"

# Older events
curl "https://HOST/v1/events?before=43000"
""",
    },
    {
        "lang": "Python",
        "label": "Python",
        "source": """\
# Latest events and their circulars IDs
import json
from urllib.request import urlopen

API = "https://HOST/v1"
with urlopen(f"{API}/events") as response:
    events = json.load(response)
for event in events:
    ids = event["circularIds"]
    print(event["eventId"], ids)
""",
    },
]

STREAM = [
    {
        "lang": "Shell",
        "label": "curl",
        "source": """\
# New circulars in real time
curl -N "https://HOST/v1/stream"

# Resume after your last stream event ID
curl -N "https://HOST/v1/stream?after=42"
""",
    },
    {
        "lang": "Python",
        "label": "Python",
        "source": """\
# Stream circulars, resuming after drops
import time
import httpx2
from tgcn import Output

URL = "https://HOST/v1/stream"
client = httpx2.Client(timeout=60)
pos = {}  # becomes {"after": last ID}


def messages():
    with client.sse(URL, params=pos) as es:
        for event in es:
            pos["after"] = event.id
            if event.data:
                yield event.data


while True:
    try:
        for data in messages():
            print(Output.from_json(data))
    except httpx2.HTTPError:
        time.sleep(10)  # then resume
""",
    },
]
