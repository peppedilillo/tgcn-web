"""Request samples shown next to each API route in the ReDoc docs.

ReDoc reads them from the `x-codeSamples` OpenAPI extension and shows one
tab per sample in its right panel. That panel is narrow, so keep lines
to 43 characters at most or they get cut off on a laptop screen.

TODO: replace HOST with the public hostname once we have one.
"""

CIRCULARS = [
    {
        "lang": "Shell",
        "label": "curl",
        "source": """\
API=https://HOST/v1

# Latest circulars
curl "$API/circulars"

# Circulars about one event
curl -G "$API/circulars" \\
  --data-urlencode "eventId=GRB 260607A"

# Older circulars
curl "$API/circulars?before=43000"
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
API=https://HOST/v1
curl "$API/circulars/43284"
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
API=https://HOST/v1

# Latest events
curl "$API/events"

# Older events
curl "$API/events?before=43000"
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
API=https://HOST/v1

# New circulars in real time
curl -N "$API/stream"

# Resume after the last event ID you saw
curl -N "$API/stream?after=42"
""",
    },
    {
        "lang": "Python",
        "label": "Python",
        "source": """\
# Stream new circulars in real time
import httpx2
from tgcn import Output

API = "https://HOST/v1"
client = httpx2.Client(timeout=60)
with client.sse(f"{API}/stream") as events:
    events.response.raise_for_status()
    for event in events:
        # The first event only has an ID.
        if not event.data:
            continue
        print(Output.from_json(event.data))
""",
    },
]
