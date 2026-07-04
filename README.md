# palletizer_pusher

The palletizer pusher service with an **integrated real-time monitor**.

This project extracts the pusher service from
`~/Desktop/Garbon/palletizer` (`src/palletizer/utils/pusher.py`) and folds in
the functionality of the old standalone
`tests/pusher_monitor_server.py`.

Previously the monitor ran as a separate process that opened a **second**
ZeroMQ subscriber on the pusher's PUB port (5562) — redundant, since the
pusher already holds all of that state in memory. Here the FastAPI monitor
runs inside the same event loop as the pusher and reads
`Pusher.get_monitor_state()` directly, so there is no duplicate fan-out.

## Layout

```
palletizer_pusher/
├── config.toml                     # sample config (deploy to /etc/palletizer_pusher/config.toml)
├── pyproject.toml
├── palletizer_pusher.service       # systemd unit
└── src/palletizer_pusher/
    ├── __init__.py                 # exports config, logger, mongodb singletons
    ├── config.py                   # loads the TOML config
    ├── models.py                   # pydantic config + PusherStatus models
    ├── logger.py                   # coloured console + rotating file logger
    ├── db.py                       # MongoDB connection + eligible-tag helpers
    ├── internal.py                 # ZeroMQ Pub/Sub/Req/Rep clients
    ├── external.py                 # MQTT client
    ├── pusher.py                   # the pusher state machine (+ get_monitor_state)
    ├── monitor.py                  # FastAPI app reading pusher state in-memory
    ├── main.py                     # runs pusher + web server together
    └── static/index.html           # monitor frontend
```

## Frontend

The monitor UI shows the pusher state, MQTT tag history, queued channel tags,
eligible-tag counts and, in addition, a **Box Reader Sensor** indicator light:

- `box_read_sensor == true`  → **green** light
- `box_read_sensor == false` → **red** light

The sensor value comes straight from the pusher's cached GPIO state
(`box_read_sensor`) that it already subscribes to from the GPIO service.

## Running

```bash
# Point at the bundled config (or install it to /etc/palletizer_pusher/config.toml)
export PALLETIZER_PUSHER_CONFIG=$(pwd)/config.toml
palletizer-pusher            # via the poetry script entry point
# or
python -m palletizer_pusher.main
```

The monitor is then served at `http://<monitor.host>:<monitor.port>`
(default `0.0.0.0:8000`).
