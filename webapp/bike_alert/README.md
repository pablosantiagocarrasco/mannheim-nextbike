# Bike Alert (Track B, later phase)
- `backend/` — FastAPI: alert subscriptions, reads `station_snapshots` / `bike_state` from the poller DB, logs every request as an unmet-demand signal.
- `frontend/` — Leaflet map: pick an empty station or drop a pin, get notified when a bike arrives.
