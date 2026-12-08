"""Offer & demand analysis pipeline for VRNnextbike Mannheim.

Six stages on top of the events that collector/poll_batch.py writes to the
`data` branch (see analysis/offer_demand/README.md):

    1 ingest.py        load + clean (DuckDB), vehicle classes, observation grid
    2 trips.py         trip reconstruction, jitter + van-rebalancing filter, OD classes
    3 supply_demand.py starvation / saturation, hotspots, censored demand, sources & sinks
    4 fleet.py         dwell-time distribution, station Pareto, ghost-bike audit
    5 enrich.py        DWD weather (Bright Sky) and Eco-Counter joins (optional)
    6 outputs.py       Folium map, Plotly charts, Markdown report

Run everything with:  python -m analysis.offer_demand.run --data ../nextbike-data/data
"""
