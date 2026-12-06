-- Starter queries for data/nextbike.db  (sqlite3 data/nextbike.db < analysis/sql/starter_queries.sql)
-- All *_ts columns are epoch seconds UTC; datetime(x,'unixepoch','localtime') shows Berlin time.

-- 1. Poll health: last 10 polls
SELECT datetime(poll_ts,'unixepoch','localtime') AS t, n_bikes_feed, n_bikes_study,
       n_departures, n_arrivals, n_same_id_returns, n_moves, n_trips_closed, baseline_reset, note
FROM poll_log ORDER BY poll_ts DESC LIMIT 10;

-- 2. Trip status mix and pairing method (how much is exact vs heuristic)
SELECT status, match_method, COUNT(*) n, ROUND(AVG(match_confidence),2) avg_conf,
       SUM(rebalance_suspect) rebalance_flagged
FROM inferred_trips GROUP BY 1,2 ORDER BY n DESC;

-- 3. Mannheim stations with the most stockout minutes (closed events)
SELECT s.name, COUNT(*) events, ROUND(SUM(e.duration_s)/60.0) minutes_empty,
       SUM(e.left_censored + e.right_censored) censored
FROM stockout_events e JOIN stations s USING (station_id)
WHERE e.zone='mannheim' AND e.status='closed'
GROUP BY s.name ORDER BY minutes_empty DESC LIMIT 15;

-- 4. Departures per Mannheim station (exact even under id rotation), rebalancing excluded
SELECT s.name, COUNT(*) departures
FROM inferred_trips t JOIN stations s ON s.station_id = t.start_station_id
WHERE t.start_zone='mannheim' AND t.rebalance_suspect=0 AND t.status!='discarded_drift'
GROUP BY s.name ORDER BY departures DESC LIMIT 15;

-- 5. Cross-border flows touching Mannheim (closed trips only)
SELECT start_zone, end_zone, COUNT(*) n, ROUND(AVG(distance_m)) avg_m
FROM inferred_trips WHERE status='closed' AND touches_mannheim=1 AND is_cross_border=1
GROUP BY 1,2 ORDER BY n DESC;

-- 6. Ghost-bike candidates: parked > 48 h at one spot (needs >= 48 h of polling)
SELECT b.bike_id, b.station_id, s.name, ROUND((b.last_seen_ts - b.anchored_since_ts)/3600.0,1) idle_h
FROM bike_state b LEFT JOIN stations s USING (station_id)
WHERE b.zone='mannheim' AND b.last_seen_ts - b.anchored_since_ts > 48*3600
ORDER BY idle_h DESC;
