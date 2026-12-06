# GitHub Actions collector

```
.github/workflows/collect_nextbike.yml   every 15 min (:04 :19 :34 :49) + manual run
collector/poll_batch.py                  one 13.5-min batch: poll every 60 s, write one .jsonl.gz
collector/push_data.sh                   commit that file to the `data` branch (race-safe)
analysis/build_duckdb.py                 local: load all batches into DuckDB, pair trips, report
```

## How it works

1. The schedule starts a run, and `concurrency` queues it if the previous run is still going. Runs are never cancelled.
2. `poll_batch.py` restores the previous run's state from the Actions cache: where every bike was, station counts and open stockouts. That way departures, arrivals and stockouts carry across runs.
3. It polls for 13.5 minutes and skips snapshots whose `last_updated` it has already seen. It keeps Mannheim, plus Ludwigshafen and Heidelberg for cross-border flows, using the operator's `region_id`.
4. It writes **one new file per run** to `data/YYYY/MM/DD/HHMMSSZ_<run_id>.jsonl.gz`. Existing files are never rewritten, because git can't delta-compress gzip and rewritten files would bloat the history. Each file holds a station keyframe and then only changes. A bike keyframe is written once per day. Size is roughly 0.5–1 MB a day.
5. `push_data.sh` fetches only the tip of the `data` branch (trees, no file contents), adds the new file on top and pushes. If another run pushed first, it re-fetches and re-applies its commit, up to 6 tries. Because file names are unique, two runs can never conflict.

`main` holds only code. The data lives on the `data` branch, so cloning `main` stays fast.

## Record types (flat JSON, one per line)

`batch`, `poll` (with `gap_s`), `station_meta`, `station_key`, `station` (change), `stockout` (closed spell: `start_ts`, `end_ts`, `duration_s`, `left_censored`, `right_censored`, `max_gap_s`), `bike_key`, `dep`, `arr`, `enter`, `leave`, `mov`, `flag`. See the docstring in `poll_batch.py`.

Bike ids are stored as a 12-hex hash. nextbike already rotates `bike_id` after every rental, so nothing is lost. Departures and arrivals are paired into trips offline in `build_duckdb.py`. That keeps the raw events re-processable when the matching logic improves.

## Push it to a new public GitHub repo

```bash
# 1. On github.com: New repository -> name e.g. mannheim-nextbike -> Public -> no README -> Create.

# 2. From your Mac:
cd ~/Developer/mannheim-nextbike
mkdir -p .github/workflows && mv collector/collect_nextbike.yml .github/workflows/   # put the workflow in place
git init -b main
git add .
git commit -m "Mannheim VRNnextbike collector: poller, GitHub Actions batch collector, DuckDB analysis"
git remote add origin https://github.com/<your-user>/mannheim-nextbike.git
git push -u origin main

# 3. On github.com -> repo -> Actions tab -> enable workflows if asked.
#    Settings -> Actions -> General -> Workflow permissions: if pushes fail with 403,
#    choose "Read and write permissions" (the workflow already requests contents: write).

# 4. Test once by hand: Actions -> collect-nextbike -> Run workflow -> duration 180.
#    After ~5 min a `data` branch appears with data/YYYY/MM/DD/<file>.jsonl.gz.
#    The schedule then runs by itself. The first scheduled run can take up to an hour to start.

# 5. Analyse locally whenever you like:
git clone --branch data --single-branch https://github.com/<your-user>/mannheim-nextbike.git ../nextbike-data
source .venv/bin/activate && pip install -r requirements.txt
python analysis/build_duckdb.py --data ../nextbike-data/data
git -C ../nextbike-data pull && python analysis/build_duckdb.py --data ../nextbike-data/data   # later refreshes
python analysis/build_duckdb.py --no-build --sql "SELECT * FROM station_daily WHERE zone='mannheim' ORDER BY minutes_empty DESC LIMIT 20"
```

## Caveats

- **GitHub's Actions terms.** On GitHub-hosted runners, Actions shouldn't be used for activity "unrelated to the production, testing, deployment, or publication" of the repository's software project, or for anything that puts a disproportionate burden on GitHub's servers. This setup uses about 22 runner-hours a day, which is a gray area. Treat it as a bootstrap, and plan to move the same `poll_batch.py` to your Mac or a small VPS (cron every 15 min) for long-term collection.
- **Coverage.** Scheduled runs often start late and are sometimes skipped. Check the `coverage_hourly` view before trusting rates. Every poll records its `gap_s`, and stockouts record `max_gap_s`.
- **60-day rule.** In public repos, GitHub disables scheduled workflows after 60 days with no repository activity. If the schedule stops, re-enable it in the Actions tab, or push any commit to `main` now and then.
- **Lost cache.** If the Actions cache entry is ever lost, the next batch starts a fresh baseline: no events for that poll, plus a new bike keyframe. Nothing breaks.
- The data branch is public. The feed is CC0, and bike ids are hashed.
