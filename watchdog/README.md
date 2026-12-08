# Collector watchdog (Mac)

GitHub's cron does not reliably restart the self-chaining collector, so a
broken chain can leave hours of gaps (3.4 h on 2026-12-07). This watchdog
runs on your Mac every 10 minutes and starts a batch when none has started
for 30 minutes.

    brew install gh && gh auth login   # once, if not done yet
    bash watchdog/install.sh           # install / update
    tail -f ~/Library/Logs/nextbike-watchdog.log
    bash watchdog/install.sh uninstall

It only works while the Mac is awake and online. It does nothing when the
repo variable `COLLECT_CHAIN` is `off`, and it never dispatches twice in
15 minutes. Settings: `STALE_MIN` (default 30) in the script.
