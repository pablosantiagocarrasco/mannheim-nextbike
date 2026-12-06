#!/usr/bin/env bash
# push_data.sh OUT_DIR
#
# Commits the new batch file(s) under OUT_DIR/data/ to the `data` branch and
# pushes, retrying on races. Designed so the runner never downloads the
# branch's history or old data files:
#
#   * `git fetch --depth=1 --filter=blob:none` gets only the tip commit and
#     its trees (no file contents), however big the data branch grows.
#   * `git read-tree` loads that tree into the index without a checkout.
#   * new files are added with --ignore-removal, so the files we did not
#     download are kept, not deleted.
#
# Batch files have unique names (timestamp + run id), so two runs can never
# conflict on content. If the push is rejected because another run pushed
# first, we simply re-fetch the new tip and re-apply our commit on top of it
# (equivalent to `pull --rebase`, without needing old blobs).
set -euo pipefail

OUT_DIR="$(cd "${1:?usage: push_data.sh OUT_DIR}" && pwd)"
BRANCH="${DATA_BRANCH:-data}"
REMOTE_URL="${REMOTE_URL:-https://x-access-token:${GITHUB_TOKEN}@github.com/${GITHUB_REPOSITORY}.git}"

if [ ! -d "$OUT_DIR/data" ] || [ -z "$(find "$OUT_DIR/data" -type f -name '*.jsonl.gz' | head -1)" ]; then
  echo "No batch files in $OUT_DIR/data; nothing to push."
  exit 0
fi

WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT
cd "$WORK"
git init -q
git config user.name  "github-actions[bot]"
git config user.email "41898282+github-actions[bot]@users.noreply.github.com"
git remote add origin "$REMOTE_URL"
FILES="$(cd "$OUT_DIR" && find data -type f -name '*.jsonl.gz' | sort)"
MSG="data: $(echo "$FILES" | wc -l | tr -d ' ') batch file(s), run ${GITHUB_RUN_ID:-local}"

for attempt in 1 2 3 4 5 6; do
  if git ls-remote --exit-code --heads origin "$BRANCH" >/dev/null 2>&1; then
    git fetch -q --depth=1 --filter=blob:none origin "$BRANCH"
    git read-tree FETCH_HEAD
    PARENT=(-p FETCH_HEAD)
  else
    echo "Branch $BRANCH does not exist yet; creating it."
    git read-tree --empty
    PARENT=()
  fi
  (cd "$OUT_DIR" && tar cf - $FILES) | tar xf -
  # shellcheck disable=SC2086
  git add --ignore-removal -- $FILES
  TREE="$(git write-tree)"
  COMMIT="$(git commit-tree "$TREE" "${PARENT[@]}" -m "$MSG")"
  if git push -q origin "$COMMIT:refs/heads/$BRANCH"; then
    echo "Pushed $COMMIT to $BRANCH:"
    echo "$FILES"
    exit 0
  fi
  delay=$(( attempt * 5 + RANDOM % 7 ))
  echo "Push rejected (attempt $attempt); retrying in ${delay}s"
  sleep "$delay"
done
echo "Giving up after 6 attempts" >&2
exit 1
