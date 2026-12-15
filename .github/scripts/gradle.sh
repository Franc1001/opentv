#!/usr/bin/env bash
# Runs Gradle and, if it fails, turns compiler and test failures into GitHub annotations,
# so the reason shows on the run's public summary page without downloading the log.
set -o pipefail
./gradlew "$@" 2>&1 | tee -a gradle-output.log
status=${PIPESTATUS[0]}
if [ "$status" -ne 0 ]; then
  grep -E '^e: |^> Task .* FAILED|FAILED$|What went wrong' -A2 gradle-output.log \
    | grep -vE '^--$' | head -60 | while IFS= read -r line; do
      echo "::error::${line//%/%25}"
    done
fi
exit "$status"
