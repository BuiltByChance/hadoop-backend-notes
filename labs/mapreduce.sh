#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C

mode=${1:-}
case "$mode" in
    local|yarn) ;;
    *) echo "Usage: bash labs/mapreduce.sh local|yarn" >&2; exit 2 ;;
esac
combine=${ROUTE_STATS_COMBINER:-true}
case "$combine" in
    true|false) ;;
    *) echo "ROUTE_STATS_COMBINER must be true or false" >&2; exit 2 ;;
esac

repo=$(cd "$(dirname "$0")/.." && pwd)
run=$(mktemp -d /tmp/hadoop-route-stats.XXXXXXXX)
printf 'RUN_DIR=%s\n' "$run"
mkdir "$run/classes" "$run/parts"
"${JAVA_HOME:?Set JAVA_HOME to JDK 17}/bin/javac" --release 17 \
    -classpath "$(hadoop classpath --glob)" -d "$run/classes" "$repo/examples/java/RouteStats.java"
"$JAVA_HOME/bin/jar" --create --file "$run/route-stats.jar" -C "$run/classes" .

if [[ "$mode" == local ]]; then
    fs=file:///
    cp -R "$repo/fixtures/requests" "$run/input"
    input="file://$run/input"
    output="file://$run/output"
else
    fs=$(hdfs getconf -confKey fs.defaultFS)
    if [[ "$fs" != hdfs://* ]]; then
        echo "Expected an HDFS fs.defaultFS for YARN, got $fs" >&2
        exit 1
    fi
    base="/tmp/${run##*/}"
    printf 'HDFS_DIR=%s\n' "$base"
    hdfs dfs -mkdir -p /tmp
    hdfs dfs -mkdir "$base"
    hdfs dfs -put "$repo/fixtures/requests" "$base/input"
    input="$base/input"
    output="$base/output"
fi

job=(hadoop jar "$run/route-stats.jar" RouteStats "-Dfs.defaultFS=$fs"
     "-Dmapreduce.framework.name=$mode" "-Droute.stats.combine=$combine")
"${job[@]}" "$input" "$output" 2>&1 | tee "$run/job.log"
if [[ "$mode" == local ]]; then
    test -f "$run/output/_SUCCESS"
    cp "$run/output"/part-r-* "$run/parts/"
    # Check the actual exception as well as the status of the duplicate submission.
    if "${job[@]}" "$input" "$output" > "$run/retry.log" 2>&1; then
        echo "Unexpected success with existing output" >&2
        exit 1
    fi
    grep -Fq 'FileAlreadyExistsException' "$run/retry.log"
else
    sed -nE 's/^APPLICATION_ID=(application_[0-9]+_[0-9]+)$/\1/p' "$run/job.log" > "$run/application-id"
    test -s "$run/application-id"
    hdfs dfs -test -f "$output/_SUCCESS"
    hdfs dfs -get "$output/part-r-*" "$run/parts/"
fi

for counter in SPLITS_READ=2 MAP_INPUT_RECORDS=10 BAD_RECORDS=2 MAP_OUTPUT_RECORDS=8 \
               REDUCE_INPUT_GROUPS=4 REDUCE_OUTPUT_RECORDS=4; do
    if ! grep -Fxq "$counter" "$run/job.log"; then
        echo "Missing expected counter: $counter" >&2
        exit 1
    fi
done
if [[ "$combine" == false ]]; then
    grep -Fxq 'COMBINE_INPUT_RECORDS=0' "$run/job.log"
    grep -Fxq 'REDUCE_INPUT_RECORDS=8' "$run/job.log"
fi
for part in "$run/parts/part-r-00000" "$run/parts/part-r-00001"; do
    test -s "$part"
    sort -c "$part"
done
sort "$run/parts"/part-r-* > "$run/actual.tsv"
diff -u "$repo/fixtures/route-stats.expected.tsv" "$run/actual.tsv"
cat "$run/actual.tsv"
printf 'PASS MapReduce (%s, combiner=%s)\n' "$mode" "$combine"
