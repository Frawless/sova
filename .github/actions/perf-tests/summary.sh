#!/usr/bin/env bash
#
# Writes the results of a perf run as Markdown tables, compared with those of a baseline run when
# there is one, such as the latest successful build of main, and lists the regressions.
#
# Usage: summary.sh <name> <results dir> [<baseline dir> <baseline run url>]
#
# A results dir holds what the perf-tests action archives: perf.log, with the results of
# CollectionPerfIT, and target/sova-perf/render-*.txt, the report of RenderPerfIT. A baseline dir
# holds the same, of the run at the url. Only the sections of the tests the run has results of are
# written; without a baseline, or for results the baseline does not have, there is no comparison.
#
# A regression is a result worse than the baseline's by more than MAX_REGRESSION_PERCENT, 25 by
# default, and by more than 200 ms or 50 MB, under which the runners vary anyway. Two runs of the
# same code differed by up to 11%, and by 19% on a result of a few hundred ms. Checked are the
# average cycle and the pre-render of each collection scenario, and the time and allocation of the
# direct render path: the library path is there to compare with, not Sova's to keep fast. The
# regressions, one per line, go to the file REGRESSIONS_FILE when it is set.

set -euo pipefail

NAME=$1
CURRENT=$2
BASELINE=${3:-}
BASE_URL=${4:-}
MAX_REGRESSION_PERCENT=${MAX_REGRESSION_PERCENT:-10}
REGRESSIONS_FILE=${REGRESSIONS_FILE:-/dev/null}
# Every archive of results has perf.log; without it a download did not complete
if [ -z "$BASELINE" ] || [ ! -f "$BASELINE/perf.log" ]; then
    BASELINE=""
    BASE_URL=""
fi

# The phases of a render report, one per line: path, phase, median, min, max, allocated, as
# tab-separated plain numbers
render_rows() {
    awk -v OFS='\t' '
        function number(pattern, skip,    text) {
            match($0, pattern); text = substr($0, RSTART + skip, RLENGTH - skip)
            gsub(/[^0-9]/, "", text); return text
        }
        /^Library path/ { path = "Library" }
        /^Direct path/ { path = "Direct" }
        /^[0-9]\. / {
            phase = $0; sub(/  +median.*/, "", phase)
            print path, phase, number("median +[0-9,]+", 6), number("min [0-9,]+", 3),
                number("max [0-9,]+", 3), number("allocated +[0-9,]+", 9)
        }' "$1"
}

# The collection scenarios of a perf.log, one per line: scenario, Admin clients, average cycle,
# expected, limit, slowest, pre-render, compressed, scrape, scrape size, as tab-separated values
collection_rows() {
    grep -A5 '=== Result' "$1" | awk -v OFS='\t' '
        /=== Result:/ {
            sub(/.*=== Result: /, ""); sub(/, profiling.*/, "")
            n = split($0, parts, ", "); clients = parts[n]; sub(/ Admin.*/, "", clients)
            scenario = parts[1]; for (i = 2; i < n; i++) scenario = scenario ", " parts[i]
        }
        /^ +average:/ { avg = $2; expected = $5; limit = $8 }
        /^ +slowest:/ { slowest = $2 }
        /^ +scrape:/ { scrape = $2; scrapeMb = $4 }
        /^ +pre-rendered:/ { print scenario, clients, avg, expected, limit, slowest, $2, $7, scrape, scrapeMb }'
}

# Turns rows into a Markdown table. For each compared column, the value of the baseline row with
# the same columns 1..keys is shown next to that of this run, with the change in percent, marked
# when it is a regression of a row whose first column matches the regular expression checked.
#   table <section> <current rows> <baseline rows> <keys> <header> <format of each column>
#         <compared columns> <checked rows>
# Formats: "s" as it is, "ms" or "MB" a number with that unit. Compared columns get two more
# columns, "baseline" and "change".
# shellcheck disable=SC2016 # an awk program, its $ are awk's
TABLE_AWK='
    BEGIN {
        FS = "\t"; nf = split(formats, format, " "); split(compared, c, " "); for (i in c) cmp[c[i]] = 1
        split(header, title, "|"); floor["ms"] = 200; floor["MB"] = 50
    }
    function key(    k, i) { k = $1; for (i = 2; i <= keys; i++) k = k SUBSEP $i; return k }
    function show(value, unit) {
        if (value == "") return "-"
        if (unit == "s") return value
        return thousands(value) " " unit
    }
    function thousands(n,    s, out) {
        s = n ""; out = ""
        while (length(s) > 3) { out = "," substr(s, length(s) - 2) out; s = substr(s, 1, length(s) - 3) }
        return s out
    }
    function change(now, before, unit, column,    percent, text) {
        if (before == "" || before + 0 == 0) return "-"
        percent = (now - before) * 100 / before
        text = sprintf("%+.0f%%", percent)
        if ($1 ~ checked && percent > maxPercent && now - before > floor[unit]) {
            printf "%s, %s, %s: %s, was %s (%s)\n", section, (keys == 1 ? $1 : $1 " " $2), title[column],
                show(now, unit), show(before, unit), text > regressions
            text = text " :x:"
        }
        return text
    }
    FILENAME == base { for (i = 1; i <= NF; i++) old[key(), i] = $i; next }
    {
        line = "|"
        for (i = 1; i <= nf; i++) {
            line = line " " show($i, format[i]) " |"
            if (i in cmp) {
                if (hasBase) line = line " " show(old[key(), i], format[i]) " | " change($i, old[key(), i], format[i], i) " |"
            }
        }
        print line
    }'

table() {
    local section=$1 current=$2 baseline=$3 keys=$4 header=$5 formats=$6 compared=$7 checked=$8 has_base=0
    [ -s "$baseline" ] && has_base=1
    # The header and its alignment row, with the two baseline columns after each compared one
    awk -v header="$header" -v compared="$compared" -v hasBase="$has_base" 'BEGIN {
        n = split(header, h, "|"); split(compared, c, " "); for (i in c) cmp[c[i]] = 1
        line = "|"; align = "|"
        for (i = 1; i <= n; i++) {
            line = line " " h[i] " |"; align = align (i == 1 || h[i] == "Phase" ? "---|" : "--:|")
            if ((i in cmp) && hasBase) { line = line " baseline | change |"; align = align "--:|--:|" }
        }
        print line; print align
    }'
    awk -v base="$baseline" -v keys="$keys" -v formats="$formats" -v compared="$compared" \
        -v hasBase="$has_base" -v header="$header" -v section="$section" -v checked="$checked" \
        -v maxPercent="$MAX_REGRESSION_PERCENT" -v regressions="$TMP/regressions" \
        "$TABLE_AWK" "$baseline" "$current"
}

TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
: > "$TMP/regressions"

echo "# Perf: $NAME"
if [ -n "$BASELINE" ]; then
    echo "Compared with $BASE_URL. :x: marks a regression: worse by more than $MAX_REGRESSION_PERCENT% and by more than 200 ms or 50 MB."
else
    echo "No results of an earlier build to compare with."
fi

for report in "$CURRENT"/target/sova-perf/render-*.txt; do
    [ -f "$report" ] || continue
    render_rows "$report" > "$TMP/render"
    : > "$TMP/render-base"
    for old in "$BASELINE"/target/sova-perf/render-*.txt; do
        if [ -n "$BASELINE" ] && [ -f "$old" ]; then
            render_rows "$old" > "$TMP/render-base"
        fi
    done
    echo "## Render"
    grep '^Snapshot:' "$report" || true
    echo
    table Render "$TMP/render" "$TMP/render-base" 2 "Path|Phase|Median|Min|Max|Allocated" "s s ms ms ms MB" "3 6" "^Direct$"
    echo
    awk '
        /^Library path/ { path = "Library path" }
        /^Direct path/ { path = "Direct path" }
        /^Model retained:/ { retained = ", model retained " $3 " " $4 }
        /^Output:/ { sub(/^Output: /, ""); output[path] = $0 }
        END { print "Library path: " output["Library path"] retained ". Direct path: " output["Direct path"] "." }' "$report"
done

if grep -q '=== Result' "$CURRENT/perf.log" 2>/dev/null; then
    collection_rows "$CURRENT/perf.log" > "$TMP/collection"
    : > "$TMP/collection-base"
    if [ -n "$BASELINE" ] && grep -q '=== Result' "$BASELINE/perf.log" 2>/dev/null; then
        collection_rows "$BASELINE/perf.log" > "$TMP/collection-base"
    fi
    echo "## Collection"
    table Collection "$TMP/collection" "$TMP/collection-base" 1 \
        "Scenario|Admin clients|Avg cycle|Expected|Limit|Slowest|Pre-render|Compressed|Scrape uncompressed|Scrape size" \
        "s s ms ms ms ms ms MB ms MB" "3 7" ""
fi

if [ -s "$TMP/regressions" ]; then
    echo "## Regressions"
    sed 's/^/- /' "$TMP/regressions"
fi
cp "$TMP/regressions" "$REGRESSIONS_FILE"
