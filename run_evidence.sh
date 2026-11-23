#!/usr/bin/env bash

# Runs the required tests for both synchronization modes.
# Saves each run's configuration, output, trace, checker result, and exit statuses as evidence for Project 2.

set -u

PROGRAM="./build-linux/OperatingSystemsProject2"
CHECKER="./build-linux/TraceChecker"

# Runs one test and saves its results in a separate folder.
run_test() {
    local mode="$1"
    local config="$2"
    local folder="$3"

    mkdir -p "$folder"
    cp "$config" "$folder/config.txt"

    echo "Running $mode: $config"

    # Remove the previous trace so it cannot be mistaken for a new one.
    rm -f events.csv

    "$PROGRAM" "$mode" "$config" > "$folder/summary.txt" 2>&1
    local program_status=$?

    echo "$program_status" > "$folder/program_exit.txt"

    # Only check the trace if the program finished successfully and generated an events.csv file.
    if [ "$program_status" -eq 0 ] && [ -f events.csv ]; then
        cp events.csv "$folder/events.csv"

        "$CHECKER" "$config" > "$folder/checker.txt" 2>&1
        echo "$?" > "$folder/checker_exit.txt"
    else
        echo "Program failed or events.csv missing" > "$folder/checker.txt"
        echo "NOT_RUN" > "$folder/checker_exit.txt"
    fi
}

# Test both modes, including five stress runs per mode.
for mode in cv sem; do
    for name in public zero_jobs tiny_buffer few_jobs personal; do
        run_test "$mode" "configuration/$name.txt" "traces/$mode/$name"
    done

    for run in 1 2 3 4 5; do
        run_test "$mode" configuration/stress.txt "traces/$mode/stress/run$run"
    done
done

echo "Evidence collection complete."