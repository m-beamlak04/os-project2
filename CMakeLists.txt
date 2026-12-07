cmake_minimum_required(VERSION 3.28)
project(OperatingSystemsProject2 C)

set(CMAKE_C_STANDARD 11)

# Main producer-consumer program
add_executable(OperatingSystemsProject2 src/main.c)

# Race condition experiment
add_executable(RaceExperiment src/race.c)

# Independent CSV trace checker
add_executable(TraceChecker checker/trace_checker.c)