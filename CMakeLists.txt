cmake_minimum_required(VERSION 4.3)
project(OperatingSystemsProject2 C)

set(CMAKE_C_STANDARD 11)

add_executable(OperatingSystemsProject2 src/main.c
        src/race.c)

add_executable(RaceExperiment src/race.c)
