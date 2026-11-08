Day 7 - Pthread Smoke Test

Environment:
Language: C
Compiler: Apple Clang (cc)
Platform: macOS
IDE: CLion

Build command (from project root):
cc -Wall -Wextra -pthread evidence/day7/smoke_test/smoke_test.c -o evidence/day7/smoke_test/smoke_test

Run command (from project root):
./evidence/day7/smoke_test/smoke_test

Expected output:
Worker 0: Working!
Worker 1: Working!
Main: Both workers finished!

Note: The order of the worker messages may vary because the threads run concurrently.