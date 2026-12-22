# Local pre-delivery checks

The project package was checked with Python 3.12 using the unittest-compatible test suite:
- 12 unit/reference tests passed.
- All Python modules compiled.
- The Compose file was parsed successfully as YAML.
- The independent reference calculation confirmed 1,158 accepted, 30 late, 12 invalid, 100 windows, and 1,200 unique records.

Docker was not available in the packaging environment. The actual full Docker integration, crash test, and end-to-end throughput measurement must be run on the student's Docker Desktop computer using the README commands. The earlier user-run producer logs confirmed 1,200 delivered events and 60.23 events/s at replay speed 60, but this is only a producer measurement.
