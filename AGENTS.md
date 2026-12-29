## CasketDB performance measurements

- Run benchmarks and performance profiles only on a Microsoft Azure VM approved for benchmarking. If access is unavailable, pause measurements and ask for access. Do not fall back to the laptop, WSL2 or a generic CI runner.
- Local builds, correctness tests and analysis of existing results are fine. Do not create, start or resize billable resources without approval.
- Follow the [benchmark methodology](docs/benchmarks.md#methodology-notes). Establish noise with an A/A pilot before comparing builds. Keep Azure results separate from historical measurements.
