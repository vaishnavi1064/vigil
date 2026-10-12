"""Stage 2: score exported runs with every detector, offline.

Runs on Explorer without Kafka or Flink: everything it reads is in a run directory
(`vigil.pifa.export`), and nothing it reads is evaluation-only. Each detector sees the
pipeline's delivered streams at its own input level (ADR-063); thresholds are calibrated on
the clean reference run only (ADR-067).
"""
