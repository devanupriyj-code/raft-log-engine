# Raft Log Engine

A distributed, fault-tolerant, append-only log replication engine built from scratch in **Java 21** using the **Raft consensus algorithm**.

## Project Roadmap
- **Phase 1 (Complete):** Crash-safe segmented Write-Ahead Log (`storage`) using pure Java NIO (`FileChannel`, `ByteBuffer`, `CRC32`, `fsync`).
- **Phase 2 (Complete):** Multi-node Raft consensus (`raft`), gRPC + Protobuf transport (`transport`), and client broker API (`broker`).
- **Phase 3 (Planned):** Log compaction/snapshots, deterministic chaos testing (`chaos`), JFR/JMH profiling & batching (`bench`), Docker Compose cluster, and CI.

## Quick Start
Requires JDK 21+ and Maven 3.9+.

```bash
mvn test
```

## Documentation
- [Phase 1 Design Document](docs/design.md)
- [Complete Code & Function Reference](docs/code-reference.md)
