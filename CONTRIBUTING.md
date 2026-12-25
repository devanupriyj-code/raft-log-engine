# Contributing to Raft Log Engine

Thank you for your interest in contributing to **Raft Log Engine**!

## Development Prerequisites
- **JDK 21+**
- **Maven 3.9+**

## Build & Verification
This repository compiles strictly with `-Xlint:all -Werror`. Before opening a pull request, run the full test suite across all 6 modules:

```bash
mvn test
```

To test a single module quickly (with its upstream reactor dependencies):
```bash
mvn test -pl storage
mvn test -pl raft -am
mvn test -pl transport -am
mvn test -pl broker -am
mvn test -pl chaos -am
mvn test -pl bench -am
```

## Workflow
1. Pick an open issue (or open a new one to discuss a larger change).
2. Create a descriptive feature/fix branch from `main` (e.g., `issue-10-async-state-machine-applier`).
3. Write tests covering both the happy path and crash/failure invariants (TDD is encouraged).
4. Follow [Conventional Commits](https://www.conventionalcommits.org/) (`feat(raft): ...`, `fix(storage): ...`, `test(transport): ...`, `docs: ...`).
5. Open a Pull Request targeting `main` referencing `Fixes #<issue-number>` and ensure GitHub Actions CI passes.

## Design Guidelines
- Keep `storage` free of external runtime dependencies (pure Java 21 NIO).
- Never hold `RaftNode.lock` across outbound network RPC calls.
- Ensure crash-safety invariants (CRC32 checks, `fsync` barriers, atomic temp-file renames, and directory syncs) are preserved and covered by tests.
