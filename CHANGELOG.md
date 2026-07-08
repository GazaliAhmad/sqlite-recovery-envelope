## v0.1.1

- aligned the SQLite reservoir startup pattern more closely with `C:\dev\causal-order-monitor` by normalizing database paths and improving local-filesystem guidance in startup errors
- updated the Phase 1 contract scripts to use OS temp workspaces created with `mkdtempSync(join(tmpdir(), ...))` instead of depending on repo-local SQLite test paths
- tightened the README examples so they match the current shipped API precisely, including explicit `.pumpReplay()` usage and the exported config/bootstrap helpers

## v0.1.0

- completed the Phase 1 storage/bootstrap foundation for `sqlite-recovery-envelope`
- added validated config resolution, file/env config loading, and stricter reservoir startup checks
- added a native `node:sqlite` reservoir contract and Phase 1 validation scripts

## v0.0.2

- aligned the scaffold docs with the authoritative architectural specification in `.local/tech-specs.md`
- rewrote the package story around a topology-agnostic monitor core with pluggable adapters
- clarified that domain-specific "keep watch" integrations should sit on top of the generic runtime instead of shaping the core API

## v0.0.1

- scaffolded the initial npm package metadata for `sqlite-recovery-envelope`
- established a minimal TypeScript build surface
- documented the package as a domain-agnostic, zero-dependency ingress recovery proxy while the runtime API is being designed
