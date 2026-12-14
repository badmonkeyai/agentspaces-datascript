# Changelog

## Unreleased: 0.8.0

Version bump only, no functional changes since 0.6.0 (a test was added). It builds against `agentspaces-clj` 0.8.0.

## 0.6.0 (on Clojars, 2026-11-12)

- PDT 2 phase 2 (srad/agentspaces-pdt2.md group D): the first release. `datascript-conn` puts a
  DataScript database on a `db` ref: the CID storage adapter, the tail, folds, a lazy restore,
  the datom merge, and a listener report for a head another member writes.
- PDT 2 phase 2 gate: a transaction brings the conn to the ref's newest head first; one that another
  writer overtakes is refused on a linear ref (`:agentspaces.datascript/moved`) and merged by datoms on
  a multi ref, where it used to be laid over the new head with its entity ids reused.
- The README's "Query with Datalog" part shows `d/q` (a join, `:in` bindings, an aggregate with
  `:with`) and `d/pull` on a conn; `query_test` runs those forms on a second member and checks
  that a lookup reads under a tenth of a folded database's index nodes.
