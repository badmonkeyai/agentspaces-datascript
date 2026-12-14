# agentspaces-datascript

A DataScript database on an AgentSpaces persistent ref (SPEC annex H). The
three indexes of the database live as content-addressed `dn` nodes under a `db` root, the newest
transactions ride on the head as a tail, and every member of the group reads the same database.
A restarted peer reads the head's root and its tail, and each query reads only the index nodes on
its path, so the database needs no replay to come back.

The library sits beside `agentspaces-clj` so that `agentspaces-clj`
pins neither DataScript nor `persistent-sorted-set`.

## Setup

```clojure
{:deps {ai.badmonkey.agentspaces/agentspaces-datascript {:mvn/version "0.6.0"}}}
```

The library brings DataScript 1.8.1, `persistent-sorted-set` 0.3.2, `agentspaces-clj`, and
`agentspaces-pdt`. Until the release reaches Clojars, run `mvn install` in `agentspaces/`,
`clojure -T:build install` in `agentspaces-clj/`, and `clojure -T:build install` here.

## Use

```clojure
(require '[agentspaces.fleet :as fleet]
         '[agentspaces.datascript :as pdt-ds]
         '[datascript.core :as d])

(def system (fleet/start {:bind "127.0.0.1:7811" :pdt {:store {:kind :pack}}
                          :group {:name "lab" :founding "lab-v1" :spaces []}}))

(def conn (pdt-ds/datascript-conn system "pdt" "graph"
                                  {:person/email {:db/unique :db.unique/identity}}))

(d/transact! conn [{:person/name "Ada" :person/email "ada@example.org"}])
(:person/name (d/entity @conn [:person/email "ada@example.org"]))   ; on every member
```

- `d/transact!` writes the next head. A transaction's datoms join the tail, which the head carries
  inline while it fits; past 128 tail datoms, or 30 s after the last fold, the conn folds the
  tail into the indexes and writes only the dirty paths.
- Every head is `PRef` version 2 of kind `db`. A level-1 reader ignores such a head under its
  version rule.
- The ref is linear (one writer at a time through a take) unless the facade configures
  `:pdt {:refs {"graph" {:mode :multi}}}`. Two heads of a multi ref meet in the datom merge
  (`agentspaces.datascript.merge`): the union of both heads' changes since their common base,
  with a cardinality-one clash settled on the later head's value and raised as a `PConflict`.
- A transaction first brings the conn to the newest head its ref holds. When another writer moves
  the ref between that read and the write, a linear conn refuses the transaction with an `ex-info`
  whose data holds `:agentspaces.datascript/moved`, holds the new head, and leaves the retry to the
  caller, since DataScript computed the transaction's entity ids over the older database. A multi
  conn merges such a transaction with the new head by datoms instead, its own values winning.
- A head another member writes replaces the conn's database, and `d/listen!` callbacks hear it as
  a report whose `:tx-data` is the change and whose `:tx-meta` names the root under
  `:agentspaces.datascript/remote`.
- `(pdt-ds/fold! conn)` folds now; `(pdt-ds/stats conn)` returns the node reads, the root, and
  the tail length; `(pdt-ds/close! conn)` stops the fold timer and the watch.

Options of `datascript-conn`:

| Key | Default | Meaning |
|---|---|---|
| `:fold-every` | `"30s"` | The longest a non-empty tail waits for a fold |
| `:instant` | `:date` | The Java type an instant reads back as: `:date` or `:instant` |
| `:await-head` | none | How long the open waits for a head of the ref to arrive |

### Query with Datalog

`@conn` is a DataScript database, so `d/q`, `d/pull` and `d/entity` work on it on every member.
The ref `graph` above already holds datoms under its own schema, and a conn refuses a ref whose
root carries another schema, so these examples open a new ref, `teams`, with a team schema and
four people:

```clojure
(def conn (pdt-ds/datascript-conn system "pdt" "teams"
                                  {:person/email {:db/unique :db.unique/identity}
                                   :person/team  {:db/valueType :db.type/ref}
                                   :team/name    {:db/unique :db.unique/identity}}))

(d/transact! conn
  [{:db/id "engines" :team/name "Engines"}
   {:db/id "looms" :team/name "Looms"}
   {:person/name "Ada" :person/email "ada@example.org" :person/team "engines" :person/age 36}
   {:person/name "Charles" :person/email "charles@example.org" :person/team "engines" :person/age 45}
   {:person/name "Grace" :person/email "grace@example.org" :person/team "looms" :person/age 52}
   {:person/name "Alan" :person/email "alan@example.org" :person/team "looms" :person/age 36}])

;; a join: the people of one team
(d/q '[:find ?name
       :where [?t :team/name "Engines"]
              [?p :person/team ?t]
              [?p :person/name ?name]]
     @conn)
;; => #{["Ada"] ["Charles"]}

;; inputs: a collection of teams and a minimum age
(d/q '[:find ?name ?team
       :in $ [?team ...] ?min-age
       :where [?t :team/name ?team]
              [?p :person/team ?t]
              [?p :person/age ?age]
              [(>= ?age ?min-age)]
              [?p :person/name ?name]]
     @conn ["Engines" "Looms"] 40)
;; => #{["Charles" "Engines"] ["Grace" "Looms"]}

;; aggregates, and :with ?p so that Ada's and Alan's 36 both count
(d/q '[:find (sum ?age) . :with ?p :where [?p :person/age ?age]] @conn)
;; => 169

;; a pull pattern
(d/pull @conn [:person/name {:person/team [:team/name]}] [:person/email "ada@example.org"])
;; => {:person/name "Ada", :person/team {:team/name "Engines"}}
```

A query reads only the index nodes on its path, and `(:reads (pdt-ds/stats conn))` counts them:
in one run of `query_test`, a lookup by email over 8,018 folded datoms read 4 of the database's 311
index nodes.

## Values

A datom's attribute travels as its keyword's print form, so a string attribute has no form and
the conn refuses it. A value is an integer, text, keyword, boolean, byte array, float, UUID,
instant (`java.util.Date` or `java.time.Instant`, kept to the millisecond), or big integer. A
text or byte value above 1 KiB leaves its node as a spilled value. A string that starts with a
colon or a backslash reads back as the same string.

## Test

```
clojure -M:test
```

`storage_test` counts the nodes a fold writes and a restore reads, round-trips every value form,
and reads the `pdt_db_sample` golden vector that Java wrote; `merge_test` merges two heads;
`datascript_test` runs two and three peers over TCP, with a restart over a pack store;
`query_test` runs the Datalog examples above on a second member and counts a query's node reads.
