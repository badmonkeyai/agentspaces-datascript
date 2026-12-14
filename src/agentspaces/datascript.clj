;; Copyright 2026 Bad Monkey, Inc.
;;
;; Licensed under the Apache License, Version 2.0 (the "License");
;; you may not use this file except in compliance with the License.
;; You may obtain a copy of the License at
;;
;;      https://www.apache.org/licenses/LICENSE-2.0
;;
;; Unless required by applicable law or agreed to in writing, software
;; distributed under the License is distributed on an "AS IS" BASIS,
;; WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
;; See the License for the specific language governing permissions and
;; limitations under the License.


(ns agentspaces.datascript
  "A DataScript database on a persistent ref (PDT 2 phase 2, group D;
  srad/agentspaces-pdt2.md §3.1). `datascript-conn` returns a DataScript conn
  whose `d/transact!` goes through a `db` ref of the system's ref space, so the
  database survives a restart and every member of the group reads it:

      (def conn (pdt-ds/datascript-conn system \"pdt\" \"graph\" schema {}))
      (d/transact! conn [{:person/name \"Ada\"}])   ; writes a head
      (d/q '[:find ?n :where [_ :person/name ?n]] @conn)

  - A transaction's `tx-data` joins the tail, a `dn` node that the head carries
    inline while it fits; past 128 tail datoms, or `:fold-every` (30 s) after
    the last fold, the conn folds instead: the adapter writes the dirty paths
    of the three indexes and the next head names a root with no tail (P2-D-03).
  - Every head is `PRef.v` 2 of kind `db`; the ref is linear unless the
    facade's `:pdt {:refs {name {:mode :multi}}}` says otherwise, and two heads
    of a multi ref meet in the datom merge of `agentspaces.datascript.merge`.
  - Opening reads the head's root, and its tail when it has one, and nothing
    else; a query reads the index nodes on its path (P2-D-04, P2-D-05).
  - A transaction first brings the conn to the newest head its ref holds; when
    another writer moves the ref before the write, a linear conn refuses the
    transaction (ex-data `::moved`) and holds the new head, and a multi conn
    merges the transaction with it by datoms.
  - A head another member writes replaces the conn's database, and the conn's
    listeners hear it as a report whose `:tx-data` is the change and whose
    `:tx-meta` names the root under `:agentspaces.datascript/remote`.

  Options: `:fold-every` (a duration, \"30s\"), `:instant` (`:date`, the
  default, or `:instant`: the Java type an instant reads back as), and
  `:await-head` (a duration to wait at open for a head of the ref to arrive;
  none by default)."
  (:require [agentspaces.core :as core]
            [agentspaces.datascript.merge :as merge]
            [agentspaces.datascript.storage :as storage]
            [datascript.db :as db])
  (:import (ai.badmonkey.agentspaces.agent.pdt PRef)
           (ai.badmonkey.agentspaces.api.space Subscription)
           (ai.badmonkey.agentspaces.pdt Pdt)
           (ai.badmonkey.agentspaces.pdt.refs Ref)
           (ai.badmonkey.agentspaces.pdt.values Merge$Resolver PDb PDb$Changes)
           (java.util.concurrent Executors ScheduledExecutorService ThreadFactory TimeUnit)
           (java.util.concurrent.atomic AtomicLong)
           (java.util.function Consumer UnaryOperator)))

(set! *warn-on-reflection* true)

(declare follow!)

;; A swap, which is how `d/transact!` applies a transaction, first brings the
;; conn to the newest head its ref holds, so the transaction's new entities
;; take ids after that head's.
(deftype DbConn [^Ref ref inner state ^AtomicLong reads ^ScheduledExecutorService executor subscription opts]
  clojure.lang.IDeref
  (deref [_] (:db @inner))
  clojure.lang.IAtom
  (swap [this f] (follow! this) (:db (swap! inner update :db f)))
  (swap [this f x] (follow! this) (:db (swap! inner update :db f x)))
  (swap [this f x y] (follow! this) (:db (swap! inner update :db f x y)))
  (swap [this f x y args] (follow! this) (:db (swap! inner (fn [m] (assoc m :db (apply f (:db m) x y args))))))
  (compareAndSet [_ old new]
    (let [current @inner]
      (and (identical? (:db current) old) (compare-and-set! inner current (assoc current :db new)))))
  (reset [_ v] (:db (swap! inner assoc :db v)))
  clojure.lang.ILookup
  (valAt [this k] (.valAt this k nil))
  ;; DataScript's listen!, unlisten! and transact! reach the listeners through (:atom conn)
  (valAt [_ k not-found] (if (= :atom k) inner not-found))
  Object
  (toString [_] (str "#pdt/datascript[" (.name ref) " " (:root @state) "]")))

(defmethod print-method DbConn [^DbConn c ^java.io.Writer w]
  (.write w (str c)))

(defn- millis ^long [d]
  (.toMillis ^java.time.Duration (core/duration d)))

(defn- notify-listeners! [^DbConn conn report]
  (doseq [[_ callback] (:listeners @(.-inner conn))]
    (callback report)))

(defn- remote-report
  "The listener report of the changes a head another writer wrote brought."
  [^DbConn conn before after ^PDb$Changes changes root]
  (let [instant (:instant (.-opts conn))]
    (db/map->TxReport {:db-before before :db-after after
                       :tx-data (mapv #(storage/datom->clj % instant) (concat (.retracted changes) (.added changes)))
                       :tx-meta {::remote root}})))

(defn- adopt!
  "Puts the conn on `pdb`, a version of its ref: the conn's database becomes the
  version's, and when the version is not the one the conn last wrote or read,
  the listeners hear what changed since that one."
  [^DbConn conn ^PDb pdb]
  (let [^PDb previous (:pdb @(.-state conn))
        before @conn
        {:keys [db tail]} (storage/restore pdb (.-reads conn) (.-opts conn))]
    (swap! (.-inner conn) assoc :db db)
    (reset! (.-state conn) {:root (.root pdb) :tail tail :folded-at (System/currentTimeMillis) :pdb pdb})
    (when-not (= (.root previous) (.root pdb))
      (notify-listeners! conn (remote-report conn before db (.changesSince pdb previous) (.root pdb))))))

(def ^:private latest-wins
  "The resolver of a merge a conn makes itself: the transaction that landed last keeps its value."
  (reify Merge$Resolver
    (resolve [_ _ _ _ theirs] theirs)))

(defn- over-moved-head
  "The version a write puts on a head the conn has not read, which the take or
  the multi read hands back when another writer moved the ref meanwhile. A fold
  (no datoms) folds that head. A transaction DataScript computed over the older
  database would reuse the head's entity and transaction ids, so a linear conn
  puts the head back unchanged and `write!` refuses the transaction, and a
  multi conn merges it
  with the head by datoms over the version it was computed on (P2-D-06), the
  transaction's values winning."
  [^DbConn conn ^PDb current tx-data tail produced]
  (let [{:keys [^PDb pdb]} @(.-state conn)]
    (cond
      (empty? tx-data)
      (let [{:keys [db]} (storage/restore current (.-reads conn) (.-opts conn))]
        (vreset! produced {:db db :tail [] :folded true})
        (storage/persist current db [] true))

      (= PRef/MODE_LINEAR (.mode ^Ref (.-ref conn)))
      (do (vreset! produced {:moved true})
          current)

      :else
      (let [mine (storage/persist pdb (:db @(.-inner conn)) tail false)
            merged (merge/merge-heads current pdb mine latest-wins (:instant (.-opts conn)))]
        (vreset! produced {:db (:db (storage/restore merged (.-reads conn) (.-opts conn))) :tail [] :folded true
                           :heard [mine merged]})
        merged))))

(defn- resync!
  "Puts the conn back on the ref's current head, after a write that failed."
  [^DbConn conn]
  (adopt! conn (.deref ^Ref (.-ref conn))))

(defn- write!
  "Writes the conn's database as the ref's next head: the transaction's datoms
  join the tail, or the conn folds when the tail passes the branching factor,
  the fold is due, or `force-fold?`. The take or the multi read may hand back a
  head this conn has not read; `over-moved-head` says what the write does then."
  [^DbConn conn tx-data force-fold?]
  (let [{:keys [root tail folded-at]} @(.-state conn)
        now (System/currentTimeMillis)
        tail' (into tail tx-data)
        fold? (or force-fold? (> (count tail') storage/branching)
                  (>= (- now (long folded-at)) (long (:fold-every-ms (.-opts conn)))))
        produced (volatile! nil)]
    (try
      (let [^PDb written (.swap ^Ref (.-ref conn)
                                (reify UnaryOperator
                                  (apply [_ current]
                                    (let [^PDb current current]
                                      (if (= root (.root current))
                                        (let [db (:db @(.-inner conn))]
                                          (vreset! produced {:db db :tail (if fold? [] tail') :folded fold?})
                                          (storage/persist current db tail' fold?))
                                        (over-moved-head conn current tx-data tail' produced))))))
            {:keys [db folded heard moved]} @produced
            before @conn]
        (when moved
          (adopt! conn written)
          (throw (ex-info "another writer moved the db ref past the database this transaction was computed on; the conn now holds the new head, so transact again"
                          {::moved (.root written)})))
        (swap! (.-inner conn) assoc :db db)
        (reset! (.-state conn) {:root (.root written) :tail (:tail @produced)
                                :folded-at (if folded now folded-at) :pdb written})
        (when-let [[^PDb mine ^PDb merged] heard]
          (notify-listeners! conn (remote-report conn before db (.changesSince merged mine) (.root merged)))))
      (catch Throwable t
        (resync! conn)
        (throw t)))))

(defn- follow!
  "Takes the ref's value when another member moved it: the conn's database
  becomes the value's, and the listeners hear the change. The value is read
  again here, since a watch may deliver a head this conn already replaced."
  [^DbConn conn]
  (locking conn
    (let [^PDb pdb (.deref ^Ref (.-ref conn))]
      (when-not (= (:root @(.-state conn)) (.root pdb))
        (adopt! conn pdb)))))

(defn fold!
  "Folds the conn's tail into its indexes now and writes the head; a no-op
  when the tail is empty. Returns the root written, or nil."
  [^DbConn conn]
  (locking conn
    (when (seq (:tail @(.-state conn)))
      (write! conn [] true)
      (:root @(.-state conn)))))

(defn- adopt-schema
  "The database under the conn's schema: an empty database takes it; one with
  datoms must already carry it, since a new schema can change what AVET holds."
  [db schema]
  (cond
    (= (:schema db) schema) db
    (zero? (:max-eid db)) (db/with-schema db schema)
    :else (throw (ex-info "the db ref holds another schema; open it with the schema its root carries"
                          {:stored (:schema db) :given schema}))))

(defn- daemon-executor ^ScheduledExecutorService [name]
  (Executors/newSingleThreadScheduledExecutor
   (reify ThreadFactory
     (newThread [_ r] (doto (Thread. ^Runnable r ^String name) (.setDaemon true))))))

(defn- await-head [^Ref ref wait-ms]
  (let [deadline (+ (System/currentTimeMillis) (long wait-ms))]
    (loop []
      (when (and (empty? (.heads (.heads ref))) (< (System/currentTimeMillis) deadline))
        (Thread/sleep 50)
        (recur)))))

(defn datascript-conn
  "A DataScript conn on the `db` ref `name` of the system's ref space `space`
  (P2-D-03): the system must be a `fleet/start` system with `:pdt`, whose ref
  space is `space`. `schema` is DataScript's schema; see the namespace doc for
  `opts`. Close it with `close!`."
  ([system space name schema] (datascript-conn system space name schema {}))
  ([system space name schema {:keys [fold-every instant] wait :await-head :or {fold-every "30s" instant :date}}]
   (let [configured (:pdt-space-name system)
         ^Pdt pdt (or (:pdt system)
                      (throw (ex-info "no persistent data trees: start the peer with {:pdt true}" {:keys (keys system)})))]
     (when (and configured (not= (str space) configured))
       (throw (ex-info (str "the ref space of this system is '" configured "'") {:space space})))
     (let [opts {:instant instant :fold-every-ms (millis fold-every)}
           ref (.dbRef pdt (str name) (merge/db-merge instant))
           _ (when wait (await-head ref (millis wait)))
           ^PDb pdb (.deref ref)
           reads (AtomicLong.)
           {:keys [db tail]} (storage/restore pdb reads opts)
           executor (daemon-executor (str "agentspaces-datascript-" name))
           conn (DbConn. ref (atom {:db (adopt-schema db schema) :listeners {}})
                         (atom {:root (.root pdb) :tail tail :folded-at (System/currentTimeMillis) :pdb pdb})
                         reads executor (atom nil) opts)]
       (swap! (.-inner conn) assoc-in [:listeners ::ref]
              (fn [{:keys [tx-data tx-meta]}]
                (when (and (seq tx-data) (not (::remote tx-meta)))
                  (write! conn tx-data false))))
       (reset! (.-subscription conn)
               (.watch ref (reify Consumer
                             (accept [_ _]
                               (.execute executor #(follow! conn))))))
       (let [every (:fold-every-ms opts)]
         (.scheduleWithFixedDelay executor
                                  #(try
                                     (locking conn
                                       (let [{:keys [tail folded-at]} @(.-state conn)]
                                         (when (and (seq tail) (>= (- (System/currentTimeMillis) (long folded-at)) (long every)))
                                           (write! conn [] true))))
                                     (catch Throwable _))
                                  every every TimeUnit/MILLISECONDS))
       conn))))

(defn stats
  "The conn's counters: :reads (every node it read: roots, tails, and index
  nodes), :root, and :tail (the datoms not yet folded)."
  [^DbConn conn]
  (let [{:keys [root tail]} @(.-state conn)]
    {:reads (.get ^AtomicLong (.-reads conn)) :root root :tail (count tail)}))

(defn close!
  "Stops the conn's fold timer and its watch of the ref; the database stays in
  the ref."
  [^DbConn conn]
  (.shutdownNow ^ScheduledExecutorService (.-executor conn))
  (when-let [^Subscription s @(.-subscription conn)]
    (try (.close s) (catch Exception _)))
  (swap! (.-inner conn) update :listeners dissoc ::ref)
  nil)
