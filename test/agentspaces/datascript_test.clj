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


(ns agentspaces.datascript-test
  "PDT 2 phase 2, P2-D-03 and P2-D-05 (srad/agentspaces-pdt2.md §3.1.3): a conn's
  `d/transact!` writes a version 2 head of kind `db` that another member reads,
  with the tail inline until a fold; a peer restarted over its pack store
  restores from the head and answers its first query after fewer than 20 node reads."
  (:require [agentspaces.datascript :as pdt-ds]
            [agentspaces.fleet :as fleet]
            [clojure.test :refer [deftest is testing]]
            [datascript.core :as d])
  (:import (ai.badmonkey.agentspaces.agent.pdt PRef)
           (ai.badmonkey.agentspaces.api.space Lease Matchers Space Space$Entry SpaceEvent SpaceEvent$Kind SpaceListener Template)
           (ai.badmonkey.agentspaces.peering.gossip GossipBus$RumorHandler)
           (ai.badmonkey.agentspaces.peering.node GroupRuntime)
           (ai.badmonkey.agentspaces.space.replicated ReplicatedSpace)
           (java.time Duration)
           (java.net ServerSocket)
           (java.nio.file Files)))

(defn- free-port []
  (with-open [socket (ServerSocket. 0)]
    (.getLocalPort socket)))

(defn- await-truthy [timeout-ms f]
  (let [deadline (+ (System/nanoTime) (* timeout-ms 1000000))]
    (loop []
      (or (f)
          (when (< (System/nanoTime) deadline)
            (Thread/sleep 100)
            (recur))))))

(defn- temp-dir [label]
  (str (Files/createTempDirectory label (make-array java.nio.file.attribute.FileAttribute 0))))

(defn- config [group port seed-port store]
  {:bind (str "127.0.0.1:" port)
   :tick "100ms"
   :content {:escalate-above "256KiB" :piece-size "64KiB"
             :store {:backends [:memory]}}
   :pdt {:space "pdt" :store store :load-timeout "20s" :collect-every "0ms"}
   :group {:name group
           :founding (str group "-v1")
           :seeds (if seed-port [(str "127.0.0.1:" seed-port)] [])
           :membership-tuning {:ttl "30s" :probe "2s" :indirect 2}
           :spaces [{:name "work" :settle "150ms"}]}})

(def schema {:person/name {:db/index true}
             :person/email {:db/unique :db.unique/identity}})

(defn- heads [system name]
  (mapv #(.value ^Space$Entry %)
        (.readAllEntries ^Space (:pdt-space system)
                         (.whereTag (Template/of PRef) PRef/NAME_TAG (Matchers/eq name)) 64)))

(deftest a-transaction-reaches-the-other-member-and-a-fold-follows-the-tail
  (let [port-a (free-port) port-b (free-port)
        a (fleet/start (config "ds-conn" port-a nil {:kind :memory}))
        b (fleet/start (config "ds-conn" port-b port-a {:kind :memory}))]
    (try
      (is (await-truthy 10000 #(= 1 (count (.allMembers (.membership (:runtime b)))))))
      (let [conn-a (pdt-ds/datascript-conn a "pdt" "graph" schema)
            conn-b (pdt-ds/datascript-conn b "pdt" "graph" schema)
            heard (atom [])]
        (d/listen! conn-b :test #(swap! heard conj %))
        (testing "a transaction writes a version 2 linear head with its tail inline"
          (d/transact! conn-a [{:person/name "Ada" :person/email "ada@example.org"}])
          (is (= "Ada" (:person/name (d/entity @conn-a [:person/email "ada@example.org"]))))
          (let [[head] (heads a "graph")]
            (is (= PRef/VERSION_2 (.v ^PRef head)) "rule 8")
            (is (= PRef/KIND_DB (.kind ^PRef head)))
            (is (= PRef/MODE_LINEAR (.mode ^PRef head)) "decision 4")
            (is (seq (.nodes ^PRef head)) "the tail and the root ride on the head"))
          (is (= 2 (:tail (pdt-ds/stats conn-a)))))
        (testing "the other member reads it and its listeners hear the change"
          (is (await-truthy 20000 #(= "Ada" (:person/name (d/entity @conn-b [:person/email "ada@example.org"])))))
          (is (await-truthy 5000 #(seq @heard)))
          (is (some (fn [r] (some #(= "Ada" (:v %)) (:tx-data r))) @heard))
          (is (every? #(:agentspaces.datascript/remote (:tx-meta %)) @heard)))
        (testing "past 128 tail datoms the conn folds and the tail empties"
          (d/transact! conn-a (for [i (range 70)] {:person/name (str "p" i) :person/email (str "p" i "@example.org")}))
          (is (zero? (:tail (pdt-ds/stats conn-a))))
          (is (await-truthy 20000 #(= 71 (count (d/datoms @conn-b :avet :person/email))))))
        (testing "the other member writes and the first reads it"
          (d/transact! conn-b [{:person/name "Grace" :person/email "grace@example.org"}])
          (is (await-truthy 20000 #(= "Grace" (:person/name (d/entity @conn-a [:person/email "grace@example.org"])))))
          (is (= 1 (count (heads a "graph"))) "one head at a time"))
        (pdt-ds/close! conn-a)
        (pdt-ds/close! conn-b))
      (finally (fleet/stop! b) (fleet/stop! a)))))

(deftest a-restarted-peer-restores-from-the-head-and-applies-only-the-tail
  (let [port-a (free-port) port-b (free-port) port-c (free-port)
        dir (temp-dir "ds-restart")
        a (fleet/start (config "ds-restart" port-a nil {:kind :pack :path dir}))
        b (fleet/start (config "ds-restart" port-b port-a {:kind :memory}))]
    (try
      (is (await-truthy 10000 #(= 1 (count (.allMembers (.membership (:runtime b)))))))
      (let [conn (pdt-ds/datascript-conn a "pdt" "graph" schema)]
        (doseq [batch (partition 50 (range 2500))]
          (d/transact! conn (for [i batch] {:person/name (str "person " i) :person/email (str "p" i "@example.org")
                                            :person/age i :person/city "Lisbon"})))
        (d/transact! conn [{:person/name "last" :person/email "last@example.org"}])
        (is (= 10002 (count (d/datoms @conn :eavt))))
        (is (pos? (:tail (pdt-ds/stats conn))) "the last transaction stays in the tail")
        (let [root (:root (pdt-ds/stats conn))]
          (is (await-truthy 30000 #(= [root] (mapv (fn [^PRef h] (.root h)) (heads b "graph"))))))
        (pdt-ds/close! conn))
      (fleet/stop! a)
      (let [again (fleet/start (config "ds-restart" port-c port-b {:kind :pack :path dir}))]
        (try
          (let [conn (pdt-ds/datascript-conn again "pdt" "graph" schema {:await-head "30s"})
                opened (:reads (pdt-ds/stats conn))]
            (is (pos? opened) "the conn read the tail and applied it along the paths its datoms take")
            (is (= "person 1234" (:person/name (d/entity @conn [:person/email "p1234@example.org"]))))
            (is (= 1 (:person/age (d/entity @conn 2))))
            (is (< (:reads (pdt-ds/stats conn)) 20)
                (str "P2-D-05: fewer than 20 node reads before the first answers; read " (:reads (pdt-ds/stats conn))))
            (println "P2-D-05:" opened "node reads to open (the tail and its paths)," (:reads (pdt-ds/stats conn))
                     "after the first two answers, over 10,002 datoms")
            (is (= "last" (:person/name (d/entity @conn [:person/email "last@example.org"]))))
            (pdt-ds/close! conn))
          (finally (fleet/stop! again))))
      (finally (fleet/stop! b)))))

(deftest two-writers-of-a-multi-ref-converge-on-one-merged-database
  (let [port-a (free-port) port-b (free-port)
        multi (fn [port seed] (assoc-in (config "ds-multi" port seed {:kind :memory}) [:pdt :refs] {"graph" {:mode :multi}}))
        a (fleet/start (multi port-a nil))
        b (fleet/start (multi port-b port-a))]
    (try
      (is (await-truthy 10000 #(= 1 (count (.allMembers (.membership (:runtime b)))))))
      (let [conn-a (pdt-ds/datascript-conn a "pdt" "graph" schema)
            conn-b (pdt-ds/datascript-conn b "pdt" "graph" schema)]
        (d/transact! conn-a [{:db/id 1 :person/name "Ada"}])
        (is (await-truthy 20000 #(= "Ada" (:person/name (d/entity @conn-b 1)))))
        (let [wa (future (d/transact! conn-a [{:db/id 100 :person/name "from a"} [:db/add 1 :person/name "Ada A."]]))
              wb (future (d/transact! conn-b [{:db/id 200 :person/name "from b"} [:db/add 1 :person/name "Ada B."]]))]
          @wa @wb)
        (is (await-truthy 30000 #(and (= "from b" (:person/name (d/entity @conn-a 200)))
                                      (= "from a" (:person/name (d/entity @conn-b 100)))
                                      (= (:root (pdt-ds/stats conn-a)) (:root (pdt-ds/stats conn-b)))))
            "P2-D-06: both members hold every assertion and one root")
        (is (= (:person/name (d/entity @conn-a 1)) (:person/name (d/entity @conn-b 1)))
            "the cardinality-one clash settles one way on both")
        (pdt-ds/close! conn-a)
        (pdt-ds/close! conn-b))
      (finally (fleet/stop! b) (fleet/stop! a)))))

(defn- without-follow
  "Runs `f` with the conns' watch handling switched off, so a conn keeps the head it last read."
  [f]
  (with-redefs-fn {#'agentspaces.datascript/follow! (fn [_] nil)} f))

(deftest a-transaction-lands-on-the-newest-head-the-conn-holds
  ;; PDT 2 phase 2 gate, P2-D-03: a conn that has not yet heard another conn's head still transacts over it,
  ;; so a new entity takes the next free id
  (let [a (fleet/start (config "ds-sync" (free-port) nil {:kind :memory}))]
    (try
      (let [conn-a (pdt-ds/datascript-conn a "pdt" "graph" schema)
            conn-b (pdt-ds/datascript-conn a "pdt" "graph" schema)
            gate (java.util.concurrent.CountDownLatch. 1)]
        ;; conn-b's watch work waits behind this task, so only the transaction itself can bring it to the head
        (.execute ^java.util.concurrent.ExecutorService (.-executor conn-b) #(.await gate))
        (d/transact! conn-a [{:person/name "Ada" :person/email "ada@example.org"}])
        (let [report (d/transact! conn-b [{:db/id "g" :person/name "Grace" :person/email "grace@example.org"}])]
          (is (= 2 (get (:tempids report) "g")) "Grace takes the id after Ada's"))
        (.countDown gate)
        (is (= ["Ada"] (mapv :v (d/datoms @conn-b :eavt 1 :person/name))))
        (pdt-ds/close! conn-a)
        (pdt-ds/close! conn-b))
      (finally (fleet/stop! a)))))

(deftest a-linear-transaction-over-a-head-it-never-read-is-refused-and-the-conn-moves-to-it
  ;; PDT 2 phase 2 gate, P2-D-03: a transaction DataScript computed over an older database would reuse the
  ;; entity and transaction ids of the head's own; the linear conn refuses it, holds the head, and transacts again
  (let [a (fleet/start (config "ds-moved" (free-port) nil {:kind :memory}))]
    (try
      (let [conn-a (pdt-ds/datascript-conn a "pdt" "graph" schema)
            conn-b (pdt-ds/datascript-conn a "pdt" "graph" schema)]
        (without-follow
         (fn []
           (d/transact! conn-a [{:person/name "Ada" :person/email "ada@example.org"}])
           (let [refused (try (d/transact! conn-b [{:person/name "Grace" :person/email "grace@example.org"}]) nil
                              (catch clojure.lang.ExceptionInfo e e))]
             (is (some? refused) "the transaction was computed over a database the head has left")
             (is (contains? (ex-data refused) :agentspaces.datascript/moved)))
           (is (= "Ada" (:person/name (d/entity @conn-b 1))) "the conn now holds the head")
           (d/transact! conn-b [{:person/name "Grace" :person/email "grace@example.org"}])))
        ;; a conn opened now reads the head as written, since conn-a heard it while its watch was off
        (let [conn-c (pdt-ds/datascript-conn a "pdt" "graph" schema)]
          (is (= ["Ada"] (mapv :v (d/datoms @conn-c :eavt 1 :person/name))) "one name for entity 1")
          (is (= 2 (:db/id (d/entity @conn-c [:person/email "grace@example.org"]))))
          (pdt-ds/close! conn-c))
        (pdt-ds/close! conn-a)
        (pdt-ds/close! conn-b))
      (finally (fleet/stop! a)))))

(deftest a-multi-transaction-over-a-head-it-never-read-merges-by-datoms
  ;; PDT 2 phase 2 gate, P2-D-06: a multi conn's transaction over a head another writer wrote meets that head in
  ;; the datom merge, so a cardinality-one attribute keeps one value
  (let [a (fleet/start (assoc-in (config "ds-moved-multi" (free-port) nil {:kind :memory}) [:pdt :refs] {"graph" {:mode :multi}}))]
    (try
      (let [conn-a (pdt-ds/datascript-conn a "pdt" "graph" schema)
            conn-b (pdt-ds/datascript-conn a "pdt" "graph" schema)]
        (d/transact! conn-a [{:db/id 1 :person/name "Ada"}])
        (is (await-truthy 10000 #(= "Ada" (:person/name (d/entity @conn-b 1)))))
        (without-follow
         (fn []
           (d/transact! conn-a [[:db/add 1 :person/name "Ada A."] {:db/id 100 :person/name "from a"}])
           (d/transact! conn-b [[:db/add 1 :person/name "Ada B."] {:db/id 200 :person/name "from b"}])))
        (let [db @conn-b]
          (is (= 1 (count (d/datoms db :eavt 1 :person/name))) "cardinality one keeps one value")
          (is (= "Ada B." (:person/name (d/entity db 1))) "the transaction that landed last")
          (is (= "from a" (:person/name (d/entity db 100))))
          (is (= "from b" (:person/name (d/entity db 200)))))
        (pdt-ds/close! conn-a)
        (pdt-ds/close! conn-b))
      (finally (fleet/stop! a)))))

(defn- people
  "Every person's [eid name email] in a database."
  [db]
  (set (d/q '[:find ?e ?n ?m :where [?e :person/name ?n] [?e :person/email ?m]] db)))

(defn- transact-people! [conn names]
  (doseq [n names]
    (d/transact! conn [{:person/name n :person/email (str n "@example.org")}])))

(deftest two-linear-writers-transact-while-their-heads-arrive-batched-in-one-pull
  ;; R1 probe P11 (reviews/RBE-REGRESSION-MATRIX.md §3; replication by entry phase 1, RE-M-08): b hears the ref space
  ;; only by anti-entropy (its rumour handler for the space drops every item), so a's transactions reach it as one
  ;; PULL_RESP of several heads, with the takes and completions of the heads they replaced, whose events fire after the
  ;; whole batch (a head written and taken within the batch arrives completed). b's conn must land on the newest head, its listeners must hear each of a's datoms once and retract
  ;; none, and b's next transaction must take that head, so its new entity takes the next free id; then a moves again
  ;; and b catches up in one batch again. Both conns end on one root, one head, and the same people, each its own id.
  (let [port-a (free-port) port-b (free-port)
        a (fleet/start (config "ds-batched" port-a nil {:kind :memory}))
        b (fleet/start (config "ds-batched" port-b port-a {:kind :memory}))]
    (try
      (is (await-truthy 10000 #(= 1 (count (.allMembers (.membership (:runtime b)))))))
      (let [conn-a (pdt-ds/datascript-conn a "pdt" "graph" schema)
            conn-b (pdt-ds/datascript-conn b "pdt" "graph" schema)
            heard (atom [])
            ^ReplicatedSpace space-b (:pdt-space b)
            ;; each head event b's space fires: its kind and the entries the space knew when it fired
            events (atom [])
            ;; the events of one batch fire after it, so they all see one snapshot; a linear head written and taken
            ;; within the batch comes in completed, so only the newest head fires WRITTEN, beside the completions
            batched? (fn [] (some (fn [[_ group]] (and (< 1 (count group)) (some #(= SpaceEvent$Kind/WRITTEN (:kind %)) group)))
                                  (group-by :known @events)))
            pulls #(.pullRespReceived (.pacingSignals (.gossip ^GroupRuntime (:runtime b))))]
        (transact-people! conn-a ["ada"])
        (is (await-truthy 20000 #(= (people @conn-a) (people @conn-b))) "b follows a live first")
        (d/listen! conn-b :test #(swap! heard conj %))
        (.notify space-b (.whereTag (Template/of PRef) PRef/NAME_TAG (Matchers/eq "graph"))
                 (reify SpaceListener
                   (onEvent [_ e]
                     (let [^SpaceEvent e e]
                       (swap! events conj {:kind (.kind e) :entry (.entryId e) :known (.knownEntries space-b)}))))
                 (Lease/of (Duration/ofHours 1)))
        (.replaceHandler (.gossip ^GroupRuntime (:runtime b)) "space:pdt"
                         (reify GossipBus$RumorHandler (onItem [_ _ _ _])))
        (let [before (pulls)]
          (testing "a's three transactions reach b in one pull, and b lands on the newest head"
            (transact-people! conn-a ["a1" "a2"])
            (d/transact! conn-a [[:db/add [:person/email "ada@example.org"] :person/name "ada lovelace"]])
            (transact-people! conn-a ["a3"])
            (is (await-truthy 30000 #(= (people @conn-a) (people @conn-b))))
            (is (> (pulls) before) "the heads came by a pull")
            (is (batched?) (str "the newest head's WRITTEN and other head events fired over one snapshot, so after one batch: " @events))
            (is (= (:root (pdt-ds/stats conn-a)) (:root (pdt-ds/stats conn-b))))
            (is (await-truthy 5000 #(= 1 (count (heads b "graph")))) "one head on b"))
          (testing "b's listeners heard each of a's datoms once, and the rename as a retraction and an assertion"
            (let [names (fn [added?] (sort (for [r @heard d (:tx-data r) :when (= :person/name (:a d))
                                                 :when (= added? (boolean (:added d)))] (:v d))))]
              (is (= ["a1" "a2" "a3" "ada lovelace"] (names true)) (str @heard))
              (is (= ["ada"] (names false)) "the name the rename replaced is reported retracted, not asserted")
              (is (every? #(:agentspaces.datascript/remote (:tx-meta %)) @heard)))))
        (testing "b transacts over the head the batch brought; a hears it live and moves again"
          (transact-people! conn-b ["b1"])
          (is (await-truthy 20000 #(= (people @conn-a) (people @conn-b))))
          (reset! events [])
          (let [before (pulls)]
            (transact-people! conn-a ["a4" "a5"])
            (is (await-truthy 30000 #(= (people @conn-a) (people @conn-b))))
            (is (> (pulls) before))
            (is (batched?) (str @events)))
          (transact-people! conn-b ["b2"])
          (is (await-truthy 20000 #(and (= (people @conn-a) (people @conn-b))
                                         (= (:root (pdt-ds/stats conn-a)) (:root (pdt-ds/stats conn-b)))))))
        (let [ps (people @conn-b)]
          (is (= #{"ada lovelace" "a1" "a2" "a3" "b1" "a4" "a5" "b2"} (set (map second ps))) "every person on both")
          (is (= 8 (count (set (map first ps)))) "each its own entity id")
          (is (= 1 (count (heads a "graph")) (count (heads b "graph"))) "one head at a time"))
        (pdt-ds/close! conn-a)
        (pdt-ds/close! conn-b))
      (finally (fleet/stop! b) (fleet/stop! a)))))
