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


(ns agentspaces.datascript.query-test
  "Datalog on a conn: one member transacts a small team database, and another
  member answers `d/q` and `d/pull` over it once the head arrives. The README's
  \"Query with Datalog\" examples are these forms. The last test counts the
  index nodes a query reads, over a folded database of some 8,000 datoms."
  (:require [agentspaces.datascript :as pdt-ds]
            [agentspaces.fleet :as fleet]
            [clojure.test :refer [deftest is testing]]
            [datascript.core :as d])
  (:import (java.net ServerSocket)))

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

(defn- config [group port seed-port]
  {:bind (str "127.0.0.1:" port)
   :tick "100ms"
   :content {:escalate-above "256KiB" :piece-size "64KiB"
             :store {:backends [:memory]}}
   :pdt {:space "pdt" :store {:kind :memory} :load-timeout "20s" :collect-every "0ms"}
   :group {:name group
           :founding (str group "-v1")
           :seeds (if seed-port [(str "127.0.0.1:" seed-port)] [])
           :membership-tuning {:ttl "30s" :probe "2s" :indirect 2}
           :spaces [{:name "work" :settle "150ms"}]}})

;; The README's schema and data, verbatim.
(def schema {:person/email {:db/unique :db.unique/identity}
             :person/team  {:db/valueType :db.type/ref}
             :team/name    {:db/unique :db.unique/identity}})

(def people
  [{:db/id "engines" :team/name "Engines"}
   {:db/id "looms" :team/name "Looms"}
   {:person/name "Ada" :person/email "ada@example.org" :person/team "engines" :person/age 36}
   {:person/name "Charles" :person/email "charles@example.org" :person/team "engines" :person/age 45}
   {:person/name "Grace" :person/email "grace@example.org" :person/team "looms" :person/age 52}
   {:person/name "Alan" :person/email "alan@example.org" :person/team "looms" :person/age 36}])

(defn- with-two-members
  "Starts two members of one group over TCP, opens a conn on each, and calls
  `(f conn-a conn-b)`."
  [group f]
  (let [port-a (free-port)
        a (fleet/start (config group port-a nil))
        b (fleet/start (config group (free-port) port-a))]
    (try
      (is (await-truthy 10000 #(= 1 (count (.allMembers (.membership (:runtime b)))))))
      (let [conn-a (pdt-ds/datascript-conn a "pdt" "teams" schema)
            conn-b (pdt-ds/datascript-conn b "pdt" "teams" schema)]
        (try
          (f conn-a conn-b)
          (finally
            (pdt-ds/close! conn-a)
            (pdt-ds/close! conn-b))))
      (finally (fleet/stop! b) (fleet/stop! a)))))

(deftest another-member-answers-datalog-over-the-head
  (with-two-members "ds-query"
    (fn [conn-a conn-b]
      (d/transact! conn-a people)
      (is (await-truthy 20000 #(= 4 (count (d/datoms @conn-b :aevt :person/email)))))
      (let [db @conn-b]
        (testing "a :find with a :where that joins the team to its people"
          (is (= #{["Ada"] ["Charles"]}
                 (d/q '[:find ?name
                        :where [?t :team/name "Engines"]
                               [?p :person/team ?t]
                               [?p :person/name ?name]]
                      db))))
        (testing "an :in with a collection binding and a scalar"
          (is (= #{["Charles" "Engines"] ["Grace" "Looms"]}
                 (d/q '[:find ?name ?team
                        :in $ [?team ...] ?min-age
                        :where [?t :team/name ?team]
                               [?p :person/team ?t]
                               [?p :person/age ?age]
                               [(>= ?age ?min-age)]
                               [?p :person/name ?name]]
                      db ["Engines" "Looms"] 40))))
        (testing "a scalar find over a lookup"
          (is (= "Grace" (d/q '[:find ?name .
                                :in $ ?email
                                :where [?p :person/email ?email]
                                       [?p :person/name ?name]]
                              db "grace@example.org"))))
        (testing "aggregates, grouped by the plain find variables"
          (is (= #{["Engines" 2 45] ["Looms" 2 52]}
                 (set (d/q '[:find ?team (count ?p) (max ?age)
                             :where [?p :person/team ?t]
                                    [?t :team/name ?team]
                                    [?p :person/age ?age]]
                           db)))
              "a find with an aggregate returns its rows in no set order")
          (is (= 133 (d/q '[:find (sum ?age) . :where [_ :person/age ?age]] db))
              "the find's result is a set, so Ada's and Alan's 36 count once")
          (is (= 169 (d/q '[:find (sum ?age) . :with ?p :where [?p :person/age ?age]] db))
              ":with ?p keeps one 36 per person"))
        (testing "a pull pattern, alone and inside :find"
          (is (= {:person/name "Ada" :person/team {:team/name "Engines"}}
                 (d/pull db [:person/name {:person/team [:team/name]}] [:person/email "ada@example.org"])))
          (is (= #{"Ada" "Charles"}
                 (set (map :person/name (:person/_team (d/pull db [{:person/_team [:person/name]}] [:team/name "Engines"]))))))
          (is (= #{[{:person/name "Grace" :person/age 52}] [{:person/name "Alan" :person/age 36}]}
                 (set (d/q '[:find (pull ?p [:person/name :person/age])
                             :where [?t :team/name "Looms"]
                                    [?p :person/team ?t]]
                           db)))
              "a find with a pull returns its rows in no set order"))
        (testing "the entity API reads the same database"
          (is (= "Engines" (:team/name (:person/team (d/entity db [:person/email "charles@example.org"]))))))))))

(deftest a-query-reads-only-the-index-nodes-on-its-path
  (with-two-members "ds-query-reads"
    (fn [conn-a conn-b]
      (d/transact! conn-a people)
      (doseq [batch (partition 50 (range 2000))]
        (d/transact! conn-a (for [i batch] {:person/name (str "person " i) :person/email (str "p" i "@example.org")
                                            :person/age (mod i 90) :person/team (if (even? i) [:team/name "Engines"] [:team/name "Looms"])})))
      (pdt-ds/fold! conn-a)
      (is (zero? (:tail (pdt-ds/stats conn-a))) "the tail folded into the indexes")
      (let [root (:root (pdt-ds/stats conn-a))]
        (is (await-truthy 30000 #(= root (:root (pdt-ds/stats conn-b)))) "the folded head reached the other member"))
      (let [db @conn-b
            before (:reads (pdt-ds/stats conn-b))
            answer (d/q '[:find ?name . :in $ ?email :where [?p :person/email ?email] [?p :person/name ?name]]
                        db "p1234@example.org")
            query-reads (- (:reads (pdt-ds/stats conn-b)) before)
            ;; a walk of the three indexes reads every node the query did not
            _ (doseq [index [:eavt :aevt :avet]] (dorun (d/datoms db index)))
            all-nodes (- (:reads (pdt-ds/stats conn-b)) before)]
        (is (= "person 1234" answer))
        (is (= 8018 (count (d/datoms db :eavt))))
        (println "query reads:" query-reads "of" all-nodes "index nodes over 8,018 datoms")
        (is (pos? query-reads))
        (is (< (* 10 query-reads) all-nodes)
            (str "the lookup read " query-reads " of the database's " all-nodes " index nodes"))))))
