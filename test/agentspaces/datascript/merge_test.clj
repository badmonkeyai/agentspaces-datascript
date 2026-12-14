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


(ns agentspaces.datascript.merge-test
  "PDT 2 phase 2, P2-D-06 (srad/agentspaces-pdt2.md §3.1.4): two heads merge by
  datoms against their base; a cardinality-one attribute set to two values keeps
  the later head's and raises one conflict; a unique value two heads gave two
  entities stays with the later head's entity; every reader computes the same
  root; the max-tx is the larger plus one."
  (:require [agentspaces.datascript.merge :as merge]
            [agentspaces.datascript.storage :as storage]
            [clojure.test :refer [deftest is]]
            [datascript.core :as d]
            [datascript.db :as db])
  (:import (ai.badmonkey.agentspaces.pdt NodeStore)
           (ai.badmonkey.agentspaces.pdt.values Merge$Resolver NodeLoader PDb)))

(def schema {:person/email {:db/unique :db.unique/identity}
             :person/tag {:db/cardinality :db.cardinality/many}})

(defn- head [^PDb base tx]
  (storage/persist base (d/db-with (:db (storage/restore base)) tx) [] true))

(defn- recording []
  (let [keys (atom [])]
    [keys (reify Merge$Resolver
            (resolve [_ key _ _ theirs]
              (swap! keys conj key)
              theirs))]))

(deftest two-heads-merge-by-datoms-against-their-base
  (let [store (NodeStore/inMemory)
        empty (PDb/empty store (NodeLoader/of store))
        base (storage/persist empty (-> (:db (storage/restore empty)) (db/with-schema schema)
                                        (d/db-with [{:db/id 1 :person/name "Ada" :person/tag :a}
                                                    {:db/id 2 :person/name "Grace"}
                                                    {:db/id 3 :person/name "Edsger"}]))
                              [] true)
        earlier (head base [[:db/add 1 :person/name "Ada L."] [:db/add 1 :person/tag :b] [:db/retractEntity 3]
                            {:db/id 100 :person/name "from earlier" :person/email "x@example.org"}])
        later (head base [[:db/add 1 :person/name "Ada Lovelace"] [:db/add 1 :person/tag :c]
                          {:db/id 200 :person/name "from later" :person/email "x@example.org"}])
        [keys resolver] (recording)
        merged (merge/merge-heads earlier base later resolver :date)
        out (:db (storage/restore merged))]
    (is (= "Ada Lovelace" (:person/name (d/entity out 1))) "the later head's value of a cardinality-one attribute")
    (is (= #{:a :b :c} (:person/tag (d/entity out 1))) "cardinality many takes both")
    (is (nil? (d/entity out 3)) "a retraction of either head holds")
    (is (= "Grace" (:person/name (d/entity out 2))))
    (is (= 200 (:db/id (d/entity out [:person/email "x@example.org"]))) "the unique value stays with the later head's entity")
    (is (= "from earlier" (:person/name (d/entity out 100))) "the earlier head's new entity stays, without the clashing value")
    (is (= ["[1 :person/name]" "[:person/email x@example.org]"] @keys))
    (is (= (inc (max (.maxTx (.node earlier)) (.maxTx (.node later)))) (:max-tx out)))
    (is (= 200 (:max-eid out)))
    (is (= (.root merged) (.root (merge/merge-heads earlier base later (second (recording)) :date)))
        "every reader merges to the same root")))
