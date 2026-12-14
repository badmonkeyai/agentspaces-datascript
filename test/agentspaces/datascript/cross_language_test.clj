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


(ns agentspaces.datascript.cross-language-test
  "PDT 2 phase 2 gate, P2-D-09 (srad/agentspaces-pdt2.md §3.1.5): a database
  DataScript wrote through the adapter, with every value form, the escaped
  strings, a branch per index, and a tail, plus DataScript's answers to the
  reads the Python and TypeScript readers serve. The Python and TypeScript
  suites read the fixture this namespace builds and compare each answer; this
  test keeps their copies equal to what DataScript writes and answers today.
  After a change, write the copies again with

      clojure -X:test agentspaces.datascript.cross-language-test/write!"
  (:require [agentspaces.datascript.storage :as storage]
            [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.test :refer [deftest is]]
            [datascript.core :as d]
            [datascript.db :as db])
  (:import (ai.badmonkey.agentspaces.pdt NodeCodec NodeStore)
           (ai.badmonkey.agentspaces.pdt.kinds DnNode)
           (ai.badmonkey.agentspaces.pdt.values NodeLoader PDb)
           (java.util Date HexFormat UUID)))

(def ^:private copies
  ["../agentspaces-python/tests/pdt2_datascript_db.json"
   "../agentspaces-typescript/test/pdt2-datascript-db.json"])

(def ^:private schema
  {:v/idx {:db/index true}
   :v/num {:db/index true}
   :v/many {:db/cardinality :db.cardinality/many :db/index true}
   :v/uniq {:db/unique :db.unique/identity}
   :v/ref {:db/valueType :db.type/ref}})

;; one class or number per entity of :v/idx, none of them big integers, which value-compare
;; would order in a cycle beside the keywords and booleans
(def ^:private idx-values
  [:a :b :a/b :a/c :zz/a :x.y/z "" ":" ":x" ":a/b" "\\" "\\y" "\\:z" "abc" "B" "Z" "é" "😀" "￿"
   -5 0 7 4611686018427387904 Long/MIN_VALUE Long/MAX_VALUE -0.5 0.5 1.0 1e300 true false
   (UUID. -1 5) (UUID. 1 -5) (UUID. 0 0) (Date. -1000) (Date. 0) (Date. 1792320000000)])

(def ^:private num-values
  [(bigint 1e30) (bigint -1e30) (bigint 5) 4 4.5 -3 (bigint Long/MAX_VALUE) Long/MAX_VALUE 1e19])

(defn fixture
  "The database and the answers, as the JSON map the readers' suites read: `root`,
  `nodes` (hex), `queries` (`index`, `n` components taken from the `probe` leaf's
  datom in the index's order, and the `answer` leaf), and `lookups`."
  []
  (let [hex (HexFormat/of)
        store (NodeStore/inMemory)
        empty (PDb/empty store (NodeLoader/of store))
        n (count idx-values)
        db1 (d/db-with (db/with-schema (:db (storage/restore empty)) schema)
                       (concat
                        (for [[i v] (map-indexed vector idx-values)]
                          {:db/id (- -1 i) :v/idx v :v/uniq (str "u" i) :v/num (nth num-values (mod i (count num-values)))
                           :v/many [(str "s" (mod i 3)) (str "t" i) ":m" "\\n"] :v/plain (if (even? i) v (str "p" i))})
                        (for [i (range 200)]
                          {:db/id (- -1000 i) :v/idx (str "bulk " i) :v/ref (- -1 (mod i n))
                           :v/many [(str "b" i) (keyword "b" (str (mod i 7)))]})))
        folded (storage/persist empty db1 [] true)
        report (d/with (:db (storage/restore folded))
                       [[:db/retract 1 :v/idx :a] [:db/add 1 :v/idx ":tail"] [:db/add 2 :v/idx "\\:tailstr"]
                        {:db/id -1 :v/idx :new/kw :v/uniq "unew"} [:db/retract 3 :v/many ":m"] [:db/add 3 :v/many "added"]])
        tailed (storage/persist folded (:db-after report) (:tx-data report) false)
        {db :db} (storage/restore tailed)
        leaf (fn [index datoms] (.formatHex hex (.encode (DnNode/leaf index ^java.util.List (mapv storage/datom->java datoms)))))
        probe (fn [e a v] (leaf "eavt" [(db/datom e a v 536870913)]))
        query (fn [index n e a v datoms] {:index index :n n :probe (probe e a v) :answer (leaf index datoms)})]
    {:root (.root tailed)
     :nodes (mapv #(.formatHex hex ^bytes (.orElseThrow (.get store %))) (.reachable store (.root tailed)))
     :queries (vec (concat
                    (for [a [:v/idx :v/num :v/many]]
                      (query "avet" 1 1 a 0 (d/datoms db :avet a)))
                    (for [v (concat idx-values [":tail" "\\:tailstr" :new/kw])]
                      (query "avet" 2 1 :v/idx v (d/datoms db :avet :v/idx v)))
                    (for [v num-values]
                      (query "avet" 2 1 :v/num v (d/datoms db :avet :v/num v)))
                    (for [e (range 1 (+ n 2))]
                      (query "eavt" 1 e :v/idx 0 (d/datoms db :eavt e)))
                    (for [e [1 2 3] a [:v/idx :v/many :v/plain]]
                      (query "eavt" 2 e a 0 (d/datoms db :eavt e a)))
                    (for [a [:v/idx :v/many :v/plain :v/ref]]
                      (query "aevt" 1 1 a 0 (d/datoms db :aevt a)))))
     :lookups (vec (for [v (conj (mapv #(str "u" %) (range n)) "unew")]
                     {:a ":v/uniq" :v v :e (:db/id (d/entity db [:v/uniq v]))}))}))

(defn write!
  "Writes the fixture into the Python and TypeScript suites."
  [_]
  (let [text (json/write-str (fixture))]
    (doseq [path copies]
      (spit path text)
      (println "wrote" path))))

(deftest the-readers-fixtures-hold-what-datascript-writes-and-answers
  (let [expected (json/read-str (json/write-str (fixture)))]
    (is (some (fn [h] (let [bytes (.parseHex (HexFormat/of) h)]
                        (and (= "dn" (NodeCodec/kindOf bytes)) (pos? (.level (DnNode/decode nil bytes))))))
              (get expected "nodes"))
        "the indexes hold branches, so the readers walk past a branch key")
    (doseq [path copies]
      (is (.exists (io/file path)) path)
      (is (= expected (json/read-str (slurp path))) (str path " is stale; write it again with write!")))))
