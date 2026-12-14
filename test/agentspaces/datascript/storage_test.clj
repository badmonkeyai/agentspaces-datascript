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


(ns agentspaces.datascript.storage-test
  "PDT 2 phase 2, P2-D-02 and P2-D-04 (srad/agentspaces-pdt2.md §3.1.2): the CID
  adapter writes exactly the dirty paths of a fold, a restore reads the root and
  nothing else, a first datoms walk reads at most depth + 1 nodes, values round
  trip, and DataScript reads the golden sample Java wrote as Java reads it."
  (:require [agentspaces.datascript.storage :as storage]
            [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [datascript.core :as d])
  (:import (ai.badmonkey.agentspaces.content.tree Cids)
           (ai.badmonkey.agentspaces.pdt Datom NodeStore)
           (ai.badmonkey.agentspaces.pdt.kinds DnNode)
           (ai.badmonkey.agentspaces.pdt.values NodeLoader PDb)
           (java.time Instant)
           (java.util Date HexFormat UUID)
           (java.util.concurrent.atomic AtomicLong)))

(def schema {:person/email {:db/unique :db.unique/identity}
             :person/name {:db/index true}
             :person/friend {:db/valueType :db.type/ref :db/cardinality :db.cardinality/many}})

(defn- counting-loader ^NodeLoader [^NodeStore store ^AtomicLong reads]
  (reify NodeLoader
    (load [_ cid]
      (.incrementAndGet reads)
      (.load (NodeLoader/of store) cid))))

(defn- empty-db [^NodeStore store]
  (d/db-with (:db (storage/restore (PDb/empty store (NodeLoader/of store)))) []))

(defn- people [from to]
  (for [i (range from to)]
    {:db/id (- -1 i) :person/name (str "person " i) :person/email (str "p" i "@example.org") :person/age i
     :person/city "Lisbon"}))

(defn- depth [^NodeStore store ^String cid]
  (loop [cid cid n 1]
    (let [node (DnNode/decode cid (.orElseThrow (.get store cid)))]
      (if (zero? (.level node)) n (recur (.cid ^ai.badmonkey.agentspaces.pdt.Link (first (.children node))) (inc n))))))

(deftest a-fold-writes-exactly-the-dirty-paths
  (let [store (NodeStore/inMemory)
        base (-> (empty-db store) (datascript.db/with-schema schema) (d/db-with (people 0 2500)))
        first-fold (storage/persist (PDb/empty store (NodeLoader/of store)) base [] true)
        before (set (.reachable store (.root first-fold)))
        {restored :db} (storage/restore first-fold)
        moved (d/db-with restored [[:db/add 5 :person/city "Porto"]])
        second-fold (storage/persist first-fold moved [] true)
        written (remove before (.reachable store (.root second-fold)))
        by-index (frequencies (keep #(let [bytes (.orElseThrow (.get store %))]
                                       (when (= "dn" (ai.badmonkey.agentspaces.pdt.NodeCodec/kindOf bytes))
                                         (.index (DnNode/decode % bytes))))
                                    written))
        root (.node second-fold)]
    (is (= 10000 (count (d/datoms restored :eavt))) "2,500 people, four datoms each")
    (is (<= 3 (depth store (.cid (.eavt root)))) "10,000 datoms at 128 per node stand three levels deep")
    (doseq [[index link] [["eavt" (.eavt root)] ["aevt" (.aevt root)] ["avet" (.avet root)]]]
      (is (<= (get by-index index 0) (inc (depth store (.cid ^ai.badmonkey.agentspaces.pdt.Link link))))
          (str "P2-D-02: at most depth + 1 nodes of " index "; wrote " by-index)))
    (is (= 1 (count (remove #(= "dn" (ai.badmonkey.agentspaces.pdt.NodeCodec/kindOf (.orElseThrow (.get store %)))) written)))
        "and the db root")
    (is (= #{"eavt" "aevt"} (set (keys by-index))) "the city is not indexed, so AVET keeps its root")
    (is (= "Porto" (:person/city (d/entity (:db (storage/restore second-fold)) 5))))))

(deftest a-restore-reads-the-root-alone-and-a-first-walk-its-path
  (let [store (NodeStore/inMemory)
        db (-> (empty-db store) (datascript.db/with-schema schema) (d/db-with (people 0 2500)))
        root (.root (storage/persist (PDb/empty store (NodeLoader/of store)) db [] true))
        reads (AtomicLong.)
        pdb (PDb/load store (counting-loader store reads) root)
        {restored :db} (storage/restore pdb)]
    (is (= 1 (.get reads)) "P2-D-04: the root and nothing else")
    (is (= [1 :person/age 0] ((juxt :e :a :v) (first (d/datoms restored :eavt 1)))))
    (is (<= (.get reads) (inc (depth store (.cid (.eavt (.node pdb))))))
        (str "the first datoms walk of an entity reads at most depth + 1 nodes; read " (.get reads)))
    (is (= "person 77" (:person/name (d/entity restored [:person/email "p77@example.org"]))) "a lookup ref through AVET")))

(deftest values-round-trip-and-a-long-text-spills
  (let [store (NodeStore/inMemory)
        uuid (UUID. 0x0123456789abcdef 0x7edcba9876543210)
        svg (str "<svg>" (apply str (repeat 5000 "x")) "</svg>")
        when (Date. 1792320000000)
        tx [{:db/id -1 :v/kw :status/active :v/colon ":not-a-keyword" :v/slash "\\x" :v/long 7 :v/double 1.5
             :v/bool false :v/uuid uuid :v/date when :v/big (bigint 1e30) :v/svg svg :v/bytes (byte-array [1 2 3])}]
        db (d/db-with (empty-db store) tx)
        pdb (storage/persist (PDb/empty store (NodeLoader/of store)) db [] true)
        e (d/entity (:db (storage/restore pdb)) 1)]
    (is (= :status/active (:v/kw e)))
    (is (= ":not-a-keyword" (:v/colon e)))
    (is (= "\\x" (:v/slash e)))
    (is (= 7 (:v/long e)))
    (is (= 1.5 (:v/double e)))
    (is (false? (:v/bool e)))
    (is (= uuid (:v/uuid e)))
    (is (= when (:v/date e)))
    (is (= (bigint 1e30) (:v/big e)))
    (is (= svg (:v/svg e)) "a 5 KB text spills to an x node and reads back whole")
    (is (= [1 2 3] (vec (:v/bytes e))))
    (testing ":instant reads an instant back as java.time.Instant"
      (let [db (d/db-with (empty-db store) [{:db/id -1 :at (Instant/ofEpochMilli 1792320000000)}])
            pdb (storage/persist (PDb/empty store (NodeLoader/of store)) db [] true)]
        (is (= (Instant/ofEpochMilli 1792320000000) (:at (d/entity (:db (storage/restore pdb (AtomicLong.) {:instant :instant})) 1))))))
    (testing "a string attribute has no datom form"
      (is (thrown? clojure.lang.ExceptionInfo
                   (storage/persist (PDb/empty store (NodeLoader/of store)) (d/db-with (empty-db store) [[:db/add -1 "name" "x"]]) [] true))))))

(deftest a-tail-rides-beside-the-folded-indexes
  (let [store (NodeStore/inMemory)
        folded (storage/persist (PDb/empty store (NodeLoader/of store)) (d/db-with (empty-db store) (people 0 10)) [] true)
        {db :db} (storage/restore folded)
        report (d/with db [[:db/retract 3 :person/name "person 2"] {:db/id -1 :person/name "new"}])
        pdb (storage/persist folded (:db-after report) (:tx-data report) false)
        {again :db tail :tail} (storage/restore pdb)]
    (is (= (.cid (.eavt (.node folded))) (.cid (.eavt (.node pdb)))) "the indexes stay the last fold's")
    (is (some? (.tail (.node pdb))))
    (is (= 2 (count tail)))
    (is (nil? (:person/name (d/entity again 3))))
    (is (= "new" (:person/name (d/entity again 11))))))

(defn- golden []
  (let [file (io/file "../agentspaces-spec/golden.json")]
    (when (.exists file) (json/read-str (slurp file)))))

(deftest datascript-reads-the-golden-sample-as-java-wrote-it
  (if-let [g (get (golden) "pdt_db_sample")]
    (let [[root & nodes] (str/split g #",")
          store (NodeStore/inMemory)
          hex (HexFormat/of)
          _ (doseq [n nodes] (.put store (.parseHex hex n) Cids/DAG_CBOR))
          {db :db} (storage/restore (PDb/load store (NodeLoader/of store) root))
          answers (into {} (map (fn [pair] (let [[k v] (str/split pair #"=" 2)] [k (DnNode/decode nil (.parseHex hex v))])))
                        (str/split (get (golden) "pdt_db_sample_answers") #","))
          as-clj (fn [k] (mapv #(let [d (storage/datom->clj % :date)] [(:e d) (:a d) (:v d)]) (.datoms ^DnNode (answers k))))
          ds (fn [datoms] (mapv (fn [d] [(:e d) (:a d) (:v d)]) datoms))]
      (is (= 1001 (count (d/datoms db :eavt))) "1,000 folded, one retracted and two asserted by the tail")
      (is (= (as-clj "eavt_7") (ds (d/datoms db :eavt 7))))
      (is (= (as-clj "eavt_126") (ds (d/datoms db :eavt 126))))
      (is (= (as-clj "aevt_name") (ds (d/datoms db :aevt :p/name))))
      (is (= (as-clj "avet_name_ada") (ds (d/datoms db :avet :p/name "Ada"))))
      (is (= (as-clj "avet_friend_9") (ds (d/datoms db :avet :p/friend 9))))
      (is (= (as-clj "entity_42") (ds (d/datoms db :eavt 42))))
      (is (= (as-clj "lookup_email_p42") (ds (d/datoms db :avet :p/email "p42@example.org"))))
      (is (= 42 (:db/id (d/entity db [:p/email "p42@example.org"]))))
      (is (empty? (d/datoms db :avet :p/name "Person 7")))
      (is (= #{:tag/odd} (:p/tag (d/entity db 7)))))
    (println "agentspaces-spec/golden.json lacks pdt_db_sample; skipped")))
