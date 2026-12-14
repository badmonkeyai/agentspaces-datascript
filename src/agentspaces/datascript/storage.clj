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


(ns agentspaces.datascript.storage
  "The storage adapter of a DataScript database on a persistent ref (PDT 2 phase
  2, P2-D-01 to P2-D-04; srad/agentspaces-pdt2.md §3.1.1, §3.1.2). Each index's
  sorted set reads and writes its nodes through a `CidAdapter`, the
  `persistent-sorted-set` IStorage whose address is the node's CID: `store` of a
  dirty node writes a `dn` node through the `PDb$Writer` of the fold, so a fold
  writes exactly the dirty paths, and `restore` of a CID reads the node through
  the ref's loader into a soft cache per CID, since the tree keeps none.

  Encoding. A datom's attribute travels as its keyword's print form (a string
  attribute has no form and is refused); a value as the datom grammar's int,
  text, boolean, bytes, float64, or tagged pair (UUID, instant, big integer).
  A keyword value is its print form; a string that starts with a colon or a
  backslash gains one backslash in front, the rule of `agentspaces.pdt`, so
  both read back as they went in. An instant reads back as a `java.util.Date`,
  or as a `java.time.Instant` under `{:instant :instant}`."
  (:require [datascript.db :as db]
            [me.tonsky.persistent-sorted-set :as set])
  (:import (ai.badmonkey.agentspaces.common.codec CborCodec)
           (ai.badmonkey.agentspaces.pdt Datom Datom$Tagged)
           (ai.badmonkey.agentspaces.pdt.kinds DbRoot DnNode)
           (ai.badmonkey.agentspaces.pdt.values PDb PDb$Writer)
           (clojure.lang BigInt)
           (java.lang.ref SoftReference)
           (java.math BigInteger)
           (java.nio ByteBuffer)
           (java.time Instant)
           (java.util Date List Map UUID)
           (java.util.concurrent ConcurrentHashMap)
           (java.util.concurrent.atomic AtomicLong)
           (me.tonsky.persistent_sorted_set ANode Branch IStorage Leaf PersistentSortedSet RefType Settings)))

(set! *warn-on-reflection* true)

(def branching
  "The branching factor of decision 2."
  (int DbRoot/BRANCHING))

;; ------------------------------------------------------------------ values

(defn attr->text
  "An attribute as its keyword's print form."
  ^String [a]
  (if (keyword? a)
    (str a)
    (throw (ex-info "a db ref's attribute is a keyword; a string attribute has no datom form"
                    {:attribute a}))))

(defn text->attr
  "An attribute's print form as the keyword."
  [^String a]
  (keyword (subs a 1)))

(defn value->java
  "A DataScript value as a datom value of the grammar."
  [v]
  (cond
    (keyword? v) (str v)
    (string? v) (if (and (pos? (.length ^String v))
                         (let [c (.charAt ^String v 0)] (or (= \: c) (= \\ c))))
                  (str "\\" v)
                  v)
    (or (instance? Long v) (instance? Integer v) (instance? Short v) (instance? Byte v)) (long v)
    (or (instance? Double v) (instance? Float v)) (double v)
    (boolean? v) v
    (bytes? v) v
    (instance? UUID v) (Datom$Tagged/uuid v)
    (instance? Date v) (Datom$Tagged/instant (.getTime ^Date v))
    (instance? Instant v) (Datom$Tagged/instant (.toEpochMilli ^Instant v))
    (instance? BigInt v) (Datom$Tagged/bigint (.toBigInteger ^BigInt v))
    (instance? BigInteger v) (Datom$Tagged/bigint v)
    :else (throw (ex-info (str "a db ref holds integers, text, keywords, booleans, bytes, floats, UUIDs, "
                               "instants, and big integers, not " (.getName (class v)))
                          {:value v}))))

(defn value->clj
  "A datom value of the grammar as the DataScript value; `instant` is :date or :instant."
  [v instant]
  (cond
    (string? v) (let [^String s v]
                  (cond
                    (and (pos? (.length s)) (= \\ (.charAt s 0))) (subs s 1)
                    (and (> (.length s) 1) (= \: (.charAt s 0))) (keyword (subs s 1))
                    :else s))
    (instance? Datom$Tagged v)
    (let [^Datom$Tagged t v]
      (case (.tag t)
        "u" (let [b (ByteBuffer/wrap ^bytes (.inner t))] (UUID. (.getLong b) (.getLong b)))
        "i" (if (= :instant instant) (Instant/ofEpochMilli (long (.inner t))) (Date. (long (.inner t))))
        "n" (bigint (BigInteger. ^bytes (.inner t)))))
    :else v))

(defn datom->java
  "A DataScript datom as a Java datom; a retraction keeps its negative transaction."
  ^Datom [^datascript.db.Datom d]
  (Datom. (.-e d) (attr->text (.-a d)) (value->java (.-v d)) (.-tx d)))

(defn datom->clj
  "A Java datom as a DataScript datom."
  [^Datom d instant]
  (db/datom (.e d) (text->attr (.a d)) (value->clj (.v d) instant) (.tx d)))

(defn- ->java-data [x]
  (cond
    (keyword? x) (str x)
    (map? x) (let [out (java.util.TreeMap.)]
               (doseq [[k v] x] (.put out (->java-data k) (->java-data v)))
               out)
    (or (set? x) (sequential? x)) (java.util.ArrayList. ^java.util.Collection (mapv ->java-data x))
    :else x))

(defn- ->clj-data [x]
  (cond
    (instance? Map x) (into {} (map (fn [[k v]] [(->clj-data k) (->clj-data v)])) x)
    (instance? List x) (mapv ->clj-data x)
    (and (string? x) (> (.length ^String x) 1) (= \: (.charAt ^String x 0))) (keyword (subs x 1))
    :else x))

(defn schema->cbor
  "A DataScript schema as the CBOR map a `db` root carries: keyword keys and values as their print forms."
  ^bytes [schema]
  (.toBytes (CborCodec/defaultCodec) (->java-data (or schema {}))))

(defn cbor->schema
  "The schema a `db` root carries, as DataScript's map."
  [^bytes cbor]
  (->clj-data (.fromBytes (CborCodec/defaultCodec) cbor Object)))

;; ------------------------------------------------------------------ the adapter

(def ^:dynamic *writer*
  "The `PDb$Writer` of the fold in progress; a dirty node's `store` writes through it."
  nil)

(def ^:private ^Settings settings (Settings. branching RefType/SOFT))

(deftype CidAdapter [^PDb source ^String index ^ConcurrentHashMap cache ^AtomicLong reads instant]
  IStorage
  (restore [_ address]
    (let [^String cid address
          ^SoftReference held (.get cache cid)
          cached (some-> held .get)]
      (or cached
          (let [^DnNode node (.read source cid)
                keys (mapv #(datom->clj % instant) (.datoms node))
                built (if (zero? (.level node))
                        (Leaf. ^List keys settings)
                        (Branch. (int (.level node)) ^List keys ^List (mapv #(.cid ^ai.badmonkey.agentspaces.pdt.Link %) (.children node))
                                 settings))]
            (.incrementAndGet reads)
            (.put cache cid (SoftReference. built))
            built))))
  (accessed [_ _])
  (store [_ node]
    (let [^PDb$Writer writer (or *writer* (throw (IllegalStateException. "a dirty index node is stored only by a fold")))
          ^ANode node node
          cid (.node writer index (long (.level node)) ^List (mapv datom->java (.keys node))
                     ^List (if (instance? Branch node) (vec (.addresses ^Branch node)) []))]
      (.put cache cid (SoftReference. node))
      cid)))

(defn- index-root ^String [^DbRoot root index]
  (.cid (case index
          "eavt" (.eavt root)
          "aevt" (.aevt root)
          "avet" (.avet root))))

(defn restore
  "The DataScript database of a `PDb` (P2-D-04): reads its root, which the `PDb`
  holds, and its tail when the root links one, and nothing else; each index
  reads its nodes on demand through a `CidAdapter`. `reads` counts every node
  read. `opts` takes :instant."
  ([^PDb pdb] (restore pdb (AtomicLong.) {}))
  ([^PDb pdb ^AtomicLong reads {:keys [instant]}]
   (let [root (.node pdb)
         adapter (fn [index] (CidAdapter. pdb index (ConcurrentHashMap.) reads instant))
         index (fn [index cmp] (set/restore-by cmp (index-root root index) (adapter index) {:branching-factor branching}))
         restored (db/restore-db {:schema (cbor->schema (.schema pdb))
                                  :eavt (index "eavt" db/cmp-datoms-eavt)
                                  :aevt (index "aevt" db/cmp-datoms-aevt)
                                  :avet (index "avet" db/cmp-datoms-avet)
                                  :max-eid (.maxEid root)
                                  :max-tx (.maxTx root)})
         tail (when (.tail root)
                (.incrementAndGet reads)
                (mapv #(datom->clj % instant) (.tail pdb)))]
     {:db (reduce db/with-datom restored tail)
      :tail (vec tail)})))

(defn- index-cid ^String [db index]
  (let [^PersistentSortedSet s (get db index)]
    (set/store s (.-_storage s))))

(defn persist
  "Writes a database as a `PDb` through a writer over `store`/`loader`: when
  `fold?` the dirty paths of the three indexes (at most depth + 1 nodes per
  index for one transaction, P2-D-02) and a root with no tail; otherwise a
  `dn` tail of `tail` named by a root over the indexes of `folded`, the `PDb`
  whose indexes the last fold wrote."
  ^PDb [^PDb folded db tail fold?]
  (let [writer (PDb/writer (.store folded) (.loader folded))
        schema (schema->cbor (:schema db))]
    (if fold?
      (binding [*writer* writer]
        (let [e (index-cid db :eavt) a (index-cid db :aevt) v (index-cid db :avet)]
          (.root writer schema (long (:max-eid db)) (long (:max-tx db)) e a v nil)))
      (let [root (.node folded)]
        (.root writer schema (long (:max-eid db)) (long (:max-tx db)) (index-root root "eavt")
               (index-root root "aevt") (index-root root "avet") (.tail writer ^List (mapv datom->java tail)))))))
