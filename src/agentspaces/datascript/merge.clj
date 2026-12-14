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


(ns agentspaces.datascript.merge
  "The datom merge of two `db` heads (PDT 2 phase 2, P2-D-06; srad/agentspaces-pdt2.md
  §3.1.4). The engine finds their lowest common base by the version graph; this
  merge reads each head's changes since the base (`PDb.changesSince`, which
  prunes every subtree the trees share and reads both tails), unions the
  assertions and the retractions, and settles a cardinality-one attribute that
  the two heads asserted to two values on the later head's value, through the
  engine's resolver, which raises the `PConflict`. The merged database applies
  the changes to the base in EAVT order, so every reader computes the same
  indexes and the same root, and its max-tx is the larger head's plus one."
  (:require [agentspaces.datascript.storage :as storage]
            [datascript.db :as db])
  (:import (ai.badmonkey.agentspaces.pdt Datom)
           (ai.badmonkey.agentspaces.pdt.refs DbMerge)
           (ai.badmonkey.agentspaces.pdt.values Merge$Resolver PDb PDb$Changes)
           (java.util Objects Optional)
           (java.util.concurrent.atomic AtomicLong)))

(set! *warn-on-reflection* true)

(defn- many? [schema ^Datom d]
  (= :db.cardinality/many (get-in schema [(storage/text->attr (.a d)) :db/cardinality])))

(defn- unique?
  [schema ^Datom d]
  (some? (get-in schema [(storage/text->attr (.a d)) :db/unique])))

(defn- unique
  "Drops an assertion of an earlier head whose unique attribute and value the later
  head asserted for another entity; the resolver hears each such clash once."
  [added added-later schema ^Merge$Resolver resolver]
  (let [owners (keep (fn [^Datom d] (when (unique? schema d) d)) added-later)
        rival (fn [^Datom d]
                (when (unique? schema d)
                  (some (fn [^Datom o] (when (and (= (.a o) (.a d)) (Objects/deepEquals (.v o) (.v d)) (not= (.e o) (.e d))) o))
                        owners)))]
    (doseq [^Datom d added
            :let [^Datom o (rival d)]
            :when o]
      (.resolve resolver (str "[" (.a d) " " (storage/value->clj (.v d) nil) "]")
                (Optional/empty) (Optional/of (.e d)) (Optional/of (.e o))))
    (remove rival added)))

(defn- settle
  "The assertions to apply: every assertion of both heads, except that where both
  asserted one cardinality-one attribute of one entity to different values the
  resolver decides between them once, and only the chosen value stays."
  [schema added-earlier added-later ^Merge$Resolver resolver]
  (let [by-slot (fn [ds] (into {} (map (fn [^Datom d] [[(.e d) (.a d)] (.v d)])) (remove #(many? schema %) ds)))
        later-slots (by-slot added-later)
        chosen (into {}
                     (keep (fn [[slot mine]]
                             (when-let [theirs (get later-slots slot)]
                               (when-not (Objects/deepEquals mine theirs)
                                 (let [^Optional pick (.resolve resolver (str "[" (first slot) " " (second slot) "]")
                                                                (Optional/empty) (Optional/of mine) (Optional/of theirs))]
                                   [slot (.orElse pick nil)])))))
                     (by-slot added-earlier))
        kept? (fn [^Datom d]
                (let [slot [(.e d) (.a d)]]
                  (or (not (contains? chosen slot)) (Objects/deepEquals (.v d) (get chosen slot)))))]
    (unique (concat (filter kept? added-earlier) (filter kept? added-later)) (filter kept? added-later) schema resolver)))

(defn merge-heads
  "The merge of `earlier` and `later` against `base`, written into `earlier`'s
  store. `instant` is the conn's :instant option."
  ^PDb [^PDb earlier ^PDb base ^PDb later ^Merge$Resolver resolver instant]
  (let [^PDb$Changes mine (.changesSince earlier base)
        ^PDb$Changes theirs (.changesSince later base)
        {base-db :db} (storage/restore base (AtomicLong.) {:instant instant})
        schema (storage/cbor->schema (.schema later))
        ;; retractions first, so a unique value one head moved to another entity is free when the move lands
        ops (concat (sort db/cmp-datoms-eavt (map #(storage/datom->clj % instant) (concat (.retracted mine) (.retracted theirs))))
                    (sort db/cmp-datoms-eavt (map #(storage/datom->clj % instant)
                                                  (settle schema (.added mine) (.added theirs) resolver))))
        merged (-> (reduce db/with-datom (db/with-schema base-db schema) ops)
                   (assoc :max-eid (max (.maxEid (.node earlier)) (.maxEid (.node later)))
                          :max-tx (inc (max (.maxTx (.node earlier)) (.maxTx (.node later))))))]
    (storage/persist earlier merged [] true)))

(defn db-merge
  "The `DbMerge` every reader of a `db` ref registers (P2-D-06)."
  ^DbMerge [instant]
  (reify DbMerge
    (merge [_ earlier base later resolver]
      (merge-heads earlier base later resolver instant))))
