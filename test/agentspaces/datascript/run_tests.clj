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


(ns agentspaces.datascript.run-tests
  "Runs the suite and exits nonzero on failure: `clojure -M:test`."
  (:require [clojure.test :as t]
            [agentspaces.datascript.storage-test]
            [agentspaces.datascript.merge-test]
            [agentspaces.datascript.cross-language-test]
            [agentspaces.datascript-test]
            [agentspaces.datascript.query-test]))

(defn -main [& _]
  (let [result (t/run-tests 'agentspaces.datascript.storage-test
                            'agentspaces.datascript.merge-test
                            'agentspaces.datascript.cross-language-test
                            'agentspaces.datascript-test
                            'agentspaces.datascript.query-test)]
    (shutdown-agents)
    (System/exit (if (and (zero? (:fail result)) (zero? (:error result))) 0 1))))
