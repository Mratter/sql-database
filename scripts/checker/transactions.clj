;; Each input line is one complete, independent SQL transaction history.
(require '[clojure.data.json :as json]
         '[clojure.java.io :as io]
         '[elle.rw-register :as rw]
         '[jepsen.history :as h])

(defn event [op completion?]
  (let [micros (mapv (fn [{:keys [key write read]}]
                       (if (some? write)
                         [:w key write]
                         [:r key (when (and completion? (some? read) (not (zero? read))) read)]))
                     (:transaction op))]
    {:type (if completion? :ok :invoke) :f :txn :value micros :process (:client op)
     :time (if completion? (* 2 (:ret op)) (inc (* 2 (:call op))))}))

(doseq [line (line-seq (io/reader *in*))]
  (let [run (json/read-str line :key-fn keyword)
        events (sort-by :time (mapcat (fn [op] [(event op false) (event op true)]) (:operations run)))
        verdict (rw/check {:consistency-models [:strict-serializable]} (h/history (vec events)))]
    (println (json/write-str {:seed (:seed run) :valid (:valid? verdict)
                              :anomalies (:anomaly-types verdict)}))
    (flush)))
(shutdown-agents)
