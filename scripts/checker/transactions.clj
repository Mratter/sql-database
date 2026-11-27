;; Each input line is one complete, independent SQL transaction history.
(require '[clojure.data.json :as json]
         '[clojure.java.io :as io]
         '[elle.rw-register :as rw]
         '[jepsen.history :as h])

;; Range histories use a bounded integer key space and positive stored values.
;; A missing key in the returned interval is an observed absence.
(defn expand-read [op]
  (if-let [[lo hi] (:range op)]
    (let [rows (into {} (map vec (:rows op)))]
      (map (fn [k] {:key k :read (get rows k 0)}) (range lo (inc hi))))
    [op]))

(defn event [op completion?]
  (let [micros (mapv (fn [{:keys [key write read]}]
                       (if (some? write)
                         [:w key write]
                         [:r key (when (and completion? (some? read) (not (zero? read))) read)]))
                     (mapcat expand-read (:transaction op)))]
    {:type (if completion? (if (:unknown op) :info :ok) :invoke) :f :txn :value micros :process (:client op)
     :time (if completion? (* 2 (:ret op)) (inc (* 2 (:call op))))}))

(doseq [line (line-seq (io/reader *in*))]
  (let [run (json/read-str line :key-fn keyword)
        events (sort-by :time (mapcat (fn [op] [(event op false) (event op true)]) (:operations run)))
        verdict (rw/check {:consistency-models [:strict-serializable]} (h/history (vec events)))]
    (println (json/write-str {:seed (:seed run) :valid (:valid? verdict)
                              :anomalies (:anomaly-types verdict)}))
    (flush)))
(shutdown-agents)
