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

(defn check-history [ops]
  (let [events (sort-by :time (mapcat (fn [op] [(event op false) (event op true)]) ops))]
    (rw/check {:consistency-models [:strict-serializable]} (h/history (vec events)))))

;; A committed reader can prove an indeterminate write-only transaction
;; committed by observing a value that no other transaction wrote to that key.
;; Use the observation's return as an upper bound on completion.
(defn observed-completions [ops]
  (let [writes (frequencies (for [op ops m (:transaction op) :when (:write m)]
                              [(:key m) (:write m)]))
        reads (for [op ops :when (not (:unknown op))
                    m (mapcat expand-read (:transaction op)) :when (:read m)]
                [[(:key m) (:read m)] (:ret op)])]
    (mapv (fn [op]
            (if (and (:unknown op) (every? :write (:transaction op)))
              (let [keys (set (for [m (:transaction op)
                                    :let [k [(:key m) (:write m)]]
                                    :when (and (not (zero? (:write m))) (= 1 (writes k)))] k))
                    times (for [[k ret] reads :when (and (keys k) (> ret (:call op)))] ret)]
                (if (seq times) (assoc op :unknown false :ret (apply min times)) op))
              op))
          ops)))

(doseq [line (line-seq (io/reader *in*))]
  (let [run (json/read-str line :key-fn keyword)
        ops (:operations run)
        raw (check-history ops)
        resolved (when (some :unknown ops) (observed-completions ops))
        verdict (if (and resolved (not= ops resolved)) (check-history resolved) raw)]
    (println (json/write-str (cond-> {:seed (:seed run) :valid (:valid? verdict)
                                      :anomalies (:anomaly-types verdict)}
                               resolved (assoc :info_valid (:valid? raw)
                                               :witnessed (- (count (filter :unknown ops))
                                                             (count (filter :unknown resolved)))))))
    (flush)))
(shutdown-agents)
