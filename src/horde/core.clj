(ns horde.core
  (:require [qbits.tape [queue :as tq] [async :as qasync]]
            [cues.queue :as cues]
            [clojure.core.async :as a]
            [taoensso.nippy :as nippy]
            [horde.mp :as mp]
            [horde.affinity :as affinity])
  (:import [java.util BitSet]
           #_
           [com.github.arunsoman.ipc.mappedbus MappedBusReader MappedBusWriter
            MappedBusMessage
            MemoryMappedFile]))

;;this is a pretty janky way to do it, but nobody cares.
(defn ->bit-set ^BitSet [^long n] (java.util.BitSet. n))
(defn bit-string [^java.util.BitSet b]
  (->> (range (.size b))
       (map (fn [^long idx] (if (.get b idx) 1 0)))
       (reduce (fn [l r] (str r l)) "")))

(defrecord BitString [^long n ^BitSet bits])

(defn ->bit-string ^BitString [^long n]
  (->BitString n (->bit-set n)))

(defn bit-string->bits [{:keys [n ^BitSet bits]}]
  (->> (range n)
       (map (fn [^long idx] (if (.get bits idx) 1 0)))
       (reduce (fn [l r] (str r l)) "")))

(defn hexify [^String nibble]
  (Integer/toHexString (Integer/parseInt nibble  2)))

(defn bits->hex [^String bits]
  (let [n (count bits)]
   (->> (range 0 n 4)
        (map (fn [l] (hexify (subs bits l (+ l 4)))))
        (apply str))))

(defn hex->bits [^String hex]
  (->> hex
       (map (fn [c]
              (let [stem (-> (Integer/parseInt (str c) 16)
                             (Integer/toBinaryString))]
                (clojure.string/replace (format "%4s" stem) " " "0"))))
       (apply str)))

(defn bit-parts [k n]
  (let [init (->bit-string n)
        ^BitSet
        bs   (:bits init)]
    (->> (range n)
         (partition k)
         (map (fn [xs]
                (let [res (.clone bs)
                      _ (.set res (int (first xs)) (int (inc (last xs))))]
                  (BitString.  n res )))))))

#_
(->> (bit-parts 3 96)
     (map bit-string->bits)
     (map (fn [x] (let [h (bits->hex x)] [x (hex->bits h) h]))))

(defn compute-masks [peer-cores total-cores]
  (assert (zero? (rem total-cores peer-cores)))
  (->> (bit-parts peer-cores total-cores)
       (map (comp bits->hex bit-string->bits))))

(set! *warn-on-reflection* true)

;;can we write something like [l r] that converts
;;into set-bits l->r in hex?
;;we know that the hex bound = processor count,
;;so maximum span would be [1 count], I think not 0 based.


;;so we can build a horde now.
;;we have the primitive building blocks.

;;start with multiple processes,

;;  each process is a horde.mp/service
;;    each service pulls from its in and pushes work to an internal job queue.
;;    its internal threadpool processes jobs in memory, then pushes results to a
;;    result queue.  results are pushed to out in order by a single writer.

;;  services have data-ins that we can push work to.
;;    How should we push work?

;;       Streaming - have our parent process (via the repl)
;;       push work in some load-balancing fashion, or just
;;       round-robin it.  We can look at some load balancing algo.

;;       In this case, we'd just keep selecting processes to push input
;;       to until we hit some backpressure.

;;       Then we have a separate process just pulling from data-outs from
;;       all the processes and merging into a single result chan.

;;if we keep everything in memory, each service has an in and out channel.
;;so we can get work from out.

;;we can merge a horde's output channels into one public facing one.


;;something like this, where we have n threads 1:1 with
;;horde services, pulling work from merged input and processing
;;results, then pulling result from output and pushing to
;;merged out.

#_
(defn producer->consumer!! [n out f jobs]
  (let [;jobs    (async/chan 10)
        done?   (atom 0)
        res     (async/chan n)
        workers (dotimes [i n]
                  (async/thread
                    (loop []
                      (if-let [nxt (async/<!! jobs)]
                        (let [res (f nxt)
                              _   (async/>!! out res)]
                          (recur))
                        (let [ndone (swap! done? inc)]
                          (when (= ndone n)
                            (do (async/close! out)
                                (async/>!! res true))))))))]
    res))

;;number of processes n.
;;naive load-balancing.....
;;submitting work to horde services is done via ins.
;;have a thread that pulls from horde-in and tries to push work
;;to the next available in within ins.
;;register work in flight?
;;we can register a thread per service, and have it looping, trying
;;to pull work and push results relative to a service.
;;but then we get contention.
(defn ->horde [n expr]
  (let [svcs (->> (range n)
                  (pmap (fn [idx] (mp/service expr)))
                  vec)
        ins  (-> svcs (mapv :in-chan))
        outs (-> svcs (mapv :out-chan))]
    ;;we want one input that gets farmed out to different services
    ;;we can load-balance naively with round robin, or query process for
    ;;cpu utilization, dunno.
    ;;and one output that merges ins.
    {:services svcs :ins ins :outs outs}))

;;cpu reservation
;;we'd like to reserve cpus and keep threads local to a socket.
;;we can provide hexadecimal encoded bitmasks to say which cpus to reserve.
;;so in the case of a 96-core system, if we want to reserve cores 1-8, we want
;;the bits for 1-8 to be set.
;;so an 8-bit bitset, which is 2 bytes, which is FF in hex.




;;fmap akin to hazeldemo's.
;;we want to be able to map a function over input(s).
;;So, given a horde, which is basically a bunch of services coordinating over in,
;;we send them work and get results, they apply f to the work and pack results.

;;we'll do all this in memory for now.


;;  Alternately, use a durable queue to create work.
;;      Each process has its own input queue it reads from.
;;      we enqueue work (in a round robin fashion) to each queue.

;;  Or there's a centrally managed queue, and each process gets its own tailer.
;;     Processes try to grab work from the queue (will likely create contention!).
;;;      - submit results to a results queue (also possible contention) or write to
;;         some ephemeral location.
;;     This is a much more passive strategy.

#_
(defn simple-q [q-host {:keys [worker-count work-name result-name
                               p-timeout t-timeout retries bound]
                        :or {worker-count 1 work-name (str (gensym "Q") "work")
                             result-name  (str (gensym "Q") "results")
                             p-timeout 10 t-timeout 10 retries 3
                             bound 10000}}]
  (let [input      (a/chan bound) ;;pending work.
        output     (a/chan bound) ;;results chan.
        halt       (a/chan (a/dropping-buffer 1))
        put-work   (fn pw [itm]
                     (loop [n retries]
                       (when (pos? n)
                         (if-not (dq/put! q-host work-name itm p-timeout)
                           (recur (unchecked-dec n))))))]
    ;;producer
    (a/go-loop []
      (if-let [[v ch] (a/alts! [halt input])]
        (if (identical? ch halt)
              ;;stop handling work, cleanup
              ;;close input and output channels.
              (do (a/close! input)
                  (a/close! output)
                  (println [:q work-name :halted]))
              ;;process more work.
              (do (put-work v)
                  (recur)))))

    ;;consumer, we poll the results queue and drain as much as possible
    ;;onto the results chan.  This shouldn't be compute intensive, although
    ;;we can probably do a worker thread here to prevent tying up the
    ;;go threadpool.
    (a/thread (loop []
                (let [size (atom 0)]
                  (->> (dq/immediate-task-seq q-host result-name) ;;pull all results we see.
                       (map (fn [tsk]
                              (swap! n inc)
                              (dq/complete! tsk)
                              (deref tsk)))
                       (a/onto-chan!! output false))
                  (if (pos? @size) ;;if we processed results, just recur and check.
                    (recur)
                    (do (Thread/sleep 10) ;;poll for 10ms.
                        (recur))))))))
