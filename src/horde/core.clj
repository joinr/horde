(ns horde.core
  (:require [qbits.tape [queue :as tq] [async :as qasync]]
            [cues.queue :as cues]
            [clojure.core.async :as a]
            [taoensso.nippy :as nippy]
            [horde.mp :as mp]
            [horde.affinity :as affinity])
  (:import #_
           [com.github.arunsoman.ipc.mappedbus MappedBusReader MappedBusWriter
            MappedBusMessage
            MemoryMappedFile]))

(set! *warn-on-reflection* true)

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

(defn basic-worker [x] )

;;fmap akin to hazeldemo's.
;;we want to be able to map a function over input(s).
;;So, given a horde, which is basically a bunch of services coordinating over in,
;;we send them work and get results, they apply f to the work and pack results.
