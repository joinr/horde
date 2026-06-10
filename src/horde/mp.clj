(ns horde.mp
  (:require [babashka.process :refer [shell process exec]]
            [taoensso.nippy :as nippy]
            [clojure.java.io :as jio])
  (:import [org.apache.commons.io.output QueueOutputStream]
           [org.apache.commons.io.input QueueInputStream]
           [java.lang.management ManagementFactory]
           [java.io DataOutputStream DataInputStream]))


(def jvm-name (.getName (ManagementFactory/getRuntimeMXBean)))
(def mypid (-> (clojure.string/split jvm-name #"\@") (nth 0)))
(defn get-cp []
  (str \" (System/getProperty "java.class.path") \: \"))

;;We'd like a simple abstraction around our processes.
;;We'll wrangle them together and just shove data through their
;;in, pulling from their out whenever we get one that shows up.
;;Can we poll processes?
;;I'm guessing - since we're io bound - we can have core.async
;;just polling results from processes and pushing them around.
;;can we deserialize?

;;simplest lame idea is to just spawn a process, and have its
;;in and out bound to DataInput DataOutput streams.
;;internally, the process will inherit the classpath of our
;;process.

;;user.dir, java.class.path

#_
(defn streamtst [n]
  (with-open [out       (QueueOutputStream.) ;;what we write to.
              in        (.newQueueInputStream out)
              data-out  (DataOutputStream. (jio/output-stream out))
              data-in   (DataInputStream.  (jio/input-stream in))]
    (dotimes [i n]
      (println "freezing!")
      (nippy/freeze-to-out! data-out {:hello "world"})
      (.flush data-out)
      (println "thawing!")
      (prn  (nippy/thaw-from-in! data-in)))))



;;all this guy does is listen for expressions to eval.
;;callables.  have to be serialized through nippy though,
;;and accessible from the classpath.
(defn echo-listener []
  (with-open [;;out       (QueueOutputStream.) ;;what we write to.
              ;;in        (.newQueueInputStream out)
              data-out  (DataOutputStream. (jio/output-stream System/out))
              data-in   (DataInputStream.  (jio/input-stream System/in))
              log       (jio/writer (jio/file (str  "log-" mypid ".edn")))]
    (.write log  (with-out-str (prn {:initialized "log"})))
    (.flush log)
    (loop [nxt (nippy/thaw-from-in! data-in)]
      (when (not= nxt ::stop)
        (nippy/freeze-to-out! data-out {:pid mypid :echo nxt})
        (.flush data-out)
        (.write log (with-out-str (prn nxt)))
        (.flush log)
        (recur (nippy/thaw-from-in! data-in))))))

(def the-script
  '(do (require 'horde.mp)
       (spit "log.txt" (str (System/currentTimeMillis)))
       (horde.mp/echo-listener)))

(defn worker [& {:keys [init] :or {init the-script}}]
  (let [res (process {} "java" "-cp" (get-cp)  "clojure.main"
                     "-e"  (str the-script))
        data-in  (DataInputStream. (jio/input-stream (:out res)))
        data-out (DataOutputStream. (jio/output-stream (:in res)))]
    (assoc res :data-in data-in :data-out data-out)))

(defn push-val! [{:keys [data-out] :as proc} v]
  (nippy/freeze-to-out!  data-out v )
  (.flush data-out))

(defn get-val! [{:keys [data-in] :as proc}]
  (nippy/thaw-from-in!  data-in))

;;we can also chunked values for processing instead of paying per-call serialization tax.

;;we should be able to wrap procs in channels too and just pull results nicely.

;;once we have a worker, a horde is multiple workers.
;;Each worker is a separate JVM process with a pinned threadpool.
;;Much like our hazelcast impl, it serves to pull work (thunks via clojur.core/partial)
;;off the queue, eval them, then send to a result.

;;So we'll have (internally) an unordered pmap pulling items from data-in, processing them,
;;writing to data-out.  This is identical to our producer-consumer queue from before.

;;Processing is just invocation by default.  If it's an instance of Ifn, we just invoke it,
;;pack the results, and send to out.

;;the most generic worker is the one.
(defn simple-service []
  )
#_
(def default-cmd
  ["java -cp" (System/getProperty "java.class.path") "clojure.main"
   "-e " (with-out-str (pr (str the-script)))])

(comment
  (def proc (worker))
  (dotimes [i 10] (push-val! proc {:msg i}))
  ;;nil

  (dotimes [i 10] (println (get-val! proc)))
  ;; {:pid 9161, :echo {:msg 0}}
  ;; {:pid 9161, :echo {:msg 1}}
  ;; {:pid 9161, :echo {:msg 2}}
  ;; {:pid 9161, :echo {:msg 3}}
  ;; {:pid 9161, :echo {:msg 4}}
  ;; {:pid 9161, :echo {:msg 5}}
  ;; {:pid 9161, :echo {:msg 6}}
  ;; {:pid 9161, :echo {:msg 7}}
  ;; {:pid 9161, :echo {:msg 8}}
  ;; {:pid 9161, :echo {:msg 9}}
  )
