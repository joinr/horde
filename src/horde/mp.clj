(ns horde.mp
  (:require [babashka.process :refer [shell process exec] :as p]
            [taoensso.nippy :as nippy]
            [clojure.java.io :as jio]
            [clojure.core.async :as a])
  (:import [java.lang.management ManagementFactory]
           [java.io DataOutputStream DataInputStream]))

(set! *warn-on-reflection* true)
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
  (with-open [data-out  (DataOutputStream. (jio/output-stream System/out))
              data-in   (DataInputStream.  (jio/input-stream System/in))
              log       (jio/writer (jio/file (str  "log-" mypid ".edn")))]
    (.write log  (str (with-out-str (prn {:initialized "log"}))))
    (.flush log)
    (loop [nxt (nippy/thaw-from-in! data-in)]
      (when (not= nxt ::stop)
        (nippy/freeze-to-out! data-out {:pid mypid :echo nxt})
        (.flush data-out)
        (.write log (str (with-out-str (prn nxt))))
        (.flush log)
        (recur (nippy/thaw-from-in! data-in))))))

(def the-script
  '(do (require 'horde.mp)
       (spit "log.txt" (str (System/currentTimeMillis)))
       (horde.mp/echo-listener)))

(defn worker [& {:keys [java-cmd jvm-opts init] :or
                 {init the-script
                  java-cmd "java"}}]
  (let [args (concat [java-cmd "-cp" (get-cp)] jvm-opts
                     ["clojure.main" "-e"  (str init)])
        res (apply process {} args)
            #_(process {} java-cmd "-cp" (get-cp)  "clojure.main"
                       "-e"  (str init))
        data-in  (DataInputStream.  (:out res))
        data-out (DataOutputStream.  (:in res))]
    (assoc res :data-in data-in :data-out data-out)))

(defn push! [^DataOutputStream data-out v]
  (nippy/freeze-to-out!  data-out v )
  (.flush data-out))

(defn get!  [^DataInputStream data-in]
  (nippy/thaw-from-in!  data-in))

(defn push-val! [{:keys [data-out] :as proc} v]
  (push! data-out v))

(defn get-val! [{:keys [data-in] :as proc}]
  (get!  data-in))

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

;;We'll maintain an output channel

;;we just want to map on-input from in to out, this is akin to transducing
;;over a channel.
(defn map-process [on-input]
  (with-open [data-out  (DataOutputStream. (jio/output-stream System/out))
              data-in   (DataInputStream.  (jio/input-stream System/in))
             log        (jio/writer (jio/file (str  "log-" mypid ".edn")))]
    (.write  log   (str    (with-out-str (prn {:initialized mypid}))))
    (.flush  log)
    (binding [*err* log]
      (loop []
        (let [nxt (nippy/thaw-from-in! data-in)]
          (when (not= nxt ::stop)
            (do (nippy/freeze-to-out! data-out (on-input nxt))
                (.flush data-out)
                (recur))))))))

;;provide a service abstraction wrapping a process record.
;;process will have >in and <out channels (caller specified optionally).
;;  input pushed to >in will be pulled off and serialized to process's in as
;;  binary nippy data.

;;  on process pid ->
;;    process will pull input from in, thaw it, and
;;    apply on-input.  result will be frozen and pushed to out.

;;output from stdout is pulled to <out.

;;exceptions will cause process to write to its log and terminate.
;;terminated process will close channels.

(defn fn->symbol [f]
  (when (fn? f)
    (let [xs  (-> f
                  type
                  (#(.getName ^Class %))
                  (clojure.string/split #"\$"))]
      (when (== (count xs) 2)
        (apply symbol xs)))))

(defn service [on-input & {:keys [in-chan out-chan]}]
  (let [>in  (or in-chan  (a/chan 1000))
        <out (or out-chan (a/chan 1000))
        on-input (if (fn? on-input) ;;coerce functions into resolvable symbols.
                   (if-let  [f (fn->symbol on-input)]
                     f
                     (throw (ex-info "cannot invoke anonymous functions directly
                                     on remote proces!"
                                     {:in on-input})))
                   on-input)
        f (if (or (symbol? on-input) ;;either a symbol or program seq.
                  (seq on-input))
               `(let [f# ~on-input]
                  (horde.mp/map-process f#)))
        my-script `(do (require 'horde.mp)
                       (horde.mp/map-process ~on-input))
        _ (println [:starting-service my-script])
        proc (worker :init my-script)
        {:keys [data-in data-out]} proc
        grabber (future (loop []
                          (when-let [nxt (a/<!! >in)]
                            (push! data-out nxt) ;;submit to process.
                            (recur)))) ;;push to
        spitter (future (loop []
                          (when-let [res  (get! data-in)]
                            (a/>!! <out res)
                            (recur)))) ;;pull from out
        kill (fn []
               (a/close! >in)
               (a/close! <out)
               (->> [grabber spitter] (mapv future-cancel))
               (p/destroy-tree proc))]
    (assoc proc :in-chan >in :out-chan <out :kill kill)))

;;simple api for working with services directly.
(defn push-service! [{:keys [in-chan]} v]
  (a/put! in-chan v))
(defn get-service! [{:keys [out-chan]}]
  (a/<!! out-chan))
(defn kill-service! [{:keys [kill]}]
  (kill)
  nil)

#_
(service '(fn [x] {:processed x}))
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

;;service tst
(comment
  (def svc (service '(fn [x] {:processed x})))
  (let [in (-> svc :in-chan)]
    (doseq [x (range 100)]
      (a/put! in x)))
  (let [out (-> svc :out-chan)]
    (doseq [x (range 100)]
      (println (a/<!! out))))
  ;; ...
  ;; {:processed 93}
  ;; {:processed 94}
  ;; {:processed 95}
  ;; {:processed 96}
  ;; {:processed 97}
  ;; {:processed 98}
  ;; {:processed 99}
  ;;We can have anonymous functions in service expressions since they will
  ;;be eval'd at runtime and aren't shared. Anything sent over the wire needs to
  ;;be resolvable though.
  (def evaler (service '(fn [expr] (eval expr))))
  (push-service! evaler '(+ 1 2))
  (get-service! evaler) ;;3
  ;;so now we have a high level scripting layer for process coordination.
  ;;we get binary in/out via nippy, as well as arbitrarily complicated
  ;;out of band processing if we just lift that into the service script
  ;;or the service function being used.
)
