;;wrappers around the openhft affinity lib to help us setup
;;managed threadpools with pinned threads.  hopefully
;;portable without needing os specific jank.
(ns horde.affinity
  (:import [net.openhft.affinity Affinity AffinityStrategies AffinityStrategy
            AffinityThreadFactory AffinityLock]
           [java.util.concurrent ExecutorService Executors]
           [java.util BitSet]))
(set! *warn-on-reflection* true)

;;"[Lnet.openhft.affinity.AffinityStrategy;"

(defmacro typed-array [type xs]
  (let [res  (with-meta (gensym "res")
               {:tag 'net.openhft.affinity.AffinityStrategy/1})]
    `(let [xs# ~xs
           ~res (make-array ~type (count xs#))]
       (dotimes [i# (count xs#)]
         (aset ~res i# ^{:tag ~type} (nth xs# i#) ))
       ~res)))

(defn strats ^net.openhft.affinity.AffinityStrategy/1
  [& xs]
  (typed-array net.openhft.affinity.AffinityStrategy (vec xs)))

;;[Lnet.openhft.affinity.AffinityStrategy;
;;need to test this to see if affinity matters in practice.
;;might be able to get away with not dealing with this.  On windows it's harder
;;(currently) to mess with affinity (due to bullshit powershell stuff), but we
;;can pretty easily use taskset when launching the java process to setup our stuff on linux.
;;We should allow this to be driven by envarg as well.
(defn affinity-based-thread-pool
  "Attempts to create a bounded threadpool where each thread is pinned to a single core.
   If caller is confident of the underlying hardware, you can specify the size of the pool,
   which should be 1 thread : 1 core.  E.g., on a 96-core system, we might specify 96."
  (^ExecutorService [^long total-threads ^String pool-name]
   (Executors/newFixedThreadPool total-threads
                                 (AffinityThreadFactory.
                                  pool-name
                                  (strats AffinityStrategies/SAME_SOCKET
                                          AffinityStrategies/DIFFERENT_CORE
                                          AffinityStrategies/ANY))))
  (^ExecutorService [] (affinity-based-thread-pool
                        (.availableProcessors (Runtime/getRuntime))
                        (str (gensym "pool")))))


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
                (let [^BitSet res (.clone bs)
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


#_
(defn guess-physical-cores
  "Hueristic used to account for likely prevalent
   hyperthreading influencing the supposed available
   processor count.  For some runs, we would like to
   stick close to the logical core count.  A useful
   heuristic is to just divide by 2.
   It's more ideal to just set the core count yourself."
  []
  (let [n (.availableProcessors (Runtime/getRuntime))]
    (case n
      1 1
      (quot n 2))))

;;-any load balancing?
;;-options to specify which workers get the work?

#_
(def es (affinity-based-thread-pool 4 "mypool"))

#_
(def al (AffinityLock/acquireCore))
;; ExecutorService es = Executors.newFixedThreadPool(4,
;;                                                   new AffinityThreadFactory("worker",
;;                                                                             AffinityStrategies.SAME_CORE,
;;                                                                             AffinityStrategies.DIFFERENT_SOCKET,
;;                                                                             AffinityStrategies.ANY));
;; es.submit(() -> {
;;                  // your task here
;;                  });
;; System.out.println("\nThe assignment of CPUs is\n" + AffinityLock.dumpLocks());


;; The library is really design to bind threads to their own isolated core
;; rather than bind multiple threads to the same pool of cores. You can do this
;; however by using AffinitySupport.

;; You could do

;; AffinityLock lock = AffinitySupport.acquireLock(false); // false if you don't want the thread creating this to be bound.

;; // in each thread you want to add to this
;; Affinity.setAffinity(lock.cpuId()); 

;; This will bind all the threads which call this to the same CPU. Binding
;; multiple threads to a core (both cpus on a hyperthreading pair) is a little
;; tricky but it could be done.

;; Note: you can do anything you want with this pattern.

;; BitSet affinity = new BitSet(Runtime.getRuntime().availableProcessors());

;; // set as many cpus as you want
;; affinity.set(cpu);

;; // run in each thread you want to add to a pool of cpus.
;; Affinity.setAffinity(affinity);

;; This way you can for example add all the threads of an ExecutorService to say 2 cores.

;; -- Peter.


;; public class GetCpuExampleMain {
;;     public static void main(String... ignored) {
;;         int ap = Runtime.getRuntime().availableProcessors();
;;         System.out.println(ap + "  " + AffinitySupport.getCpu() + "  " + AffinitySupport.getAffinity());
;;         for (int i = 0; i < ap; i++) {
;;             AffinitySupport.setAffinity(1 << i);
;;             System.out.println(ap + "  " + AffinitySupport.getCpu() + "  " + AffinitySupport.getAffinity());
;;         }
;;     }
;; }
