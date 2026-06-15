;;wrappers around the openhft affinity lib to help us setup
;;managed threadpools with pinned threads.  hopefully
;;portable without needing os specific jank.
(ns horde.affinity
  (:import [net.openhft.affinity Affinity AffinityStrategies AffinityStrategy
            AffinityThreadFactory AffinityLock]
           [java.util.concurrent ExecutorService Executors]))
(set! *warn-on-reflection* true)

;;"[Lnet.openhft.affinity.AffinityStrategy;"

(defmacro typed-array [type xs]
  `(let [xs# ~xs
         res# (make-array ~type (count xs#))]
     (dotimes [i# (count xs#)]
       (aset res# i# (nth xs# i#)))
     res#))

(defn strats ^net.openhft.affinity.AffinityStrategy/1
  [& xs]
  (typed-array net.openhft.affinity.AffinityStrategy (vec xs)))

;;[Lnet.openhft.affinity.AffinityStrategy;

(defn affinity-based-thread-pool
  ^ExecutorService [^long total-threads ^String pool-name]
  (Executors/newFixedThreadPool total-threads
                                (AffinityThreadFactory.
                                 pool-name
                                 (strats AffinityStrategies/SAME_CORE
                                         AffinityStrategies/DIFFERENT_SOCKET
                                         AffinityStrategies/ANY))))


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
