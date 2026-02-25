(ns horde.core
  (:import [net.openhft.affinity Affinity AffinityStrategies AffinityStrategy
            AffinityThreadFactory AffinityLock]
           [java.util.concurrent ExecutorService Executors]))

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

;;ultimately, we want to have an api that can spawn a process-based executor service,
;;then within each ES, we spawn a worker threadpool of affine threads that are pinned to
;;the process's cores.

;;So if we have our target 96-core system, we have chunks of 8, we want 96/8 ->
;;12 processes spawned. each process should init an affinity threadpool of 8
;;threads (1 per core). We "could" try to do something akin to a shared
;;classloader to help resolve classes over IPC (which impeded hazelcast) so e.g.
;;if we have an anonymous function static class we can ask for someone to send
;;it to us. it's possible we have class name collisions though. Might need to
;;think about resolving these somehow (hashing classes and comparing bytecode)
;;to see if we can prove we already have them (downside is dependent classes are
;;going to have different names in the bytecode too.....oof!)

;;in the simple case we just disallow tasks that involve unresolved functions.

;;so we have 96 workers distributed across multiple jvms and pegged to single
;;cores. when we submit tasks to the executor service, those tasks get pushed to
;;a workq for IPC, which any of the 96 workers can pick up. When the worker
;;succeeds, the result is pushed to a result queue. Our caller should be picking
;;results off the result queue.

;;We can return a channel or a seq for the result queue.  We don't assume order
;;at all for now to maximize throughput.  We can look at doing that at some point...

;;so our api is something like
;;(defn horde [processes threads {:keys [jvm-opts java-cmd]}])
;;we assume we're running on the same classpath as the parent process.
;;so just scrape the classpath args from parent and inject.

;;ex: spawn a horde of 12 processes, where each process has 8 core-affinity
;;worker threads
;;(->horde 12 8 {:java-cmd "java" :jvm-opts ["-Xmx2g" "-Xmx2g"]})
;;-Daffinity.reserved=2
#_
(defn horde-init [cpu0 workers work results error]
  (let [svc           (affinity-based-thread-pool workers "horde-workers")
        work-queue    (cues/queue work)
        results-queue (cues/queue results)
        error-queue   (cues/queue error)]
    ;;init the local work pool.
    (dotimes [i workers]
      (.submit svc
               (fn [] (let [tailer    (q/tailer work-queue ::tailer)
                            resulter  (q/appender results-queue ::results)]
                        (loop []
                          (if-let [nxt (cues/read!! tailer)]
                            (let [res (nxt)
                                  _   (cues/write resulter res)]
                              (recur))))))))
    svc))

;;need to figure out the transport layer.
;;when work comes in, we wrap it and push to the work queue.
;;something is pulling work off the work queue and finding
;;an open worker.  alternately, workers are pulling from the work
;;queue and invoking on worker.
(let [work     (cues/make-queue "work-queue")
      results  (cues/make-queue "results-queue")
      error    (cues/make-queue "error-queue")]
  )
;;a horde implements ExecutorService, so we can submit runnables etc.
;;so the horde's ES will implement something like future-call, where we
;;invoke on pool, where one of the pools is chosen.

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



;;JavaProcessConfig jvmConfig = new SimpleJavaProcessConfig(JVMType.CLIENT, 2, 8, 256);
;;JavaProcessExecutorService jvmPool = new JavaProcessPoolExecutor(new JavaProcessManagerFactory<>(jvmConfig), 10, 20, 2);

;; JavaProcessConfig jvmConfig = new SimpleJavaProcessConfig(JVMType.CLIENT, 2, 8, 256);
;; JavaProcessExecutorService jvmPool = new JavaProcessPoolExecutor(new JavaProcessManagerFactory<>(jvmConfig), 10, 20, 2);



;; public class GetCpuExampleMain {
;;                                 public static void main(String... ignored) {
;;                                                                             int ap = Runtime.getRuntime().availableProcessors();
;;                                                                             System.out.println(ap + "  " + AffinitySupport.getCpu() + "  " + AffinitySupport.getAffinity());
;;                                                                             for (int i = 0; i < ap; i++) {
;;                                                                                      AffinitySupport.setAffinity(1 << i);
;;                                                                                      System.out.println(ap + "  " + AffinitySupport.getCpu() + "  " + AffinitySupport.getAffinity());
;;                                                                                      }
;;                                                                             }
;;                                 }
