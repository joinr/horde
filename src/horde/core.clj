(ns horde.core
  (:require [clj-commons.durable-queue :as dq]
            [clojure.core.async :as a])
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

;;we could just have a global default queue location.

(defn push-work [q item] (dq/put! q :work item))
(defn get-work  [q]      (dq/take! q :work 10 :timed-out))

;;work is enqueued as a task, tasks are pending until they're
;;taken from the queue, then they're in-progress until completed.
;;our workflow should be to get-work (should retrieve a task obj).
;;we create producer/consumer system where:
;;work is queued as a task

;;workers pull work off the work queue, eval or otherwise process it
;;(e.g. if it's a runnable just invoke), then place the result on
;;the results queue.

;;we have a couple of options here:  we could take the future-based approach
;;and return futures that represent the pending work item.  This only resolves
;;once the task is completed.  Instead of getting a thread from the executor svc,
;;we queue work, where the work describes where to place the result.
;;When the work is done, the task is completed, and the result is delivered
;;to the appropriate promise.  Calling thread can deref and block until delivery.

;;If we don't care about order, we maintain a results queue or channel.
;;Work is queued, work is picked up, results are computed, task is completed,
;;results pushed to results queue.

;;Caller polls from results queue to build a results channel. It would be nice if we
;;had callbacks for on-change.

;;A completed task should deliver a result to a promise.

(def q-config {:location "/tmp" :opts {}})

;;a horde implements ExecutorService, so we can submit runnables etc.
;;so the horde's ES will implement something like future-call, where we
;;invoke on pool, where one of the pools is chosen.

;;ideally we have the ability to swap out the es for future with these.

;;so we could express them as independent workers (how to cancel them?)

;;single-threaded ES gets work (e.g. via submit) [handler]
;;pushes job onto work queue, creates promise and stores in pending results.
;;workers pull task from work queue, then push result and mark completed.
;;handler pulls results and delivers promises.

;;alternately....
;;single-threaded ES gets work (e.g. via submit) [handler]
;;pushes job onto work queue.
;;workers pull task from work queue, then push result and mark completed.
;;handler pulls results and pushes results onto results queue/chan.

;;we can probably use some combination of immediate-task-seq and polling with
;;timeouts to get results back.

;;we can implement this with e.g., core.async thread or go-loop(s) handling job placement
;;and results fulfillment.
;;I guess we just poll every k ms.  When we find work, we want to drain tasks.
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
