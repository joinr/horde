(ns horde.core
  (:require [qbits.tape [queue :as tq] [async :as qasync]]
            [cues.queue :as cues]
            [clojure.core.async :as a]
            [taoensso.nippy :as nippy])
  (:import [net.openhft.affinity Affinity AffinityStrategies AffinityStrategy
            AffinityThreadFactory AffinityLock]
           [java.util.concurrent ExecutorService Executors]
           [net.viktorc.pp4j.api
            JavaProcessConfig
            JavaProcessExecutorService]
           [com.github.arunsoman.ipc.mappedbus MappedBusReader MappedBusWriter
            MappedBusMessage
            MemoryMappedFile]))

(set! *warn-on-reflection* true)
;;String fileName, long fileSize, int recordSize
(defn ->mem-reader ^MappedBusReader [^String path & {:keys [file-size record-size]
                                                     :or {file-size 100000
                                                          record-size 32}}]
  (MappedBusReader. path (long file-size) (long record-size)))

(defn ->mem-writer ^MappedBusWriter  [^String path & {:keys [file-size record-size]
                                                      :or {file-size 100000
                                                           record-size 32}}]
  (MappedBusWriter. path (long file-size) (long record-size) true))

;;a little wrapper for variable sized byte arrays that lets us wrap
;;messages.  We'll encode it a length + bytearray.
;;so when we read, we know th first value is an int length,
;;which is the size of the byte array to read.

;;we could have a combination mmap file and kv store.
;;if the messages are small enough, the just go into the mmap file.
;;unclear how big or small our messages are.  Most of the file-based stuff
;;is fixated on static record sizes.  This makes it easy to allocate
;;a new record.
;;Could we allocate large chunks?  Instead of split records,
;;offset them?  Probably not with concurrency issues.

(deftype msg [^long len ^bytes xs ^:unsynchronized-mutable obj]
  MappedBusMessage
  (^void write  [this ^MemoryMappedFile mem ^long pos]
    (.putLong mem pos len) ;;first 8 bytes are length.
    ;;rest are read from bytearray.
    (.setBytes mem (unchecked-add pos 8) xs 0 len))
  (^void read  [this ^MemoryMappedFile mem ^long pos]
    (let [size (.getLong mem pos) ;;first 8 bytes are length.
          tgt  (byte-array size)
          bs (.getBytes mem (unchecked-add pos 8) xs 0 size)]     ;;rest are read from bytearray
      (set! obj (nippy/thaw bs))))
  (type [this] (int 0)))

(defn send! ^MappedBusWriter [^MappedBusWriter in msg]
  (let [^bytes bs (nippy/freeze msg)]
    (doto in (.write bs 0 (alength bs)))))

(defn recieve! [^MappedBusReader in msg]
  (when-let [nxt (.next in) ])
  (let [^bytes bs (.readBuffer msg)]
    (doto in (.write bs 0 (alength bs)))))

;;note: we'll use mappedbus for now, which is forward compatible
;;through java 21 or something.  It relies on unsafe, which is deprecated
;;then eliminated later, so we'll need to either migrate or have a backup
;;option to dynamically emit our own classes to use handle etc for java9+.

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

;;by default - inherit the classpath and home directory of the current
;;             jvm process, this allows the mirage of "in-process" comms.
;;             and allows things like shared libs/aot compiled stuff
;;             to work out of the box, so we get consistency ala hazelcast rcp.

;;alternately - allow caller to config java cmd to include addtl stuff.
;;caller can specify jvm opts for workers OOB, otherwise we'll inherit our host's.

;;ex: spawn a horde of 12 processes, where each process has 8 core-affinity
;;worker threads

;;(->horde 12 8 {:java-cmd "java" :jvm-opts ["-Xmx2g" "-Xmx2g"]})
;;-Daffinity.reserved=2

;;should translate to,

;;  xms/xmx 2g, stack size not as relevant...

;;JavaProcessConfig jvmConfig = new SimpleJavaProcessConfig(JVMType.CLIENT, 2, 2, 256);

;;  supplied Runnable/serializable onstart onstop methods for cleanup for each jvm process.
;;  spawn an executor service of 12 processes.

;;JavaProcessExecutorService jvmPool = new JavaProcessPoolExecutor(new JavaProcessManagerFactory<>(jvmConfig, onstart, onstop), 12, 12, 12);

;;we might have onstart be something like (partial init-horde horde-in horde-out), where init-horde
;;is responsible for
;; - requiring the current ns, changing to that,
;; - requiring the horde worker ns
;; - initializing the horder-worker with 8-core affinity worker threads
;; - listening to horde-in and writing to horde-out [maybe not necessary?]

;;if we can enumerate the processes, we can run stuff on them directly too (akin to doing ftask all in
;;hazelcast).


;;Might be WAY simpler to do something like construct our own process pool, bypassing ppjp.
;;Each process pool starts with process builder, and leverages aforementioned command infra for
;;starting jvm process.  It hooks up to the horde work queue and waits to process stuff.
;;ppjp using text-based base64 encoding to serialize commands, and doesn't allow you to have
;;control over the mapping of threadpool->process pool.  Each thread projects its callable to
;;a txt command that's read over stdin for the process, which then pushes work over stdout.
;;So there's a text serialization penalty here I don't like.  We also don't really need the
;;executor service as is....or more importantly, we'd "like" to have an abstract threadpool
;;that exposes execution for all the threads, except threads are mapped to the affine threadpool
;;per process.

;;So loosely,
;;  p1 [t1 t2 t3]
;;  p2 [t4 t5 t6]
;;  p3 [t7 t8 t9]
;;  p4 [t10 t11 t12]

;;en toto, on the calling process, we have a global threadpool for [t1 ... tt12],
;;where submitting a task to a thread means resolving which process the thread belongs to,
;;then pushing work to that process to that thread, then coming out.

;;we "could" create separate queues for each process.  Right now hazelcast is like this: each process
;;has its own message queue for work, with a pool of workers.  We send individual messages out and the hc
;;load balances between the message queues.

;;We can do the same with our cq model.  Just model each process with its own queue.
;;for seamless distributed work though (h scaling), we'd like to just share the cq and let
;;workers grab from it....what about contention?
;;do we buffer results and flush? Should be much faster for io bound work on the cq side.
;;there shouldn't be much contention for enqueuing since it's appending, really it's the
;;tailer that will be contending.

;;maybe we have independent message queues 1:process, but a shared results queue 1:horde.

;;then we expose an input channel that submits work to the message queues in a round robin
;;fashion (or whatever load balancing).

;;This seems substantially simpler.  We can control backpressure with core.async.
;;so we push work onto the horde in, which round-robins 


;; Transport
;; =========

;;need to figure out the transport layer.
;;when work comes in, we wrap it and push to the work queue.
;;something is pulling work off the work queue and finding
;;an open worker.  alternately, workers are pulling from the work
;;queue and invoking on worker.

;;we'll use a chroniclequeue wrapped by the tape lib for IPC.
;;there will be 2 transport layers: pushing working and pulling results.
;;thus we need 2 queues per horde.
;;  we default to temporary files normally, otherwise we can allow users
;;  to specify paths.  For now we'll have a work queue and a results queue
;;  living in ~/.horde/random-name-work
;;            ~/.horde/random-name-results

;;  each horde has its own transport layer
;;  each horde's transport layers will, by default, have a minimal
;;  roll over time, with a delete listener release action.  We don't care
;;  about data retention and replaying stuff, we're just abusing it as
;;  a low latency work queue.
;;  we can maybe mess with chunk size, but leave it alone for now.
;;  we want to delete the ephemeral queue folders once we're done.
;;     unless there is a user-specified retention facility for debugging,
;;     in which case we just don't apply the delete action.

;;  qbits.tape.async provides utilities for wrapping appenders and tailers
;;  in channels, so we get convenient access that way. So our horde can
;;  be abstracted using core.async fundementals.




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
