(defproject horde "0.1.0-SNAPSHOT"
  :description "FIXME: write description"
  :url "http://example.com/FIXME"
  :license {:name "EPL-2.0 OR GPL-2.0-or-later WITH Classpath-exception-2.0"
            :url "https://www.eclipse.org/legal/epl-2.0/"}
  :dependencies [[org.clojure/clojure "1.12.4"]
                 [io.zalky/cues "0.2.1"] ;;cues extends tape, so get both.
                 ;;[cc.qbits/tape "1.0.0-alpha47"]
                 #_
                 [org.clj-commons/durable-queue "0.2.0"]
                 [net.openhft/affinity "2026.2"]
                 [org.clojure/core.async "1.8.741"]
                 [net.viktorc/pp4j "3.0.2"]
                 [com.taoensso/nippy "2.15.3"
                  #_ #_
                  :exclusions [com.taoensso/encore com.taoensso/truss]]
                 [com.github.arunsoman.ipc/mapped-bus-ipc "0.0.5"]
                 [babashka/process "0.6.25"]
                 [commons-io/commons-io "2.22.0"]]
  ;;necessary for mappedbus
  )
