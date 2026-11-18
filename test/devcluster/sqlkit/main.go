// Command sqlkit is the dev-cluster test tool of the SQLOP-15 kit (docs/dev-cluster-testing.md).
//
// It runs inside the cluster, in the kit's own pods, and never against a cluster it was not
// installed into:
//
//	sqlkit seed      create the sample databases on their preferred primary (known schema, filler data,
//	                 FULL recovery, a full backup that starts the log chain), idempotent
//	sqlkit load      write rows with a per-database increasing id through the client Service and record
//	                 every acknowledged write (and every failure) in a ledger file
//	sqlkit check     prove that every acknowledged id is on the current primary exactly once, and report
//	                 the write outage the client saw
//	sqlkit watch     sample every member's availability-group roles and run a write probe per database per
//	                 member (the design's ground truth for "two primaries")
//	sqlkit analyze   evaluate a watch file: two primaries within one second, role samples per member
//	sqlkit tcpcheck  open one TCP connection (network policy checks)
//	sqlkit burn      keep N sessions of a target busy with CPU (Resource Governor test)
//	sqlkit sleep     idle until SIGTERM (a pod to exec checks from)
//
// Output is JSON (one object per line for streams, one document for results). Passwords are read
// from files and never printed.
package main

import (
	"fmt"
	"os"
	"os/signal"
	"syscall"
)

func usage() {
	fmt.Fprintln(os.Stderr, "usage: sqlkit seed|load|check|watch|analyze|tcpcheck|burn|sleep [flags]")
	os.Exit(2)
}

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	var err error
	switch os.Args[1] {
	case "seed":
		err = runSeed(os.Args[2:])
	case "load":
		err = runLoad(os.Args[2:])
	case "check":
		err = runCheck(os.Args[2:])
	case "watch":
		err = runWatch(os.Args[2:])
	case "analyze":
		err = runAnalyze(os.Args[2:])
	case "tcpcheck":
		err = runTCPCheck(os.Args[2:])
	case "burn":
		err = runBurn(os.Args[2:])
	case "sleep":
		// idle container for exec-based checks
		ch := make(chan os.Signal, 1)
		signal.Notify(ch, syscall.SIGTERM, syscall.SIGINT)
		<-ch
	default:
		usage()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "sqlkit:", err)
		os.Exit(1)
	}
}
