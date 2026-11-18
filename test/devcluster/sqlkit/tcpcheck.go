package main

import (
	"flag"
	"fmt"
	"net"
	"os"
	"time"
)

// runTCPCheck opens one TCP connection and reports "open" (exit 0) or "refused/timeout" (exit 4).
// Calico and kube-network-policies drop silently, so a blocked connection shows as a timeout.
func runTCPCheck(args []string) error {
	fs := flag.NewFlagSet("tcpcheck", flag.ExitOnError)
	timeout := fs.Duration("timeout", 4*time.Second, "")
	_ = fs.Parse(args)
	if fs.NArg() != 1 {
		return fmt.Errorf("tcpcheck host:port")
	}
	addr := fs.Arg(0)
	start := time.Now()
	c, err := net.DialTimeout("tcp", addr, *timeout)
	el := time.Since(start).Round(time.Millisecond)
	if err != nil {
		fmt.Printf(`{"addr":%q,"open":false,"after":%q,"err":%q}`+"\n", addr, el.String(), shortErr(err))
		os.Exit(4)
	}
	_ = c.Close()
	fmt.Printf(`{"addr":%q,"open":true,"after":%q}`+"\n", addr, el.String())
	return nil
}
