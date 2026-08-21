package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"nimbusKV/internal/cluster"
)

func main() {
	host := flag.String("host", "0.0.0.0", "Address to bind")
	port := flag.String("port", "8000", "Port to run the server on")
	advertise := flag.String("advertise", "", "Public URL of this node (default http://localhost:<port>)")
	peersFlag := flag.String("peers", "", "Comma-separated cluster member URLs. Empty starts a single-node cluster.")
	dataFile := flag.String("data", "", "Path to the persistence file")
	heartbeat := flag.Duration("heartbeat", 200*time.Millisecond, "Leader heartbeat interval")
	electionMin := flag.Duration("election-min", 800*time.Millisecond, "Minimum election timeout")
	electionMax := flag.Duration("election-max", 1500*time.Millisecond, "Maximum election timeout")
	flag.Parse()

	if *advertise == "" {
		if v := os.Getenv("NIMBUS_ADVERTISE"); v != "" {
			*advertise = v
		} else if id, app := os.Getenv("FLY_MACHINE_ID"), os.Getenv("FLY_APP_NAME"); id != "" && app != "" {
			*advertise = fmt.Sprintf("http://%s.vm.%s.internal:%s", id, app, *port)
		}
	}
	if *peersFlag == "" {
		*peersFlag = os.Getenv("NIMBUS_PEERS")
	}
	if *dataFile == "" {
		if v := os.Getenv("NIMBUS_DATA"); v != "" {
			*dataFile = v
		} else if _, err := os.Stat("/data"); err == nil {
			*dataFile = "/data/kvstore.json"
		}
	}

	adv := *advertise
	if adv == "" {
		adv = "http://localhost:" + *port
	}

	path := *dataFile
	if path == "" {
		path = fmt.Sprintf("kvstore_data_%s.json", *port)
	}

	node := cluster.NewNode(cluster.Config{
		URL:                adv,
		DataFile:           path,
		Seeds:              cluster.ParsePeers(*peersFlag),
		HeartbeatInterval:  *heartbeat,
		ElectionTimeoutMin: *electionMin,
		ElectionTimeoutMax: *electionMax,
	})
	node.Start()

	addr := *host + ":" + *port
	server := &http.Server{Addr: addr, Handler: node.Handler()}

	go func() {
		log.Printf("NimbusKV listening on %s advertise=%s", addr, adv)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop
	node.Stop()
	_ = server.Close()
}
