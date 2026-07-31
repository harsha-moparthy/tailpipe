// tailpiped is the tailpipe collector daemon: OTLP/HTTP (JSON) traces in,
// tail-sampled + payload-policed segments and per-tenant spend out.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/harsha-moparthy/tailpipe/internal/pipeline"
)

func main() {
	cfgPath := flag.String("config", "configs/tailpiped.json", "path to config file")
	flag.Parse()

	cfg, err := pipeline.LoadConfig(*cfgPath)
	if err != nil {
		log.Fatalf("config: %v", err)
	}
	p, err := pipeline.New(cfg)
	if err != nil {
		log.Fatalf("init: %v", err)
	}
	if err := p.Start(); err != nil {
		log.Fatalf("start: %v", err)
	}
	fmt.Printf("tailpiped listening on %s (storage %s)\n", p.Addr(), cfg.StorageDir)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	<-sig
	fmt.Println("shutting down")
	if err := p.Shutdown(context.Background()); err != nil {
		log.Fatalf("shutdown: %v", err)
	}
}
