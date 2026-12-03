package main

import (
	"log"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	r := NewRelayFromEnv()
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	go func() {
		if err := r.Start(); err != nil {
			log.Printf("[linkwin] startup failed: %v", err)
			os.Exit(1)
		}
	}()
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	log.Printf("[linkwin] shutting down")
	_ = r.Close()
}
