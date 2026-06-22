package main

import (
	"errors"
	"flag"
	"log"
	"net/http"
)

var addr string

func main() {
	flag.StringVar(&addr, "addr", "localhost:8000", "server address")
	flag.Parse()

	srv := http.Server{
		Addr:    addr,
		Handler: InitHandler(),
	}

	err := srv.ListenAndServe()
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("failed to listen server: %s", err)
	}
}
