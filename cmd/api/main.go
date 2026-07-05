package main

import (
	"github.com/leedeen01/CustomerAnalytics/internal/ingest"
	"log"
	"net/http"
)

func main() {
	pub := ingest.StubPublisher{} // the fake courier
	h := ingest.NewHandler(pub)   // inject it into the clerk

	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/events", h.ServeEvents) // Go 1.22+ method pattern
	// log that we're starting, then http.ListenAndServe(":8080", mux)
	log.Println("Starting server on :8080")
	err := http.ListenAndServe(":8080", mux)
	if err != nil {
		panic(err) // or log.Fatal(err)
	}
	// ListenAndServe returns an error — don't ignore it
}
