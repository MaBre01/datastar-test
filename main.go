package main

import (
	"bytes"
	"context"
	"html/template"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/lobre/eventbus"
	"github.com/starfederation/datastar-go/datastar"
)

var bus *eventbus.Bus

func main() {
	// Initialize bus, loading events from disk if the file exists.
	b, err := eventbus.NewFromFile("events.json")
	if err != nil {
		log.Printf("failed to load events.json, starting with empty bus: %v", err)
		b = eventbus.New()
	} else {
		log.Printf("initialized bus from events.json")
	}
	bus = b

	mux := http.NewServeMux()
	mux.HandleFunc("GET /", handleIndex)
	mux.HandleFunc("GET /update", handleUpdate)
	mux.HandleFunc("POST /submit", handleSubmit)

	srv := &http.Server{
		Addr:    ":8080",
		Handler: mux,
	}

	// Start HTTP server.
	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("ListenAndServe error: %v", err)
		}
	}()

	// Graceful shutdown on SIGINT / SIGTERM.
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop
	log.Printf("shutting down...")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := srv.Shutdown(ctx); err != nil {
		log.Printf("HTTP server shutdown error: %v", err)
	}

	if err := bus.SaveToFile("events.json"); err != nil {
		log.Printf("failed to save events: %v", err)
	} else {
		log.Printf("events saved to events.json")
	}

	log.Printf("bye")
}

// handleIndex renders the current state from the event log.
func handleIndex(w http.ResponseWriter, r *http.Request) {
	html := renderFromBus()
	if html == "" {
		http.Error(w, "failed to render", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(html))
}

// handleSubmit publishes a new event based on the submitted name.
func handleSubmit(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		http.Error(w, "invalid form", http.StatusBadRequest)
		return
	}

	name := r.FormValue("name")
	if name == "" {
		http.Error(w, "name is required", http.StatusBadRequest)
		return
	}

	// Topic "names", type "NameSubmitted", payload is the name string.
	ev := eventbus.NewEvent("names", "NameSubmitted", name)

	if err := bus.Publish(r.Context(), ev); err != nil {
		log.Printf("failed to publish event: %v", err)
		http.Error(w, "failed to publish event", http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func handleUpdate(w http.ResponseWriter, r *http.Request) {
	sse := datastar.NewSSE(w, r)

	sse.PatchElements(renderFromBus())

	// Buffer size 1: "refresh semantics" (we only care that something changed).
	sub, err := bus.Subscribe("names", 1)
	if err != nil {
		log.Printf("failed to subscribe: %v", err)
		http.Error(w, "failed to subscribe", http.StatusInternalServerError)
		return
	}
	defer sub.Close()

	ctx := sse.Context()

	for {
		select {
		case <-ctx.Done():
			// Client disconnected / SSE closed.
			return
		case _, ok := <-sub.C:
			if !ok {
				// Subscription was closed.
				return
			}
			sse.PatchElements(renderFromBus())
		}
	}
}

// renderFromBus builds the HTML from the current list of names in the event log.
func renderFromBus() string {
	var names []string

	// Replay all "names" events and collect the payloads.
	bus.ForEachEvent("names", func(e eventbus.Event) {
		if name, ok := e.Payload.(string); ok {
			names = append(names, name)
		}
	})

	tmpl, err := template.ParseFiles("index.html")
	if err != nil {
		log.Printf("failed to parse template: %v", err)
		return ""
	}

	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, names); err != nil {
		log.Printf("failed to execute template: %v", err)
		return ""
	}

	return buf.String()
}

