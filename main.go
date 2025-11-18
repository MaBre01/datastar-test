package main

import (
	"bytes"
	"context"
	"html/template"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/lobre/eventbus"
	"github.com/starfederation/datastar-go/datastar"
)

type projection struct {
	mu    sync.RWMutex
	names []string
}

func (p *projection) Apply(e eventbus.Event) {
	name, ok := e.Payload.(string)
	if !ok {
		return
	}

	p.mu.Lock()
	p.names = append(p.names, strings.ToUpper(name))
	p.mu.Unlock()

	if _, err := bus.Publish("refresh", "ProjectionUpdated", bus.LastID(), nil); err != nil {
		log.Printf("failed to publish refresh event: %v", err)
	}
}

func (p *projection) renderHTML() string {
	p.mu.RLock()
	names := append([]string(nil), p.names...)
	p.mu.RUnlock()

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

var (
	bus  *eventbus.Bus
	proj projection
)

func main() {
	var err error
	bus, err = eventbus.NewFromFile("events.json")
	if err != nil {
		log.Printf("failed to load events.json, starting with empty bus: %v", err)
		bus = eventbus.New()
	} else {
		log.Printf("initialized bus from events.json")
	}

	sub, err := bus.Subscribe("names", 0, eventbus.BufferDefault)
	if err != nil {
		log.Fatalf("failed to subscribe projection: %v", err)
	}

	go func() {
		for e := range sub.C {
			proj.Apply(e)
		}
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("GET /", handleIndex)
	mux.HandleFunc("GET /update", handleUpdate)
	mux.HandleFunc("POST /submit", handleSubmit)

	srv := &http.Server{
		Addr:    ":8080",
		Handler: mux,
	}

	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("ListenAndServe error: %v", err)
		}
	}()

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

// handleIndex renders the current state from the projection.
func handleIndex(w http.ResponseWriter, r *http.Request) {
	html := proj.renderHTML()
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

	if _, err := bus.Publish("names", "NameSubmitted", bus.LastID(), name); err != nil {
		http.Error(w, "failed to publish event", http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func handleUpdate(w http.ResponseWriter, r *http.Request) {
	sse := datastar.NewSSE(w, r)

	fromID := parseLastEventID(r)

	// Buffer size 1: "refresh semantics" (only keep latest refresh event).
	sub, err := bus.Subscribe("refresh", fromID, 1)
	if err != nil {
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
		case evt, ok := <-sub.C:
			if !ok {
				// Subscription was closed.
				return
			}
			if html := proj.renderHTML(); html != "" {
				eventID := strconv.FormatUint(evt.ID, 10)
				if err := sse.PatchElements(html, datastar.WithPatchElementsEventID(eventID)); err != nil {
					return
				}
			}
		}
	}
}

func parseLastEventID(r *http.Request) uint64 {
	last := r.Header.Get("Last-Event-ID")
	if last == "" {
		return bus.LastID()
	}

	id, err := strconv.ParseUint(last, 10, 64)
	if err != nil {
		return bus.LastID()
	}
	return id
}
