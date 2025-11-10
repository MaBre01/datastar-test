package main

import (
	"os"
	"os/signal"
	"syscall"
	"time"
	"bytes"
	"html/template"
	"net/http"
	"context"

	"github.com/starfederation/datastar-go/datastar"
	"github.com/lobre/eventbus"
)

var bus eventbus.Bus

func main() {
	events, err := eventbus.LoadFromFile("events.json")
	if err != nil  {
		panic(err)
	}

	bus = eventbus.NewBus(events)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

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
			panic(err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop

	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := srv.Shutdown(ctx); err != nil {
		panic(err)
	}

	if err := eventbus.SaveToFile(bus.Events(), "events.json"); err != nil {
		panic(err)
	}
}

func handleIndex(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html")
	w.Write([]byte(renderFromBus()))
}


func handleSubmit(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		panic(err)
	}

	ev := eventbus.Event{
		ID:        time.Now().Format(time.RFC3339Nano),
		Timestamp: time.Now().UTC(),
		Type:      r.FormValue("name"),
	}

	if err := bus.Publish(r.Context(), ev); err != nil {
		panic(err)
	}
}

func handleUpdate(w http.ResponseWriter, r *http.Request) {
	sse := datastar.NewSSE(w, r)
	sse.PatchElements(renderFromBus())

	sub, err := bus.Subscribe(eventbus.SubscribeOptions{})
	if err != nil {
		panic(err)
	}

	for _ = range sub.C {
		sse.PatchElements(renderFromBus())
	}

	<-sse.Context().Done()
}

func renderFromBus() string {
	var names []string

	for _, ev := range bus.Events().All() {
		names = append(names, ev.Type)
	}

	var buf bytes.Buffer

	tmpl := template.Must(template.New("index.html").ParseFiles("index.html"))
	if err := tmpl.Execute(&buf, names); nil != err {
		return ""
	}

	return buf.String()
}

