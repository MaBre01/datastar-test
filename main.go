package main

import (
	"bytes"
	"fmt"
	"html/template"
	"log"
	"net/http"
	"sync"

	"github.com/starfederation/datastar-go/datastar"
)

type Pool struct {
	mu           sync.RWMutex
	rooms        map[string]map[int]*datastar.ServerSentEventGenerator
	names        []string
	nextClientId int
}

func NewPool() *Pool {
	return &Pool{
		rooms:        make(map[string]map[int]*datastar.ServerSentEventGenerator),
		nextClientId: 0,
	}
}

func (p *Pool) Add(room string, sse *datastar.ServerSentEventGenerator) int {
	p.mu.Lock()
	defer p.mu.Unlock()

	if _, ok := p.rooms[room]; !ok {
		p.rooms[room] = make(map[int]*datastar.ServerSentEventGenerator)
	}

	p.nextClientId++
	clientId := p.nextClientId

	p.rooms[room][clientId] = sse
	return clientId
}

func (p *Pool) Remove(room string, clientId int) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if clients, ok := p.rooms[room]; ok {
		delete(clients, clientId)
		if 0 == len(clients) {
			delete(p.rooms, room)
		}
	}
}

func (p *Pool) Updatef(name string) {
	log.Println("Updating")

	p.mu.Lock()
	defer p.mu.Unlock()

	p.names = append(p.names, name)

	log.Println(p.names)

	renderedIndex, err := renderIndex(p.names)
	if nil != err {
		log.Println(err.Error())
		return
	}

	for _, sse := range p.rooms["default"] {
		sse.PatchElements(renderedIndex)
	}

	renderedDashboard, err := renderDashboard(len(p.names))
	if nil != err {
		log.Println(err.Error())
		return
	}

	for _, sse := range p.rooms["dashboard"] {
		sse.PatchElements(renderedDashboard)
	}
}

var pool Pool = *NewPool()

func main() {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /", handleIndex)
	mux.HandleFunc("GET /dashboard", handleDashboard)
	mux.HandleFunc("GET /update", handleUpdate)
	mux.HandleFunc("POST /submit", handleSubmit)

	http.ListenAndServe(":8080", mux)
}

func handleIndex(w http.ResponseWriter, r *http.Request) {
	tmpl := template.Must(template.New("index.html").ParseFiles("index.html"))

	err := tmpl.Execute(w, pool.names)
	if nil != err {
		panic(err)
	}
}

func handleDashboard(w http.ResponseWriter, r *http.Request) {
	tmpl := template.Must(template.New("dashboard.html").ParseFiles("dashboard.html"))

	err := tmpl.Execute(w, len(pool.names))
	if nil != err {
		panic(err)
	}
}

func handleSubmit(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		log.Println("Form error")
		return
	}

	name := r.FormValue("name")
	fmt.Println(name)
	pool.Updatef(name)
}

func handleUpdate(w http.ResponseWriter, r *http.Request) {
	room := r.URL.Query().Get("room")

	if room == "" {
		room = "default"
	}

	sse := datastar.NewSSE(w, r)
	clientId := pool.Add(room, sse)
	defer pool.Remove(room, clientId)

	log.Printf("New SSE connexion: room=%s id=%d", room, clientId)

	switch room {
	case "dashboard":
		renderedDashboard, err := renderDashboard(len(pool.names))
		if nil != err {
			panic(err)
		}
		sse.PatchElements(renderedDashboard)
	default:
		renderedIndex, err := renderIndex(pool.names)
		if nil != err {
			panic(err)
		}
		sse.PatchElements(renderedIndex)
	}

	<-sse.Context().Done()

	log.Printf("SSE connexion closed: room=%s id=%d", room, clientId)
}

func renderIndex(names []string) (string, error) {
	var buf bytes.Buffer

	tmpl := template.Must(template.New("index.html").ParseFiles("index.html"))
	if err := tmpl.Execute(&buf, names); nil != err {
		return "", err
	}

	return buf.String(), nil
}

func renderDashboard(namesCount int) (string, error) {
	var buf bytes.Buffer

	tmpl := template.Must(template.New("dashboard.html").ParseFiles("dashboard.html"))
	if err := tmpl.Execute(&buf, namesCount); nil != err {
		return "", err
	}

	return buf.String(), nil
}
