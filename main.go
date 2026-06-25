package main

import (
	"flag"
	"fmt"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Queue struct {
	mu      sync.Mutex
	items   []string
	waiters []chan string
}

func (q *Queue) Add(item string) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if len(q.waiters) > 0 {
		ch := q.waiters[0]
		q.waiters = q.waiters[1:]
		ch <- item
		return
	}
	q.items = append(q.items, item)
}

func (q *Queue) Get(timeout int) string {
	q.mu.Lock()

	if len(q.items) > 0 {
		item := q.items[0]
		q.items = q.items[1:]
		q.mu.Unlock()
		return item
	}

	ch := make(chan string, 1)
	idx := len(q.waiters)
	q.waiters = append(q.waiters, ch)
	q.mu.Unlock()

	if timeout <= 0 {
		timeout = math.MaxInt32
	}

	var item string

	select {
	case item = <-ch:
	case <-time.After(time.Duration(timeout) * time.Second):
		q.mu.Lock()
		q.waiters = slices.Delete(q.waiters, idx, idx+1)
		q.mu.Unlock()
	}

	return item
}

type Queues struct {
	mu     sync.Mutex
	queues map[string]*Queue
}

func (q *Queues) GetQueue(name string) *Queue {
	q.mu.Lock()
	defer q.mu.Unlock()

	if queue, ok := q.queues[name]; ok {
		return queue
	}
	q.queues[name] = new(Queue)
	return q.queues[name]
}

func handler(queues *Queues) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		queueName := strings.TrimPrefix(r.URL.Path, "/")
		if queueName == "" {
			w.WriteHeader(404)
			return
		}

		queue := queues.GetQueue(queueName)

		switch r.Method {
		case http.MethodPut:
			putHandler(w, r, queue)
		case http.MethodGet:
			getHandler(w, r, queue)
		}
	}
}

func putHandler(w http.ResponseWriter, r *http.Request, queue *Queue) {
	msg := r.URL.Query().Get("v")
	if msg == "" {
		w.WriteHeader(400)
		return
	}
	queue.Add(msg)
	w.WriteHeader(200)
}

func getHandler(w http.ResponseWriter, r *http.Request, queue *Queue) {
	var timeout int
	if timeoutStr := r.URL.Query().Get("timeout"); timeoutStr != "" {
		var err error
		timeout, err = strconv.Atoi(timeoutStr)
		if err != nil {
			fmt.Printf("failed to parse timeout: %v\n", err)
			w.WriteHeader(400)
			return
		}
	}

	item := queue.Get(timeout)
	if item == "" {
		w.WriteHeader(404)
		return
	}
	w.WriteHeader(200)
	w.Write([]byte(item))
}

func main() {
	port := flag.Int("port", 80, "port to listen on")
	flag.Parse()
	fmt.Printf("Listening on port %d\n", *port)

	queues := &Queues{queues: make(map[string]*Queue)}

	router := http.NewServeMux()
	router.HandleFunc("/", handler(queues))

	server := &http.Server{
		Addr:    fmt.Sprintf(":%d", *port),
		Handler: router,
	}

	if err := server.ListenAndServe(); err != nil {
		panic(err)
	}
}
