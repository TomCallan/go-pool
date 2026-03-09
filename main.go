// PoolCast MVP + Simple API Key Auth
// Subscribe key = join pools via WS
// Publish key  = post updates via HTTP

package main

import (
	"encoding/json"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"golang.org/x/time/rate"

	"github.com/gorilla/websocket"
)

// ====================== AUTH ======================

// getEnv -> Get environment variable or return default value
func getEnv(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

var (
	subscribeKey string
	publishKey   string
)

// ====================== TYPES ======================

type PoolID string

type Client struct {
	conn  *websocket.Conn
	send  chan []byte
	pools map[PoolID]struct{}
	mu    sync.Mutex
}

type Pool struct {
	subs map[*Client]struct{}
	mu   sync.RWMutex

	SubKey     string
	PubKey     string
	PubLimiter *rate.Limiter
}

type KeyInfo struct {
	PoolID    PoolID
	IsPublish bool
	Limiter   *rate.Limiter
}

type Hub struct {
	pools sync.Map // map[PoolID]*Pool
}

var (
	keyRegistry = sync.Map{} // map[string]KeyInfo
)

var (
	hub = Hub{}

	upgrader = websocket.Upgrader{
		ReadBufferSize:  1024,
		WriteBufferSize: 1024,
		CheckOrigin: func(r *http.Request) bool {
			return true // Allow all origins for simplicity
		},
	}
)

// ====================== Client Methods ======================

func (c *Client) writePump() {
	ticker := time.NewTicker(30 * time.Second)
	defer func() {
		ticker.Stop()
		c.conn.Close()
	}()

	for {
		select {
		case msg, ok := <-c.send:
			if !ok {
				c.conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}
			if err := c.conn.WriteMessage(websocket.TextMessage, msg); err != nil {
				return
			}
		case <-ticker.C:
			if err := c.conn.WriteMessage(websocket.PingMessage, []byte{}); err != nil {
				return
			}
		}
	}
}

func (c *Client) readPump() {
	defer func() {
		c.cleanup()
		c.conn.Close()
	}()

	for {
		_, msg, err := c.conn.ReadMessage()
		if err != nil {
			log.Printf("read error: %v", err)
			break
		}

		var cmd struct {
			Action string `json:"action"`
			Pool   PoolID `json:"pool"`
		}
		if err := json.Unmarshal(msg, &cmd); err != nil {
			log.Printf("invalid command: %v", err)
			continue
		}

		switch cmd.Action {
		case "subscribe":
			hub.subscribe(c, cmd.Pool)
		case "unsubscribe":
			hub.unsubscribe(c, cmd.Pool)
		}
	}
}

func (c *Client) cleanup() {
	c.mu.Lock()
	poolsToCleanup := make([]PoolID, 0, len(c.pools))
	for p := range c.pools {
		poolsToCleanup = append(poolsToCleanup, p)
	}
	c.mu.Unlock()

	for _, p := range poolsToCleanup {
		hub.unsubscribe(c, p)
	}
}

// ====================== Hub Methods ======================

func (h *Hub) getOrCreatePool(id PoolID) *Pool {
	if p, ok := h.pools.Load(id); ok {
		return p.(*Pool)
	}
	p := &Pool{
		subs: make(map[*Client]struct{}),
	}
	actual, _ := h.pools.LoadOrStore(id, p)
	return actual.(*Pool)
}

func (h *Hub) subscribe(c *Client, id PoolID) {
	if id == "" {
		return
	}
	p := h.getOrCreatePool(id)
	p.mu.Lock()
	p.subs[c] = struct{}{}
	p.mu.Unlock()

	c.mu.Lock()
	if c.pools == nil {
		c.pools = make(map[PoolID]struct{})
	}
	c.pools[id] = struct{}{}
	c.mu.Unlock()
}

func (h *Hub) unsubscribe(c *Client, id PoolID) {
	if id == "" {
		return
	}
	if val, ok := h.pools.Load(id); ok {
		p := val.(*Pool)
		p.mu.Lock()
		delete(p.subs, c)
		empty := len(p.subs) == 0
		p.mu.Unlock()

		if empty {
			h.pools.Delete(id)
		}
	}

	c.mu.Lock()
	delete(c.pools, id)
	c.mu.Unlock()
}

func (h *Hub) broadcast(id PoolID, payload []byte) {
	val, ok := h.pools.Load(id)
	if !ok {
		return
	}
	p := val.(*Pool)

	p.mu.Lock()
	defer p.mu.Unlock()

	for client := range p.subs {
		select {
		case client.send <- payload:
		default:
			close(client.send)
			delete(p.subs, client)
		}
	}
}

// ====================== HTTP Handlers ======================

func wsHandler(w http.ResponseWriter, r *http.Request) {
	providedKey := r.URL.Query().Get("key")
	if providedKey == "" || providedKey != subscribeKey {
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("upgrade error: %v", err)
		return
	}

	client := &Client{
		conn:  conn,
		send:  make(chan []byte, 256),
		pools: make(map[PoolID]struct{}),
	}

	go client.writePump()
	go client.readPump()

	client.send <- []byte(`{"system":"connected", "auth": "success"}`)
}

func updateHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	// Accept publish key from header OR URL query (?key=...)
	providedKey := r.Header.Get("X-API-Key")
	if providedKey == "" {
		providedKey = r.URL.Query().Get("key")
	}
	if providedKey == "" || providedKey != publishKey {
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	poolStr := strings.TrimPrefix(r.URL.Path, "/update/")
	if poolStr == "" {
		http.Error(w, "Pool ID required", http.StatusBadRequest)
		return
	}

	payload, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "Invalid payload", http.StatusBadRequest)
		return
	}

	hub.broadcast(PoolID(poolStr), payload)
	w.Header().Set("Content-Type", "application/json")
	w.Write([]byte(`{"status":"broadcast"}`))
}

func statsHandler(w http.ResponseWriter, r *http.Request) {
	type stats struct {
		Pools       int `json:"pools"`
		Connections int `json:"connections"`
	}

	poolCount := 0
	connCount := 0

	hub.pools.Range(func(key, value interface{}) bool {
		poolCount++
		p := value.(*Pool)
		p.mu.RLock()
		connCount += len(p.subs)
		p.mu.RUnlock()
		return true
	})

	json.NewEncoder(w).Encode(stats{
		Pools:       poolCount,
		Connections: connCount,
	})
}

// ====================== Main Function ======================

func main() {
	// Demo defaults so env vars are optional
	subscribeKey = getEnv("SUBSCRIBE_KEY", "demo-sub-key-12345")
	publishKey = getEnv("PUBLISH_KEY", "demo-pub-key-67890")

	log.Printf("Starting PoolCast with Subscribe Key: %s and Publish Key: %s", subscribeKey, publishKey)

	if subscribeKey == "demo-sub-key-12345" {
		log.Println("Using DEMO subscribe key → set SUBSCRIBE_KEY env var!")
	} else {
		log.Printf("Subscribe key loaded")
	}
	if publishKey == "demo-pub-key-67890" {
		log.Println("Using DEMO publish key → set PUBLISH_KEY env var!")
	} else {
		log.Printf("Publish key loaded")
	}

	http.HandleFunc("/ws", wsHandler)
	http.HandleFunc("/update/", updateHandler)
	http.HandleFunc("/stats", statsHandler)

	log.Println("PoolCast server started on :8080")
	if err := http.ListenAndServe(":8080", nil); err != nil {
		log.Fatalf("Server error: %v", err)
	}

}
