package main

import (
	"crypto/subtle"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

const (
	ProtocolName = "LINKWIN/1"
	Magic        = "LWA1"
	FrameBytes   = 332
	FrameSamples = 160
	SampleRate   = 8000
	headerBytes  = 12
)

type Config struct {
	Port, MaxClients, MaxControlBytes, MaxControlMessages          int
	HeartbeatTimeout, SweepInterval, PingInterval, RegisterTimeout time.Duration
	FloorIdle, MaxTalk, ControlWindow, AudioWindow                 time.Duration
	MaxBufferedAudio                                               int
	MaxAudioFrames, MaxAudioBurst, MaxViolations                   int
	ViolationWindow                                                time.Duration
	DeviceToken                                                    string
}

func DefaultConfig() Config {
	return Config{
		Port: envInt("PORT", 10000), MaxClients: 32, MaxControlBytes: 1024, MaxControlMessages: 30,
		HeartbeatTimeout: 45 * time.Second, SweepInterval: 5 * time.Second, PingInterval: 15 * time.Second,
		RegisterTimeout: 10 * time.Second, FloorIdle: 3 * time.Second, MaxTalk: 120 * time.Second,
		ControlWindow: 10 * time.Second, AudioWindow: time.Second, MaxAudioFrames: 75, MaxAudioBurst: 100,
		MaxBufferedAudio: 50 * FrameBytes, MaxViolations: 100, ViolationWindow: 10 * time.Second,
		DeviceToken: os.Getenv("DEVICE_TOKEN"),
	}
}

func envInt(name string, fallback int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil && v > 0 {
		return v
	}
	return fallback
}

type Metrics struct{ ReplacedConnections, FloorTimeouts, DroppedUnauthorizedAudio, SoftViolations, DeadSocketsTerminated atomic.Uint64 }
type Client struct {
	ws                                                 *websocket.Conn
	mu                                                 sync.Mutex
	deviceID, room                                     string
	registered, hasFloor, closed, alive                bool
	connectedAt, lastSeen, floorGrantedAt, lastAudioAt time.Time
	controlStart                                       time.Time
	controlCount                                       int
	audioTokens                                        float64
	audioRefill                                        time.Time
	lastSequence                                       *uint32
	violations                                         int
	violationStart, lastViolationNotice                time.Time
	droppedAudio                                       uint64
}
type Relay struct {
	cfg          Config
	upgrader     websocket.Upgrader
	server       *http.Server
	mu           sync.Mutex
	clients      map[*Client]struct{}
	rooms        map[string]*Client
	metrics      Metrics
	shuttingDown atomic.Bool
	startedAt    time.Time
}

func NewRelayFromEnv() *Relay { return NewRelay(DefaultConfig()) }
func NewRelay(cfg Config) *Relay {
	r := &Relay{cfg: cfg, clients: map[*Client]struct{}{}, rooms: map[string]*Client{}}
	r.upgrader = websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }, ReadBufferSize: FrameBytes, WriteBufferSize: FrameBytes}
	return r
}
func (r *Relay) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", r.health)
	mux.HandleFunc("/metrics", r.metricsHandler)
	mux.HandleFunc("/ws", r.wsHandler)
	mux.HandleFunc("/", r.health)
	return mux
}
func (r *Relay) Start() error {
	l, err := net.Listen("tcp", ":"+strconv.Itoa(r.cfg.Port))
	if err != nil {
		return err
	}
	return r.StartListener(l)
}
func (r *Relay) StartListener(l net.Listener) error {
	r.startedAt = time.Now()
	r.server = &http.Server{Handler: r.handler(), ReadHeaderTimeout: 10 * time.Second}
	go r.sweep()
	go r.pingLoop()
	log.Printf("[linkwin] HTTP + WSS listening on %s", l.Addr())
	return r.server.Serve(l)
}
func (r *Relay) Close() error {
	r.shuttingDown.Store(true)
	r.mu.Lock()
	list := make([]*Client, 0, len(r.clients))
	for c := range r.clients {
		list = append(list, c)
	}
	r.mu.Unlock()
	for _, c := range list {
		r.remove(c, "server_restart")
	}
	if r.server != nil {
		return r.server.Close()
	}
	return nil
}

func (r *Relay) health(w http.ResponseWriter, _ *http.Request) {
	m := r.metricMap()
	m["ok"] = true
	m["service"] = "linkwin-wss-relay"
	m["uptimeSeconds"] = int(time.Since(r.startedAt).Seconds())
	m["timestamp"] = time.Now().UTC().Format(time.RFC3339Nano)
	r.json(w, http.StatusOK, m)
}
func (r *Relay) metricsHandler(w http.ResponseWriter, _ *http.Request) {
	r.json(w, http.StatusOK, r.metricMap())
}
func (r *Relay) metricMap() map[string]any {
	r.mu.Lock()
	defer r.mu.Unlock()
	registered := 0
	rooms := map[string]bool{}
	for c := range r.clients {
		c.mu.Lock()
		if c.registered {
			registered++
			rooms[c.room] = true
		}
		c.mu.Unlock()
	}
	return map[string]any{"connectedDevices": registered, "activeRooms": len(rooms), "activeTalkers": r.activeTalkersLocked(), "replacedConnections": r.metrics.ReplacedConnections.Load(), "floorTimeouts": r.metrics.FloorTimeouts.Load(), "droppedUnauthorizedAudio": r.metrics.DroppedUnauthorizedAudio.Load(), "softViolations": r.metrics.SoftViolations.Load(), "deadSocketsTerminated": r.metrics.DeadSocketsTerminated.Load()}
}
func (r *Relay) activeTalkers() int { r.mu.Lock(); defer r.mu.Unlock(); return r.activeTalkersLocked() }
func (r *Relay) activeTalkersLocked() int {
	n := 0
	for _, c := range r.rooms {
		if c != nil {
			n++
		}
	}
	return n
}
func (r *Relay) json(w http.ResponseWriter, status int, v any) {
	w.Header().Set("content-type", "application/json; charset=utf-8")
	w.Header().Set("cache-control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func (r *Relay) wsHandler(w http.ResponseWriter, req *http.Request) {
	if r.shuttingDown.Load() {
		http.Error(w, "shutting down", http.StatusNotFound)
		return
	}
	auth := req.Header.Get("Authorization")
	token := ""
	if len(auth) >= 7 && auth[:7] == "Bearer " {
		token = auth[7:]
	}
	if r.cfg.DeviceToken == "" || !safeEqual(token, r.cfg.DeviceToken) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	r.mu.Lock()
	if len(r.clients) >= r.cfg.MaxClients {
		r.mu.Unlock()
		http.Error(w, "too many clients", http.StatusServiceUnavailable)
		return
	}
	r.mu.Unlock()
	ws, err := r.upgrader.Upgrade(w, req, nil)
	if err != nil {
		return
	}
	c := &Client{ws: ws, alive: true, connectedAt: time.Now(), lastSeen: time.Now(), controlStart: time.Now(), audioTokens: float64(r.cfg.MaxAudioBurst), audioRefill: time.Now()}
	r.mu.Lock()
	r.clients[c] = struct{}{}
	r.mu.Unlock()
	r.send(c, map[string]any{"type": "hello", "protocol": ProtocolName, "audio": "PCM16LE", "sampleRate": SampleRate, "frameSamples": FrameSamples, "frameBytes": FrameBytes})
	ws.SetReadLimit(int64(max(r.cfg.MaxControlBytes, FrameBytes)))
	ws.SetPongHandler(func(string) error { c.mu.Lock(); c.alive = true; c.lastSeen = time.Now(); c.mu.Unlock(); return nil })
	for {
		mt, payload, err := ws.ReadMessage()
		if err != nil {
			break
		}
		c.mu.Lock()
		c.lastSeen = time.Now()
		c.mu.Unlock()
		if mt == websocket.BinaryMessage {
			r.handleAudio(c, payload)
		} else {
			r.handleControl(c, payload)
		}
	}
	r.remove(c, "disconnected")
}
func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}
func safeEqual(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

var identityRE = regexp.MustCompile(`^[A-Za-z0-9_-]{1,32}$`)

func validIdentity(s string) bool { return identityRE.MatchString(s) }

func (r *Relay) send(c *Client, v any) bool {
	b, _ := json.Marshal(v)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return false
	}
	return c.ws.WriteMessage(websocket.TextMessage, b) == nil
}
func (r *Relay) sendError(c *Client, code string) {
	c.mu.Lock()
	id := c.deviceID
	c.mu.Unlock()
	log.Printf("[fail] %s code=%s", id, code)
	r.send(c, map[string]any{"type": "error", "code": code})
	_ = c.ws.Close()
}
func (r *Relay) notify(room string, exclude *Client, v any) {
	r.mu.Lock()
	peers := make([]*Client, 0)
	for c := range r.clients {
		c.mu.Lock()
		ok := c != exclude && c.registered && c.room == room && !c.closed
		c.mu.Unlock()
		if ok {
			peers = append(peers, c)
		}
	}
	r.mu.Unlock()
	for _, c := range peers {
		r.send(c, v)
	}
}

func (r *Relay) handleControl(c *Client, p []byte) {
	c.mu.Lock()
	now := time.Now()
	if now.Sub(c.controlStart) >= r.cfg.ControlWindow {
		c.controlStart = now
		c.controlCount = 0
	}
	c.controlCount++
	limited := c.controlCount > r.cfg.MaxControlMessages
	c.mu.Unlock()
	if limited {
		r.sendError(c, "control_rate_limited")
		return
	}
	if len(p) > r.cfg.MaxControlBytes {
		r.sendError(c, "control_message_too_large")
		return
	}
	var m map[string]any
	if json.Unmarshal(p, &m) != nil {
		r.sendError(c, "invalid_json")
		return
	}
	typ, _ := m["type"].(string)
	if typ == "" {
		r.sendError(c, "invalid_message")
		return
	}
	switch typ {
	case "register":
		r.register(c, m)
	case "heartbeat":
		r.send(c, map[string]any{"type": "heartbeat_ack", "at": time.Now().UnixMilli()})
	case "ptt":
		state, _ := m["state"].(string)
		if state != "start" && state != "stop" {
			r.sendError(c, "invalid_ptt")
			return
		}
		if state == "start" {
			r.startFloor(c)
		} else {
			r.release(c, "released")
		}
	default:
		r.sendError(c, "unknown_message")
	}
}
func (r *Relay) register(c *Client, m map[string]any) {
	id, _ := m["deviceId"].(string)
	room, _ := m["room"].(string)
	if !validIdentity(id) || !validIdentity(room) {
		r.sendError(c, "invalid_identity")
		return
	}
	c.mu.Lock()
	if c.registered && (c.deviceID != id || c.room != room) {
		c.mu.Unlock()
		r.sendError(c, "registration_immutable")
		return
	}
	c.mu.Unlock()
	r.mu.Lock()
	var old *Client
	for x := range r.clients {
		x.mu.Lock()
		same := x != c && x.registered && x.deviceID == id && x.room == room
		x.mu.Unlock()
		if same {
			old = x
			break
		}
	}
	r.mu.Unlock()
	if old != nil {
		r.metrics.ReplacedConnections.Add(1)
		log.Printf("[register] replacing deviceId=%s room=%s", id, room)
		r.sendError(old, "replaced_by_new_connection")
		r.remove(old, "replaced")
	}
	c.mu.Lock()
	c.deviceID = id
	c.room = room
	c.registered = true
	c.mu.Unlock()
	r.send(c, map[string]any{"type": "registered", "deviceId": id, "room": room})
	r.notify(room, c, map[string]any{"type": "presence", "state": "joined", "deviceId": id})
}
func (r *Relay) startFloor(c *Client) {
	c.mu.Lock()
	registered, room := c.registered, c.room
	c.mu.Unlock()
	if !registered {
		return
	}
	r.mu.Lock()
	holder := r.rooms[room]
	if holder != nil && holder != c {
		r.mu.Unlock()
		r.send(c, map[string]any{"type": "floor", "state": "busy"})
		return
	}
	r.rooms[room] = c
	r.mu.Unlock()
	c.mu.Lock()
	c.hasFloor = true
	c.lastSequence = nil
	c.floorGrantedAt = time.Now()
	c.lastAudioAt = time.Time{}
	c.mu.Unlock()
	r.send(c, map[string]any{"type": "floor", "state": "granted"})
	r.notify(room, c, map[string]any{"type": "talking", "deviceId": c.deviceID})
}
func (r *Relay) release(c *Client, reason string) {
	c.mu.Lock()
	if !c.hasFloor {
		c.mu.Unlock()
		return
	}
	room, id := c.room, c.deviceID
	c.hasFloor = false
	c.mu.Unlock()
	r.mu.Lock()
	if r.rooms[room] == c {
		delete(r.rooms, room)
	}
	r.mu.Unlock()
	log.Printf("[floor] released %s room=%s reason=%s", id, room, reason)
	r.notify(room, c, map[string]any{"type": "floor", "state": "free", "deviceId": id, "reason": reason})
	r.send(c, map[string]any{"type": "floor", "state": "released", "reason": reason})
}
func (r *Relay) remove(c *Client, reason string) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	registered, room := c.registered, c.room
	c.mu.Unlock()
	r.release(c, reason)
	if registered {
		r.notify(room, c, map[string]any{"type": "presence", "state": "left", "deviceId": c.deviceID})
	}
	r.mu.Lock()
	delete(r.clients, c)
	r.mu.Unlock()
	_ = c.ws.Close()
}

func (r *Relay) handleAudio(c *Client, p []byte) {
	c.mu.Lock()
	registered, hasFloor, room := c.registered, c.hasFloor, c.room
	c.mu.Unlock()
	if !registered || !hasFloor {
		r.metrics.DroppedUnauthorizedAudio.Add(1)
		return
	}
	if err := validateFrame(p); err != "" {
		r.violation(c, err)
		return
	}
	seq := binary.LittleEndian.Uint32(p[4:8])
	c.mu.Lock()
	if c.lastSequence != nil && !seqAdvanced(*c.lastSequence, seq) {
		c.mu.Unlock()
		r.violation(c, "invalid_sequence")
		return
	}
	c.lastSequence = new(seq)
	c.lastAudioAt = time.Now()
	c.mu.Unlock()
	r.mu.Lock()
	peers := make([]*Client, 0)
	for x := range r.clients {
		x.mu.Lock()
		ok := x != c && x.registered && x.room == room && !x.closed
		x.mu.Unlock()
		if ok {
			peers = append(peers, x)
		}
	}
	r.mu.Unlock()
	for _, x := range peers {
		x.mu.Lock()
		err := x.ws.WriteMessage(websocket.BinaryMessage, p)
		x.mu.Unlock()
		if err != nil {
			x.droppedAudio++
		}
	}
}
func new(v uint32) *uint32 { return &v }
func validateFrame(p []byte) string {
	if len(p) != FrameBytes {
		return "invalid_frame_size"
	}
	if string(p[:4]) != Magic {
		return "invalid_frame_magic"
	}
	if binary.LittleEndian.Uint16(p[8:10]) != FrameSamples {
		return "invalid_frame_sample_count"
	}
	if binary.LittleEndian.Uint16(p[10:12]) != SampleRate {
		return "invalid_frame_sample_rate"
	}
	return ""
}
func seqAdvanced(a, b uint32) bool { d := b - a; return d > 0 && d < 0x80000000 }
func (r *Relay) violation(c *Client, code string) {
	r.metrics.SoftViolations.Add(1)
	c.mu.Lock()
	now := time.Now()
	if now.Sub(c.violationStart) >= r.cfg.ViolationWindow {
		c.violationStart = now
		c.violations = 0
	}
	c.violations++
	tooMany := c.violations > r.cfg.MaxViolations
	c.mu.Unlock()
	if tooMany {
		r.sendError(c, "too_many_violations")
	}
}

func (r *Relay) sweep() {
	ticker := time.NewTicker(r.cfg.SweepInterval)
	defer ticker.Stop()
	for range ticker.C {
		if r.shuttingDown.Load() {
			return
		}
		now := time.Now()
		r.mu.Lock()
		list := make([]*Client, 0, len(r.clients))
		for c := range r.clients {
			c.mu.Lock()
			last, connected, registered, hasFloor, granted, lastAudio, alive := c.lastSeen, c.connectedAt, c.registered, c.hasFloor, c.floorGrantedAt, c.lastAudioAt, c.alive
			c.alive = false
			c.mu.Unlock()
			if now.Sub(last) > r.cfg.HeartbeatTimeout || (!registered && now.Sub(connected) > r.cfg.RegisterTimeout) {
				list = append(list, c)
				continue
			}
			if hasFloor {
				quiet := granted
				if lastAudio.After(quiet) {
					quiet = lastAudio
				}
				if now.Sub(quiet) > r.cfg.FloorIdle {
					r.metrics.FloorTimeouts.Add(1)
					go r.remove(c, "audio_timeout")
				} else if now.Sub(granted) > r.cfg.MaxTalk {
					r.metrics.FloorTimeouts.Add(1)
					go r.remove(c, "max_talk_time")
				}
			}
			if !alive {
				c.mu.Lock()
				c.mu.Unlock()
			}
		}
		r.mu.Unlock()
		for _, c := range list {
			r.remove(c, "heartbeat_timeout")
		}
	}
}
func (r *Relay) pingLoop() {
	ticker := time.NewTicker(r.cfg.PingInterval)
	defer ticker.Stop()
	for range ticker.C {
		if r.shuttingDown.Load() {
			return
		}
		r.mu.Lock()
		list := make([]*Client, 0, len(r.clients))
		for c := range r.clients {
			list = append(list, c)
		}
		r.mu.Unlock()
		for _, c := range list {
			c.mu.Lock()
			alive, closed := c.alive, c.closed
			c.alive = false
			if !closed && alive {
				_ = c.ws.WriteControl(websocket.PingMessage, nil, time.Now().Add(time.Second))
			}
			c.mu.Unlock()
			if !closed && !alive {
				r.metrics.DeadSocketsTerminated.Add(1)
				go r.remove(c, "ping_timeout")
			}
		}
	}
}
