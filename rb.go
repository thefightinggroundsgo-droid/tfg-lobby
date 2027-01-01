package main

// Game Hotfix 111 - ROLLBACK THROUGH THE SERVER.
// Room fights used the delay netcode, because the game's rollback netcode talks UDP and the room connector only
// carries TCP. /rb is a second, small line for each fighter: for one match the game's tfg_rb.exe connects here and
// the server passes its binary messages (the game's rollback packets) to the other fighter's tfg_rb.exe. Text
// messages are the two helpers agreeing whether the match uses rollback at all (the server only passes them on).
// Only the two fighters of a running match can connect: the match id, the side (p1 / p2) and the player's id must
// match a room's fight or a practice / side fight.

import (
	"net/http"
	"sync"
	"time"

	"tfglobby/websocket"
)

const (
	rbMaxPairs = 500
	rbMaxMsg   = 16 * 1024
	rbIdle     = 60 * time.Second // the helpers ping every 15 s
)

type rbPair struct {
	c [2]*websocket.Conn
}

var (
	rbMu    sync.Mutex
	rbPairs = map[string]*rbPair{}
)

// rbAllowed: is key the player on side (0 = p1, 1 = p2) of the running match id? (mu held)
func rbAllowed(id string, side int, key string) bool {
	if key == "" {
		return false
	}
	for _, r := range rooms {
		if r.phase == "play" && r.matchID == id {
			f := r.fit[side]
			return f != nil && f.token == key
		}
		for _, m := range r.members {
			if s := m.spar; s != nil && s.id == id && !s.done {
				x := s.a
				if side == 1 {
					x = s.b
				}
				return x != nil && x.token == key
			}
		}
	}
	return false
}

func handleRB(w http.ResponseWriter, req *http.Request) {
	q := req.URL.Query()
	id, key := q.Get("m"), q.Get("k")
	side := -1
	switch q.Get("r") {
	case "p1":
		side = 0
	case "p2":
		side = 1
	}
	if side < 0 || id == "" || len(id) > 64 || len(key) > 64 {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	mu.Lock()
	ok := rbAllowed(id, side, key)
	mu.Unlock()
	if !ok {
		http.Error(w, "no such match", http.StatusForbidden)
		return
	}
	rbMu.Lock()
	full := rbPairs[id] == nil && len(rbPairs) >= rbMaxPairs
	rbMu.Unlock()
	if full {
		http.Error(w, "busy", http.StatusServiceUnavailable)
		return
	}
	c, err := upgrader.Upgrade(w, req, nil)
	if err != nil {
		return
	}
	c.SetReadLimit(rbMaxMsg)
	c.SetIdleTimeout(rbIdle)

	rbMu.Lock()
	p := rbPairs[id]
	if p == nil {
		p = &rbPair{}
		rbPairs[id] = p
	}
	old := p.c[side]
	p.c[side] = c // a second line for the same fighter: the newest one is used
	a, b := p.c[0], p.c[1]
	rbMu.Unlock()
	if old != nil {
		old.Close()
	}
	if a != nil && b != nil {
		for _, x := range []*websocket.Conn{a, b} {
			x.SetWriteDeadline(time.Now().Add(5 * time.Second))
			x.WriteMessage(websocket.TextMessage, []byte(`{"op":"paired"}`))
		}
	}

	defer func() {
		rbMu.Lock()
		var other *websocket.Conn
		if p.c[side] == c {
			p.c[side] = nil
			other = p.c[1-side]
			p.c[1-side] = nil
		}
		if p.c[0] == nil && p.c[1] == nil && rbPairs[id] == p {
			delete(rbPairs, id)
		}
		rbMu.Unlock()
		c.Close()
		if other != nil {
			other.Close() // the other helper sees the line is gone
		}
	}()

	for {
		kind, msg, err := c.ReadMessage()
		if err != nil {
			return
		}
		rbMu.Lock()
		other := p.c[1-side]
		mine := p.c[side] == c
		rbMu.Unlock()
		if !mine {
			return
		}
		if other != nil {
			other.SetWriteDeadline(time.Now().Add(5 * time.Second))
			other.WriteMessage(kind, msg)
		}
	}
}
