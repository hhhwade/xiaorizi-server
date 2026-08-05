// 小日子同步服务器（自托管）
// 轻量、单文件、无外部依赖（仅 gorilla/websocket）。
// 提供：房间创建/加入/双向确认、事件日志（增量同步）、文件上传、
//       WebSocket 实时推送（事件 + 在线状态 + 正在记录）、解绑（双方确认）、备份打包。
package main

import (
	"archive/zip"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// ---------------- 数据模型 ----------------

type Member struct {
	DeviceID  string `json:"deviceId"`
	Name      string `json:"name"`
	Token     string `json:"token"`
	Confirmed bool   `json:"confirmed"`
}

type Room struct {
	ID        string    `json:"id"`
	Code      string    `json:"code"`
	Members   []*Member `json:"members"`
	Closed    bool      `json:"closed"`
	CreatedAt int64     `json:"createdAt"`
	Seq       int64     `json:"seq"`
}

type Event struct {
	Seq      int64           `json:"seq"`
	ClientID string          `json:"clientId"`
	Type     string          `json:"type"`
	Payload  json.RawMessage `json:"payload"`
	TS       int64           `json:"ts"`
}

// ---------------- 存储 ----------------

type Store struct {
	dir  string
	mu   sync.Mutex
	code map[string]*Room
	tok  map[string]*Member // token -> member
	room map[string]*Room   // roomID -> room
}

func NewStore(dir string) *Store {
	os.MkdirAll(filepath.Join(dir, "files"), 0o755)
	os.MkdirAll(filepath.Join(dir, "rooms"), 0o755)
	s := &Store{dir: dir, code: map[string]*Room{}, tok: map[string]*Member{}, room: map[string]*Room{}}
	s.load()
	return s
}

func (s *Store) load() {
	entries, _ := os.ReadDir(filepath.Join(s.dir, "rooms"))
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".json") || strings.HasSuffix(e.Name(), ".events.jsonl") {
			continue
		}
		b, err := os.ReadFile(filepath.Join(s.dir, "rooms", e.Name()))
		if err != nil {
			continue
		}
		var r Room
		if json.Unmarshal(b, &r) == nil {
			s.room[r.ID] = &r
			s.code[r.Code] = &r
			for _, m := range r.Members {
				s.tok[m.Token] = m
			}
		}
	}
}

func (s *Store) saveRoom(r *Room) {
	b, _ := json.MarshalIndent(r, "", "  ")
	os.WriteFile(filepath.Join(s.dir, "rooms", r.ID+".json"), b, 0o644)
}

func (s *Store) roomFile(r *Room) string { return filepath.Join(s.dir, "rooms", r.ID+".events.jsonl") }

func (s *Store) appendEvent(r *Room, ev *Event) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r.Seq++
	ev.Seq = r.Seq
	f, err := os.OpenFile(s.roomFile(r), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return
	}
	defer f.Close()
	b, _ := json.Marshal(ev)
	f.Write(append(b, '\n'))
}

func (s *Store) eventsAfter(r *Room, after int64) []Event {
	b, err := os.ReadFile(s.roomFile(r))
	if err != nil {
		return nil
	}
	var out []Event
	for _, line := range strings.Split(string(b), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var ev Event
		if json.Unmarshal([]byte(line), &ev) != nil {
			continue
		}
		if ev.Seq > after {
			out = append(out, ev)
		}
	}
	return out
}

func (s *Store) otherMember(r *Room, token string) *Member {
	for _, m := range r.Members {
		if m.Token != token {
			return m
		}
	}
	return nil
}

// token 反查 room：token -> member，member 属于哪个 room 通过遍历确认
func (s *Store) registerToken(room *Room, m *Member) {
	s.tok[m.Token] = m
	s.room[room.ID] = room
	s.code[room.Code] = room
}

func (s *Store) roomOfToken(token string) (*Room, *Member) {
	m, ok := s.tok[token]
	if !ok {
		return nil, nil
	}
	for _, r := range s.room {
		for _, mm := range r.Members {
			if mm == m {
				return r, m
			}
		}
	}
	return nil, nil
}

// ---------------- WebSocket Hub ----------------

type Hub struct {
	mu   sync.Mutex
	conn map[string]map[*wsClient]bool // roomID -> clients
}

type wsClient struct {
	room *Room
	mem  *Member
	conn *websocket.Conn
}

func NewHub() *Hub { return &Hub{conn: map[string]map[*wsClient]bool{}} }

func (h *Hub) add(c *wsClient) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.conn[c.room.ID] == nil {
		h.conn[c.room.ID] = map[*wsClient]bool{}
	}
	h.conn[c.room.ID][c] = true
}

func (h *Hub) remove(c *wsClient) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if m := h.conn[c.room.ID]; m != nil {
		delete(m, c)
	}
}

func (h *Hub) sendToOther(c *wsClient, msg any) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for cc := range h.conn[c.room.ID] {
		if cc.mem.Token != c.mem.Token {
			cc.conn.WriteJSON(msg)
		}
	}
}

func (h *Hub) sendToAll(c *wsClient, msg any) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for cc := range h.conn[c.room.ID] {
		cc.conn.WriteJSON(msg)
	}
}

func (h *Hub) otherOnline(c *wsClient) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for cc := range h.conn[c.room.ID] {
		if cc.mem.Token != c.mem.Token {
			return true
		}
	}
	return false
}

// ---------------- 工具 ----------------

func genCode() string {
	const digits = "0123456789"
	b := make([]byte, 6)
	for i := range b {
		b[i] = digits[time.Now().UnixNano()%10]
		time.Sleep(time.Microsecond)
	}
	return string(b)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func fail(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]any{"ok": false, "error": msg})
}

func readJSON(r *http.Request, v any) error {
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		return err
	}
	return json.Unmarshal(body, v)
}

// ---------------- 主程序 ----------------

func main() {
	addr := flag.String("addr", ":8080", "监听地址")
	dataDir := flag.String("data", "./data", "数据目录")
	flag.Parse()

	// 云平台（Koyeb / Render / Cloud Run 等）通过 $PORT 指定监听端口；优先使用
	if p := os.Getenv("PORT"); p != "" {
		*addr = ":" + p
	}

	store := NewStore(*dataDir)
	hub := NewHub()

	upgrader := websocket.Upgrader{
		CheckOrigin:     func(r *http.Request) bool { return true },
		ReadBufferSize:  4096,
		WriteBufferSize: 4096,
	}

	// ---------- 房间 ----------
	http.HandleFunc("/api/rooms", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			fail(w, 405, "POST only")
			return
		}
		var req struct {
			Action   string `json:"action"`
			DeviceID string `json:"deviceId"`
			Name     string `json:"name"`
			Code     string `json:"code"`
			Token    string `json:"token"`
			Accept   *bool  `json:"accept"`
		}
		if err := readJSON(r, &req); err != nil {
			fail(w, 400, "bad request")
			return
		}
		switch req.Action {
		case "create":
			room := &Room{
				ID:        fmt.Sprintf("r%d", time.Now().UnixNano()),
				Code:      genCode(),
				CreatedAt: time.Now().UnixMilli(),
			}
			mem := &Member{DeviceID: req.DeviceID, Name: orDefault(req.Name, "我"), Token: genToken(), Confirmed: true}
			room.Members = append(room.Members, mem)
			store.mu.Lock()
			store.registerToken(room, mem)
			store.mu.Unlock()
			store.saveRoom(room)
			writeJSON(w, 200, map[string]any{"ok": true, "roomId": room.ID, "code": room.Code, "token": mem.Token})

		case "join":
			store.mu.Lock()
			room := store.code[strings.TrimSpace(req.Code)]
			if room == nil || room.Closed {
				store.mu.Unlock()
				fail(w, 404, "邀请码不存在或房间已关闭")
				return
			}
			if len(room.Members) >= 2 {
				store.mu.Unlock()
				fail(w, 409, "房间已满")
				return
			}
			mem := &Member{DeviceID: req.DeviceID, Name: orDefault(req.Name, "TA"), Token: genToken(), Confirmed: false}
			room.Members = append(room.Members, mem)
			store.registerToken(room, mem)
			store.saveRoom(room)
			// 通知创建者
			for c := range hub.conn[room.ID] {
				c.conn.WriteJSON(map[string]any{"type": "joinRequest", "deviceId": mem.DeviceID, "name": mem.Name})
			}
			store.mu.Unlock()
			writeJSON(w, 200, map[string]any{"ok": true, "roomId": room.ID, "token": mem.Token})

		case "confirm":
			store.mu.Lock()
			room, me := store.roomOfToken(req.Token)
			if room == nil {
				store.mu.Unlock()
				fail(w, 403, "无效令牌")
				return
			}
			if !me.Confirmed {
				store.mu.Unlock()
				fail(w, 403, "只有创建者可以确认")
				return
			}
			accept := req.Accept != nil && *req.Accept
			other := store.otherMember(room, req.Token)
			if other != nil {
				other.Confirmed = accept
				if !accept {
					room.Members = room.Members[:1]
					room.Code = genCode()
				}
				store.saveRoom(room)
			}
			store.mu.Unlock()
			writeJSON(w, 200, map[string]any{"ok": true, "bound": accept})

		default:
			fail(w, 400, "unknown action")
		}
	})

	// ---------- 房间状态 ----------
	http.HandleFunc("/api/rooms/state", func(w http.ResponseWriter, r *http.Request) {
		store.mu.Lock()
		room, _ := store.roomOfToken(r.URL.Query().Get("token"))
		store.mu.Unlock()
		if room == nil {
			fail(w, 403, "无效令牌")
			return
		}
		bound := len(room.Members) == 2 && room.Members[0].Confirmed && room.Members[1].Confirmed
		writeJSON(w, 200, map[string]any{"ok": true, "roomId": room.ID, "bound": bound, "closed": room.Closed, "members": room.Members})
	})

	// ---------- 事件 ----------
	http.HandleFunc("/api/events", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			store.mu.Lock()
			room, _ := store.roomOfToken(r.URL.Query().Get("token"))
			store.mu.Unlock()
			if room == nil {
				fail(w, 403, "无效令牌")
				return
			}
			after := parseInt64(r.URL.Query().Get("after"))
			events := store.eventsAfter(room, after)
			writeJSON(w, 200, map[string]any{"ok": true, "events": events})

		case http.MethodPost:
			var req struct {
				Token    string          `json:"token"`
				Type     string          `json:"type"`
				Payload  json.RawMessage `json:"payload"`
				ClientID string          `json:"clientId"`
			}
			if err := readJSON(r, &req); err != nil || req.Type == "" {
				fail(w, 400, "bad request")
				return
			}
			store.mu.Lock()
			room, _ := store.roomOfToken(req.Token)
			store.mu.Unlock()
			if room == nil {
				fail(w, 403, "无效令牌")
				return
			}
			ev := &Event{ClientID: req.ClientID, Type: req.Type, Payload: req.Payload, TS: time.Now().UnixMilli()}
			store.appendEvent(room, ev)
			// 实时推送
			store.mu.Lock()
			for c := range hub.conn[room.ID] {
				cc := c
				go cc.conn.WriteJSON(map[string]any{"type": "event", "seq": ev.Seq, "eventType": ev.Type, "payload": ev.Payload, "clientId": ev.ClientID})
			}
			store.mu.Unlock()
			writeJSON(w, 200, map[string]any{"ok": true, "seq": ev.Seq})

		default:
			fail(w, 405, "GET/POST only")
		}
	})

	// ---------- 文件 ----------
	http.HandleFunc("/api/files", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			fail(w, 405, "POST only")
			return
		}
		store.mu.Lock()
		room, _ := store.roomOfToken(r.URL.Query().Get("token"))
		store.mu.Unlock()
		if room == nil {
			fail(w, 403, "无效令牌")
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, 16<<20)
		err := r.ParseMultipartForm(16 << 20)
		if err != nil {
			fail(w, 400, "上传失败（文件过大？）")
			return
		}
		f, _, err := r.FormFile("file")
		if err != nil {
			fail(w, 400, "缺少 file 字段")
			return
		}
		defer f.Close()
		id := fmt.Sprintf("f%d.jpg", time.Now().UnixNano())
		dst, err := os.Create(filepath.Join(store.dir, "files", id))
		if err != nil {
			fail(w, 500, "存储失败")
			return
		}
		io.Copy(dst, f)
		dst.Close()
		writeJSON(w, 200, map[string]any{"ok": true, "fileId": id, "url": "/files/" + id})
	})

	http.HandleFunc("/files/", func(w http.ResponseWriter, r *http.Request) {
		name := strings.TrimPrefix(r.URL.Path, "/files/")
		if strings.Contains(name, "..") {
			http.NotFound(w, r)
			return
		}
		http.ServeFile(w, r, filepath.Join(store.dir, "files", name))
	})

	// ---------- 解绑（双方确认） ----------
	http.HandleFunc("/api/rooms/leave", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Token  string `json:"token"`
			Action string `json:"action"`
		}
		if err := readJSON(r, &req); err != nil {
			fail(w, 400, "bad request")
			return
		}
		store.mu.Lock()
		room, me := store.roomOfToken(req.Token)
		if room == nil {
			store.mu.Unlock()
			fail(w, 403, "无效令牌")
			return
		}
		switch req.Action {
		case "request":
			// 通知对方
			for c := range hub.conn[room.ID] {
				if c.mem.Token != me.Token {
					go c.conn.WriteJSON(map[string]any{"type": "unbindRequest"})
				}
			}
			store.mu.Unlock()
			writeJSON(w, 200, map[string]any{"ok": true})
		case "confirm":
			room.Closed = true
			store.saveRoom(room)
			for c := range hub.conn[room.ID] {
				go c.conn.WriteJSON(map[string]any{"type": "unbindDone"})
			}
			store.mu.Unlock()
			writeJSON(w, 200, map[string]any{"ok": true})
		default:
			store.mu.Unlock()
			fail(w, 400, "unknown action")
		}
	})

	// ---------- 备份打包 ----------
	http.HandleFunc("/api/backup", func(w http.ResponseWriter, r *http.Request) {
		store.mu.Lock()
		room, _ := store.roomOfToken(r.URL.Query().Get("token"))
		store.mu.Unlock()
		if room == nil {
			fail(w, 403, "无效令牌")
			return
		}
		w.Header().Set("Content-Type", "application/zip")
		w.Header().Set("Content-Disposition", "attachment; filename=xiaorizi_backup.zip")
		zw := newZipWriter(w)
		zw.addFile("data.json", store.roomFile(room))
		entries, _ := os.ReadDir(filepath.Join(store.dir, "files"))
		for _, e := range entries {
			zw.addFile("photos/"+e.Name(), filepath.Join(store.dir, "files", e.Name()))
		}
		zw.close()
	})

	// ---------- WebSocket ----------
	http.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		token := r.URL.Query().Get("token")
		store.mu.Lock()
		room, me := store.roomOfToken(token)
		store.mu.Unlock()
		if room == nil {
			store.mu.Lock()
			_, inTok := store.tok[token]
			log.Printf("WS 拒绝：token 无效 len=%d inTok=%v rooms=%d", len(token), inTok, len(store.room))
			store.mu.Unlock()
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		c := &wsClient{room: room, mem: me, conn: conn}
		hub.add(c)
		// 通知对方我上线了
		hub.sendToOther(c, map[string]any{"type": "presence", "online": true, "typing": false, "name": me.Name})

		conn.SetReadDeadline(time.Now().Add(75 * time.Second))
		conn.SetPongHandler(func(string) error { conn.SetReadDeadline(time.Now().Add(75 * time.Second)); return nil })
		for {
			var msg map[string]any
			if err := conn.ReadJSON(&msg); err != nil {
				break
			}
			conn.SetReadDeadline(time.Now().Add(75 * time.Second))
			switch msg["type"] {
			case "ping":
				conn.WriteJSON(map[string]any{"type": "pong"})
			case "typing":
				hub.sendToOther(c, map[string]any{"type": "presence", "online": true, "typing": msg["typing"], "name": me.Name})
			}
		}
		hub.remove(c)
		hub.sendToOther(c, map[string]any{"type": "presence", "online": false, "typing": false, "name": me.Name})
		conn.Close()
	})

	log.Printf("小日子同步服务器启动: %s (数据目录 %s)", *addr, *dataDir)

	// 首页：健康检查 + 使用说明 + 一键配置二维码
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		scheme := "https"
		if r.TLS == nil && !strings.HasPrefix(r.Host, "localhost") {
			// 公网 http 也按 https 提示（反向代理后为 https）；本地测试用 http
			if strings.HasPrefix(r.Host, "127.") || strings.HasPrefix(r.Host, "192.168.") || strings.HasPrefix(r.Host, "10.") {
				scheme = "http"
			}
		}
		serverURL := fmt.Sprintf("%s://%s", scheme, r.Host)
		qrText := "xiaorizi://server?url=" + serverURL
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		fmt.Fprintf(w, `<!DOCTYPE html><html lang="zh"><head><meta charset="utf-8"><title>小日子同步服务器</title>
<meta name="viewport" content="width=device-width,initial-scale=1">
<script src="https://cdn.jsdelivr.net/npm/qrcodejs@1.0.0/qrcode.min.js"></script>
<style>body{font-family:-apple-system,'PingFang SC',sans-serif;background:#FFF8F0;color:#4A3F35;display:flex;min-height:100vh;align-items:center;justify-content:center;margin:0}
.card{background:#FFFDF9;border-radius:24px;padding:36px;box-shadow:0 8px 30px rgba(74,63,53,.12);text-align:center;max-width:430px}
h1{color:#FF8C42;font-size:26px;margin:0 0 6px}p{color:#8A7A6C;line-height:1.7;margin:6px 0}
.badge{display:inline-block;background:#E3E9D8;color:#5a6b4a;border-radius:999px;padding:4px 14px;font-size:13px;margin-top:10px}
code{background:#F0E2CE;border-radius:6px;padding:2px 8px;font-size:13px;word-break:break-all}
.qr{margin:16px auto;padding:12px;background:#fff;border-radius:16px;display:inline-block}
.steps{text-align:left;background:#FFF3E8;border-radius:14px;padding:12px 16px;font-size:14px;color:#6b5b4c}
.steps b{color:#FF8C42}</style></head><body>
<div class="card"><h1>☀️ 小日子同步服务器</h1>
<p>服务器运行正常 ✓</p>
<div class="qr" id="qrcode"></div>
<div class="steps">
<b>①</b> 两台手机都打开「小日子」App<br>
<b>②</b> 在「同步服务器地址」旁点 <b>扫码</b>，扫下方二维码<br>
<b>③</b> 自动填入本地址：<code>%[1]s</code>，保存后即可创建/加入房间
</div>
<div class="badge">双人实时同步 · 照片中转 · 已就绪</div>
<script>new QRCode(document.getElementById("qrcode"), {text: %[2]q, width: 200, height: 200});</script>
</div></body></html>`, serverURL, qrText)
	})

	log.Fatal(http.ListenAndServe(*addr, nil))
}

func genToken() string {
	b := make([]byte, 16)
	for i := range b {
		b[i] = "abcdef0123456789"[time.Now().UnixNano()%16]
		time.Sleep(time.Microsecond)
	}
	return fmt.Sprintf("t%d%s", time.Now().UnixNano(), b)
}

func orDefault(s, d string) string {
	if strings.TrimSpace(s) == "" {
		return d
	}
	return s
}

func parseInt64(s string) int64 {
	var n int64
	fmt.Sscanf(s, "%d", &n)
	return n
}

// ---------------- zip 打包 ----------------

type zipWriter struct {
	zw *zip.Writer
}

func newZipWriter(w io.Writer) *zipWriter {
	return &zipWriter{zw: zip.NewWriter(w)}
}

func (z *zipWriter) addFile(name, path string) {
	f, err := os.Open(path)
	if err != nil {
		return
	}
	defer f.Close()
	entry, _ := z.zw.Create(name)
	io.Copy(entry, f)
}

func (z *zipWriter) close() { z.zw.Close() }
