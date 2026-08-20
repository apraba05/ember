package main

import (
	"bufio"
	"embed"
	"encoding/json"
	"fmt"
	"io/fs"
	"log"
	"math/rand"
	"net"
	"net/http"
	"os"
	"os/exec"
	"sort"
	"strings"
	"sync"
	"time"
)

//go:embed web rules.json deploy
var assets embed.FS

const (
	queueFlagged = "prebill:flagged"
	queueDrafted = "appeals:drafted"
	queueWorker  = "worker:events"
	modelID      = "anthropic.claude-3-5-sonnet-20241022-v2:0"
)

// ---------- runtime state ----------

type Config struct {
	RatePerSec       float64 `json:"rate_per_sec"`
	ErrorRate        float64 `json:"error_rate"`
	BedrockLatencyMs int     `json:"bedrock_latency_ms"`
	BypassAudit      bool    `json:"bypass_audit"`
	BedrockOutage    bool    `json:"bedrock_outage"`
}

type Metrics struct {
	Ingested     int     `json:"ingested"`
	Clean        int     `json:"clean"`
	Flagged      int     `json:"flagged"`
	Held         int     `json:"held"`
	Slipped      int     `json:"slipped"`
	Denied       int     `json:"denied"`
	Notices      int     `json:"notices"`
	Appeals      int     `json:"appeals"`
	ChargesUSD   float64 `json:"charges_usd"`
	ProtectedUSD float64 `json:"protected_usd"`
	AtRiskUSD    float64 `json:"at_risk_usd"`
	AppealedUSD  float64 `json:"appealed_usd"`
}

type BedrockStats struct {
	Calls     int  `json:"calls"`
	Errors    int  `json:"errors"`
	AvgMs     int  `json:"avg_ms"`
	TokensIn  int  `json:"tokens_in"`
	TokensOut int  `json:"tokens_out"`
	Outage    bool `json:"outage"`
}

type ClaimEvent struct {
	Seq       int       `json:"seq"`
	ID        string    `json:"id"`
	Patient   string    `json:"patient"`
	Payer     string    `json:"payer"`
	Provider  string    `json:"provider"`
	Specialty string    `json:"specialty"`
	DOS       string    `json:"dos"`
	Dx        []string  `json:"dx"`
	Lines     []Line    `json:"lines"`
	Charge    float64   `json:"charge"`
	Status    string    `json:"status"` // paid | held | denied | slipped_paid
	Findings  []Finding `json:"findings"`
	AuditUs   int64     `json:"audit_us"`
	At        int64     `json:"at"`
}

type DocEvent struct {
	JobID     string  `json:"job_id"`
	Kind      string  `json:"kind"` // appeal | notice
	Encounter string  `json:"encounter"`
	Payer     string  `json:"payer"`
	RuleID    string  `json:"rule_id"`
	CARC      string  `json:"carc"`
	RARC      string  `json:"rarc"`
	Amount    float64 `json:"amount"`
	Model     string  `json:"model"`
	Engine    string  `json:"engine"`
	LatencyMs int     `json:"latency_ms"`
	Attempts  int     `json:"attempts"`
	Fallback  bool    `json:"fallback"`
	Text      string  `json:"text"`
	File      string  `json:"file"`
	At        int64   `json:"at"`
}

type Server struct {
	mu sync.Mutex

	cfg     Config
	metrics Metrics
	bedrock BedrockStats

	rules    *Ruleset
	store    *Store
	hub      *Hub
	worker   *Worker
	started  time.Time
	seq      int
	ruleHits map[string]int

	auditUs   []int64
	appealMs  []int
	bedrockMs []int

	claims []ClaimEvent
	docs   []DocEvent
	rlog   []RedisLine

	appealsDir string
	redisAddr  string
	httpPort   string
}

type RedisLine struct {
	Origin string `json:"origin"`
	Cmd    string `json:"cmd"`
	Args   string `json:"args"`
	Reply  string `json:"reply"`
	At     int64  `json:"at"`
}

// ---------- SSE hub ----------

type sseMsg struct {
	event string
	data  []byte
}

type Hub struct {
	mu   sync.Mutex
	subs map[chan sseMsg]bool
}

func NewHub() *Hub { return &Hub{subs: map[chan sseMsg]bool{}} }

func (h *Hub) Sub() chan sseMsg {
	ch := make(chan sseMsg, 512)
	h.mu.Lock()
	h.subs[ch] = true
	h.mu.Unlock()
	return ch
}

func (h *Hub) Unsub(ch chan sseMsg) {
	h.mu.Lock()
	delete(h.subs, ch)
	h.mu.Unlock()
	close(ch)
}

func (h *Hub) Emit(event string, v any) {
	data, err := json.Marshal(v)
	if err != nil {
		return
	}
	msg := sseMsg{event: event, data: data}
	h.mu.Lock()
	for ch := range h.subs {
		select {
		case ch <- msg:
		default: // slow client: drop rather than stall the pipeline
		}
	}
	h.mu.Unlock()
}

// ---------- pipeline ----------

// Process runs one encounter through the audit engine and decides where it goes.
func (s *Server) Process(enc *Encounter) {
	t0 := time.Now()
	findings := s.rules.Audit(enc)
	auditUs := time.Since(t0).Microseconds()

	s.mu.Lock()
	s.seq++
	ev := ClaimEvent{
		Seq: s.seq, ID: enc.ID, Patient: enc.Patient, Payer: enc.Payer,
		Provider: enc.Provider, Specialty: enc.Specialty, DOS: enc.DOS,
		Dx: enc.Dx, Lines: enc.Lines, Charge: round2(enc.TotalCharge()),
		Findings: findings, AuditUs: auditUs, At: time.Now().UnixMilli(),
	}
	s.metrics.Ingested++
	s.metrics.ChargesUSD = round2(s.metrics.ChargesUSD + ev.Charge)
	s.auditUs = pushRing(s.auditUs, auditUs, 400)
	bypass := s.cfg.BypassAudit
	s.mu.Unlock()

	switch {
	case len(findings) == 0:
		ev.Status = "paid"
		s.mu.Lock()
		s.metrics.Clean++
		s.mu.Unlock()

	case !bypass:
		// Pre-bill catch: the claim never leaves the building.
		ev.Status = "held"
		f := findings[0]
		s.mu.Lock()
		s.metrics.Flagged++
		s.metrics.Held++
		s.metrics.ProtectedUSD = round2(s.metrics.ProtectedUSD + f.AmountAtRisk)
		s.ruleHits[f.RuleID]++
		s.mu.Unlock()
		s.enqueue(enc, f, "prebill", nil)

	default:
		// Audit bypassed: the claim goes to the payer as coded and comes back
		// denied on the remittance.
		f := findings[0]
		s.mu.Lock()
		s.metrics.Flagged++
		s.metrics.Slipped++
		s.ruleHits[f.RuleID]++
		s.mu.Unlock()

		if rand.Float64() < 0.85 {
			ev.Status = "denied"
			s.mu.Lock()
			s.metrics.Denied++
			s.metrics.AtRiskUSD = round2(s.metrics.AtRiskUSD + f.AmountAtRisk)
			s.mu.Unlock()
			d := &Denial{
				ERADate:    time.Now().Format("2006-01-02"),
				ClaimCtrl:  fmt.Sprintf("%s-%05d", strings.ToUpper(initials(enc.Payer)), 10000+rand.Intn(89999)),
				DeniedAmt:  f.AmountAtRisk,
				AppealDays: []int{60, 90, 180}[rand.Intn(3)],
			}
			s.enqueue(enc, f, "denial", d)
		} else {
			ev.Status = "slipped_paid"
		}
	}

	s.mu.Lock()
	s.claims = append(s.claims, ev)
	if len(s.claims) > 80 {
		s.claims = s.claims[len(s.claims)-80:]
	}
	s.mu.Unlock()
	s.hub.Emit("claim", ev)
}

func (s *Server) enqueue(enc *Encounter, f Finding, path string, d *Denial) {
	job := AppealJob{
		JobID:     fmt.Sprintf("JOB-%s-%s", path[:3], enc.ID),
		Path:      path,
		Encounter: *enc,
		Finding:   f,
		Denial:    d,
		QueuedAt:  time.Now().Format(time.RFC3339Nano),
	}
	raw, _ := json.Marshal(job)
	s.store.LPush("audit-engine", queueFlagged, string(raw))
}

// drainResults pops finished documents and worker telemetry off Redis.
func (s *Server) drainResults() {
	for {
		did := false

		if raw, ok := s.store.RPop("audit-engine", queueDrafted); ok {
			did = true
			var doc DocEvent
			if err := json.Unmarshal([]byte(raw), &doc); err == nil {
				doc.At = time.Now().UnixMilli()
				s.mu.Lock()
				if doc.Kind == "appeal" {
					s.metrics.Appeals++
					s.metrics.AppealedUSD = round2(s.metrics.AppealedUSD + doc.Amount)
				} else {
					s.metrics.Notices++
				}
				s.appealMs = pushRing(s.appealMs, doc.LatencyMs, 200)
				s.docs = append(s.docs, doc)
				if len(s.docs) > 15 {
					s.docs = s.docs[len(s.docs)-15:]
				}
				s.mu.Unlock()
				s.hub.Emit("doc", doc)
			}
		}

		if raw, ok := s.store.RPop("audit-engine", queueWorker); ok {
			did = true
			var ev map[string]any
			if err := json.Unmarshal([]byte(raw), &ev); err == nil {
				s.worker.Observe(ev)
				s.hub.Emit("log", map[string]any{
					"src": "worker", "msg": workerLogLine(ev), "at": time.Now().UnixMilli(),
				})
			}
		}

		if !did {
			time.Sleep(40 * time.Millisecond)
		}
	}
}

func workerLogLine(ev map[string]any) string {
	switch ev["type"] {
	case "hello":
		return fmt.Sprintf("worker up pid=%v chain=%v client=%v", ev["pid"], ev["chain"], ev["client"])
	case "retry":
		return fmt.Sprintf("%v attempt %v failed: %v — backing off", ev["job_id"], ev["attempt"], ev["error"])
	case "fallback":
		return fmt.Sprintf("%v exhausted retries, using deterministic template", ev["job_id"])
	case "drafted":
		return fmt.Sprintf("%v drafted in %vms", ev["job_id"], ev["ms"])
	}
	return fmt.Sprintf("%v", ev)
}

// ---------- worker supervision ----------

type Worker struct {
	mu       sync.Mutex
	cmd      *exec.Cmd
	alive    bool
	pid      int
	restarts int
	desired  bool
	chain    string
	client   string
	retries  int
	fallbks  int
	lastErr  string

	python string
	script string
	env    []string
	hub    *Hub
}

type WorkerState struct {
	Alive    bool   `json:"alive"`
	PID      int    `json:"pid"`
	Restarts int    `json:"restarts"`
	Desired  bool   `json:"desired"`
	Chain    string `json:"chain"`
	Client   string `json:"client"`
	Retries  int    `json:"retries"`
	Fallback int    `json:"fallbacks"`
	LastErr  string `json:"last_error"`
}

func (w *Worker) State() WorkerState {
	w.mu.Lock()
	defer w.mu.Unlock()
	return WorkerState{w.alive, w.pid, w.restarts, w.desired, w.chain, w.client, w.retries, w.fallbks, w.lastErr}
}

func (w *Worker) Observe(ev map[string]any) {
	w.mu.Lock()
	defer w.mu.Unlock()
	switch ev["type"] {
	case "hello":
		if v, ok := ev["chain"].(string); ok {
			w.chain = v
		}
		if v, ok := ev["client"].(string); ok {
			w.client = v
		}
	case "retry":
		w.retries++
		if v, ok := ev["error"].(string); ok {
			w.lastErr = v
		}
	case "fallback":
		w.fallbks++
	}
}

func (w *Worker) Start() error {
	w.mu.Lock()
	if w.alive {
		w.mu.Unlock()
		return nil
	}
	cmd := exec.Command(w.python, "-u", w.script)
	cmd.Env = append(os.Environ(), w.env...)
	stdout, _ := cmd.StdoutPipe()
	cmd.Stderr = cmd.Stdout
	if err := cmd.Start(); err != nil {
		w.mu.Unlock()
		return err
	}
	w.cmd, w.alive, w.pid, w.desired = cmd, true, cmd.Process.Pid, true
	pid := w.pid
	w.mu.Unlock()

	w.hub.Emit("log", map[string]any{"src": "supervisor", "msg": fmt.Sprintf("started appeal worker pid=%d", pid), "at": time.Now().UnixMilli()})

	go func() {
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			w.hub.Emit("log", map[string]any{"src": "worker.stdout", "msg": sc.Text(), "at": time.Now().UnixMilli()})
		}
	}()

	go func() {
		cmd.Wait()
		w.mu.Lock()
		w.alive = false
		wanted := w.desired
		w.mu.Unlock()
		w.hub.Emit("log", map[string]any{"src": "supervisor", "msg": fmt.Sprintf("appeal worker pid=%d exited", pid), "at": time.Now().UnixMilli()})
		if wanted {
			// Unplanned exit: bring it back the way a Deployment would.
			time.Sleep(1500 * time.Millisecond)
			w.mu.Lock()
			w.restarts++
			w.mu.Unlock()
			w.Start()
		}
	}()
	return nil
}

func (w *Worker) Kill() {
	w.mu.Lock()
	w.desired = false
	cmd := w.cmd
	w.mu.Unlock()
	if cmd != nil && cmd.Process != nil {
		cmd.Process.Kill()
	}
}

// ---------- snapshot ----------

type Snapshot struct {
	Config      Config         `json:"config"`
	Metrics     Metrics        `json:"metrics"`
	Bedrock     BedrockStats   `json:"bedrock"`
	Worker      WorkerState    `json:"worker"`
	Rules       []Rule         `json:"rules"`
	RuleHits    map[string]int `json:"rule_hits"`
	QueueDepth  int            `json:"queue_depth"`
	DraftedWait int            `json:"drafted_wait"`
	AuditP50Us  int64          `json:"audit_p50_us"`
	AuditP99Us  int64          `json:"audit_p99_us"`
	AppealP50Ms int            `json:"appeal_p50_ms"`
	UptimeSec   int            `json:"uptime_sec"`
	RulesetVer  string         `json:"ruleset_version"`
	RedisAddr   string         `json:"redis_addr"`
	Model       string         `json:"model"`
}

func (s *Server) Snapshot() Snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	hits := map[string]int{}
	for k, v := range s.ruleHits {
		hits[k] = v
	}
	bs := s.bedrock
	bs.Outage = s.cfg.BedrockOutage
	if len(s.bedrockMs) > 0 {
		sum := 0
		for _, v := range s.bedrockMs {
			sum += v
		}
		bs.AvgMs = sum / len(s.bedrockMs)
	}
	return Snapshot{
		Config: s.cfg, Metrics: s.metrics, Bedrock: bs,
		Worker: s.worker.State(), Rules: s.rules.Snapshot(), RuleHits: hits,
		QueueDepth:  s.store.LLen(queueFlagged),
		DraftedWait: s.store.LLen(queueDrafted),
		AuditP50Us:  pctInt64(s.auditUs, 0.50), AuditP99Us: pctInt64(s.auditUs, 0.99),
		AppealP50Ms: pctInt(s.appealMs, 0.50),
		UptimeSec:   int(time.Since(s.started).Seconds()),
		RulesetVer:  s.rules.Version, RedisAddr: s.redisAddr, Model: modelID,
	}
}

// ---------- http ----------

func (s *Server) handleStream(w http.ResponseWriter, r *http.Request) {
	fl, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", 500)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	ch := s.hub.Sub()
	defer s.hub.Unsub(ch)

	fmt.Fprintf(w, "retry: 1000\n\n")
	fl.Flush()

	for {
		select {
		case <-r.Context().Done():
			return
		case msg := <-ch:
			fmt.Fprintf(w, "event: %s\ndata: %s\n\n", msg.event, msg.data)
			fl.Flush()
		}
	}
}

func (s *Server) handleBootstrap(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	claims := append([]ClaimEvent{}, s.claims...)
	docs := append([]DocEvent{}, s.docs...)
	rlog := append([]RedisLine{}, s.rlog...)
	s.mu.Unlock()
	writeJSON(w, map[string]any{
		"snapshot": s.Snapshot(), "claims": claims, "docs": docs, "redis": rlog,
	})
}

type controlReq struct {
	Action string  `json:"action"`
	Value  float64 `json:"value"`
	Flag   bool    `json:"flag"`
	ID     string  `json:"id"`
}

func (s *Server) handleControl(w http.ResponseWriter, r *http.Request) {
	var req controlReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	msg := ""
	switch req.Action {
	case "rate":
		s.mu.Lock()
		s.cfg.RatePerSec = clamp(req.Value, 0, 14)
		s.mu.Unlock()
	case "error_rate":
		s.mu.Lock()
		s.cfg.ErrorRate = clamp(req.Value, 0, 1)
		s.mu.Unlock()
	case "bedrock_latency":
		s.mu.Lock()
		s.cfg.BedrockLatencyMs = int(clamp(req.Value, 50, 4000))
		s.mu.Unlock()
	case "toggle_rule":
		if !s.rules.SetEnabled(req.ID, req.Flag) {
			http.Error(w, "unknown rule", 404)
			return
		}
		state := "DISABLED"
		if req.Flag {
			state = "ENABLED"
		}
		msg = fmt.Sprintf("ruleset edit %s %s", req.ID, state)
	case "bypass_audit":
		s.mu.Lock()
		s.cfg.BypassAudit = req.Flag
		s.mu.Unlock()
		if req.Flag {
			msg = "PRE-BILL AUDIT BYPASSED — claims now go to the payer as coded"
		} else {
			msg = "pre-bill audit re-enabled"
		}
	case "bedrock_outage":
		s.mu.Lock()
		s.cfg.BedrockOutage = req.Flag
		s.mu.Unlock()
		if req.Flag {
			msg = "BEDROCK RETURNING ThrottlingException (429) — worker will retry with backoff"
		} else {
			msg = "bedrock recovered"
		}
	case "kill_worker":
		s.worker.Kill()
		msg = "SIGKILL sent to appeal worker — queue will back up"
	case "start_worker":
		if err := s.worker.Start(); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		msg = "appeal worker restarting — draining backlog"
	case "inject":
		go s.Process(Generate(1.0, req.ID))
		msg = "injected a claim seeded with " + req.ID
	case "burst":
		go func() {
			for i := 0; i < 12; i++ {
				s.mu.Lock()
				er := s.cfg.ErrorRate
				s.mu.Unlock()
				s.Process(Generate(er, ""))
				time.Sleep(60 * time.Millisecond)
			}
		}()
		msg = "burst of 12 encounters injected"
	case "reset":
		s.mu.Lock()
		s.metrics = Metrics{}
		s.bedrock = BedrockStats{}
		s.ruleHits = map[string]int{}
		s.claims, s.docs, s.rlog = nil, nil, nil
		s.auditUs, s.appealMs, s.bedrockMs = nil, nil, nil
		s.mu.Unlock()
		s.store.Del("audit-engine", queueFlagged, queueDrafted)
		msg = "counters and queues reset"
	default:
		http.Error(w, "unknown action", 400)
		return
	}

	if msg != "" {
		s.hub.Emit("log", map[string]any{"src": "control", "msg": msg, "at": time.Now().UnixMilli()})
	}
	s.hub.Emit("state", s.Snapshot())
	writeJSON(w, map[string]any{"ok": true})
}

// handleArtifacts serves the deployment manifests so the reviewer can read the
// Helm / ArgoCD / Terraform that would ship this service, without leaving the page.
func (s *Server) handleArtifacts(w http.ResponseWriter, r *http.Request) {
	type artifact struct {
		Path string `json:"path"`
		Lang string `json:"lang"`
		Body string `json:"body"`
	}
	var out []artifact
	fs.WalkDir(assets, "deploy", func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		b, err := assets.ReadFile(p)
		if err != nil {
			return nil
		}
		lang := "yaml"
		if strings.HasSuffix(p, ".tf") {
			lang = "hcl"
		}
		out = append(out, artifact{Path: p, Lang: lang, Body: string(b)})
		return nil
	})
	sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	writeJSON(w, out)
}

func (s *Server) handleRules(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, s.rules.Snapshot())
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}

// ---------- main ----------

func main() {
	rand.Seed(time.Now().UnixNano())
	log.SetFlags(0)

	port := envOr("PORT", "8000")
	redisPort := envOr("REDIS_PORT", "6390")
	appealsDir := envOr("APPEALS_DIR", "appeals")

	rulesRaw, err := assets.ReadFile("rules.json")
	if err != nil {
		log.Fatalf("read rules.json: %v", err)
	}
	rules, err := LoadRuleset(rulesRaw)
	if err != nil {
		log.Fatalf("load ruleset: %v", err)
	}
	if err := os.MkdirAll(appealsDir, 0o755); err != nil {
		log.Fatalf("appeals dir: %v", err)
	}

	hub := NewHub()
	s := &Server{
		cfg:   Config{RatePerSec: 3.0, ErrorRate: 0.34, BedrockLatencyMs: 550},
		rules: rules, hub: hub, started: time.Now(),
		ruleHits: map[string]int{}, appealsDir: appealsDir,
		redisAddr: "127.0.0.1:" + redisPort, httpPort: port,
	}

	s.store = NewStore(func(origin, cmd string, args []string, reply string) {
		line := RedisLine{Origin: origin, Cmd: cmd, Args: strings.Join(args, " "), Reply: reply, At: time.Now().UnixMilli()}
		s.mu.Lock()
		s.rlog = append(s.rlog, line)
		if len(s.rlog) > 60 {
			s.rlog = s.rlog[len(s.rlog)-60:]
		}
		s.mu.Unlock()
		hub.Emit("redis", line)
	})

	// Embedded Redis-compatible queue.
	ln, err := net.Listen("tcp", "127.0.0.1:"+redisPort)
	if err != nil {
		log.Fatalf("redis listen: %v", err)
	}
	go ServeRESP(ln, s.store)

	// Local Bedrock simulator.
	stub := &BedrockStub{
		LatencyMs: func() int { s.mu.Lock(); defer s.mu.Unlock(); return s.cfg.BedrockLatencyMs },
		Outage:    func() bool { s.mu.Lock(); defer s.mu.Unlock(); return s.cfg.BedrockOutage },
		OnCall: func(model string, inTok, outTok, ms int, ok bool) {
			s.mu.Lock()
			s.bedrock.Calls++
			if !ok {
				s.bedrock.Errors++
			}
			s.bedrock.TokensIn += inTok
			s.bedrock.TokensOut += outTok
			s.bedrockMs = pushRing(s.bedrockMs, ms, 100)
			s.mu.Unlock()
		},
	}

	python := findPython()
	s.worker = &Worker{
		python: python,
		script: "appeal_worker.py",
		hub:    hub,
		env: []string{
			"EMBER_REDIS_ADDR=127.0.0.1:" + redisPort,
			"EMBER_BEDROCK_ENDPOINT=http://127.0.0.1:" + port + "/bedrock",
			"EMBER_MODEL_ID=" + modelID,
			"EMBER_APPEALS_DIR=" + appealsDir,
			"EMBER_QUEUE_IN=" + queueFlagged,
			"EMBER_QUEUE_OUT=" + queueDrafted,
			"EMBER_QUEUE_EVENTS=" + queueWorker,
			"AWS_REGION=us-east-1",
			"AWS_ACCESS_KEY_ID=local-stub",
			"AWS_SECRET_ACCESS_KEY=local-stub",
			"PYTHONUNBUFFERED=1",
		},
	}

	mux := http.NewServeMux()
	webFS, _ := fs.Sub(assets, "web")
	mux.Handle("/", http.FileServer(http.FS(webFS)))
	mux.HandleFunc("/api/stream", s.handleStream)
	mux.HandleFunc("/api/bootstrap", s.handleBootstrap)
	mux.HandleFunc("/api/control", s.handleControl)
	mux.HandleFunc("/api/rules", s.handleRules)
	mux.HandleFunc("/api/artifacts", s.handleArtifacts)
	mux.HandleFunc("/bedrock/", stub.Handler)

	go s.drainResults()
	go s.generateLoop()
	go s.broadcastLoop()

	// Seed the console so the first frame the founder sees is already busy.
	s.seedHistory(38)

	if python == "" {
		log.Printf("WARNING: python3 not found; the appeal worker cannot start")
	} else if err := s.worker.Start(); err != nil {
		log.Printf("WARNING: appeal worker failed to start: %v", err)
	}

	addr := ":" + port
	log.Printf("pre-bill audit engine  ->  http://localhost:%s", port)
	log.Printf("embedded redis (RESP2) ->  127.0.0.1:%s   (redis-cli -p %s LRANGE %s 0 -1)", redisPort, redisPort, queueFlagged)
	log.Printf("bedrock stub           ->  http://127.0.0.1:%s/bedrock/model/%s/invoke", port, modelID)
	log.Fatal(http.ListenAndServe(addr, mux))
}

func (s *Server) seedHistory(n int) {
	for i := 0; i < n; i++ {
		s.mu.Lock()
		er := s.cfg.ErrorRate
		s.mu.Unlock()
		s.Process(Generate(er, ""))
	}
}

func (s *Server) generateLoop() {
	for {
		s.mu.Lock()
		rate, er := s.cfg.RatePerSec, s.cfg.ErrorRate
		s.mu.Unlock()
		if rate <= 0 {
			time.Sleep(120 * time.Millisecond)
			continue
		}
		gap := float64(time.Second) / rate
		time.Sleep(time.Duration(gap * (0.6 + rand.Float64()*0.8)))
		s.Process(Generate(er, ""))
	}
}

func (s *Server) broadcastLoop() {
	t := time.NewTicker(400 * time.Millisecond)
	for range t.C {
		s.hub.Emit("state", s.Snapshot())
	}
}

// ---------- helpers ----------

func findPython() string {
	for _, c := range []string{"python3", "python"} {
		if p, err := exec.LookPath(c); err == nil {
			return p
		}
	}
	return ""
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func clamp(v, lo, hi float64) float64 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func pushRing[T any](ring []T, v T, max int) []T {
	ring = append(ring, v)
	if len(ring) > max {
		ring = ring[len(ring)-max:]
	}
	return ring
}

func pctInt64(vals []int64, p float64) int64 {
	if len(vals) == 0 {
		return 0
	}
	c := append([]int64{}, vals...)
	sort.Slice(c, func(i, j int) bool { return c[i] < c[j] })
	return c[int(float64(len(c)-1)*p)]
}

func pctInt(vals []int, p float64) int {
	if len(vals) == 0 {
		return 0
	}
	c := append([]int{}, vals...)
	sort.Ints(c)
	return c[int(float64(len(c)-1)*p)]
}

func initials(s string) string {
	out := ""
	for _, w := range strings.Fields(s) {
		out += string(w[0])
	}
	if len(out) > 3 {
		out = out[:3]
	}
	return out
}
