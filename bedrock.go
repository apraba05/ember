package main

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"strings"
	"time"
)

// AppealJob is the unit of work that travels over Redis from the Go audit
// engine to the Python appeal worker.
type AppealJob struct {
	JobID     string    `json:"job_id"`
	Path      string    `json:"path"` // "prebill" (caught) or "denial" (slipped through)
	Encounter Encounter `json:"encounter"`
	Finding   Finding   `json:"finding"`
	Denial    *Denial   `json:"denial,omitempty"`
	QueuedAt  string    `json:"queued_at"`
}

type Denial struct {
	ERADate    string  `json:"era_date"`
	ClaimCtrl  string  `json:"claim_control_number"`
	DeniedAmt  float64 `json:"denied_amount"`
	AppealDays int     `json:"appeal_window_days"`
}

// ---------- Bedrock InvokeModel stub ----------

// BedrockStub answers the same HTTP contract as bedrock-runtime InvokeModel
// with an Anthropic messages payload, so the worker's client code is exactly
// what it would be against real Bedrock. Only the endpoint URL differs.
type BedrockStub struct {
	LatencyMs func() int
	Outage    func() bool
	OnCall    func(model string, inTok, outTok, ms int, ok bool)
}

type bedrockRequest struct {
	AnthropicVersion string `json:"anthropic_version"`
	MaxTokens        int    `json:"max_tokens"`
	System           string `json:"system"`
	Messages         []struct {
		Role    string `json:"role"`
		Content string `json:"content"`
	} `json:"messages"`
}

func (b *BedrockStub) Handler(w http.ResponseWriter, r *http.Request) {
	// Path is /bedrock/model/{modelId}/invoke
	model := "anthropic.claude-3-5-sonnet-20241022-v2:0"
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	for i, p := range parts {
		if p == "model" && i+1 < len(parts) {
			model = parts[i+1]
		}
	}

	var req bedrockRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeAWSError(w, 400, "ValidationException", "malformed request body")
		return
	}

	prompt := ""
	for _, m := range req.Messages {
		if m.Role == "user" {
			prompt = m.Content
		}
	}

	latency := b.LatencyMs()
	jitter := latency/4 + 1
	sleep := time.Duration(latency+rand.Intn(jitter)) * time.Millisecond
	time.Sleep(sleep)

	inTok := (len(req.System) + len(prompt)) / 4

	if b.Outage() {
		if b.OnCall != nil {
			b.OnCall(model, inTok, 0, int(sleep/time.Millisecond), false)
		}
		writeAWSError(w, 429, "ThrottlingException", "Too many requests, please wait before trying again.")
		return
	}

	job, err := extractJob(prompt)
	if err != nil {
		writeAWSError(w, 400, "ValidationException", "no <claim_json> block found in prompt")
		return
	}

	var text string
	if job.Path == "denial" {
		text = appealLetter(job)
	} else {
		text = correctionNotice(job)
	}

	outTok := len(text) / 4
	if b.OnCall != nil {
		b.OnCall(model, inTok, outTok, int(sleep/time.Millisecond), true)
	}

	resp := map[string]any{
		"id":          fmt.Sprintf("msg_stub_%06d", rand.Intn(1000000)),
		"type":        "message",
		"role":        "assistant",
		"model":       model,
		"content":     []map[string]string{{"type": "text", "text": text}},
		"stop_reason": "end_turn",
		"usage":       map[string]int{"input_tokens": inTok, "output_tokens": outTok},
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

func writeAWSError(w http.ResponseWriter, code int, errType, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("x-amzn-ErrorType", errType)
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(map[string]string{"__type": errType, "message": msg})
}

// extractJob pulls the structured claim the worker embedded in its prompt.
// A real model reads the same context out of the prompt text.
func extractJob(prompt string) (*AppealJob, error) {
	start := strings.Index(prompt, "<claim_json>")
	end := strings.Index(prompt, "</claim_json>")
	if start < 0 || end < 0 || end < start {
		return nil, fmt.Errorf("missing claim_json")
	}
	raw := prompt[start+len("<claim_json>") : end]
	var job AppealJob
	if err := json.Unmarshal([]byte(raw), &job); err != nil {
		return nil, err
	}
	return &job, nil
}

// ---------- document generation ----------

func appealLetter(j *AppealJob) string {
	e, f := j.Encounter, j.Finding
	amt := f.AmountAtRisk
	ctrl, window := "N/A", 90
	eraDate := e.DOS
	if j.Denial != nil {
		ctrl = j.Denial.ClaimCtrl
		window = j.Denial.AppealWindow()
		eraDate = j.Denial.ERADate
	}

	var b strings.Builder
	fmt.Fprintf(&b, "%s\n\n", time.Now().Format("January 2, 2006"))
	fmt.Fprintf(&b, "%s — Provider Appeals Unit\nRE: REQUEST FOR RECONSIDERATION\n\n", e.Payer)
	fmt.Fprintf(&b, "Claim control number : %s\n", ctrl)
	fmt.Fprintf(&b, "Patient / account    : %s\n", e.Patient)
	fmt.Fprintf(&b, "Date of service      : %s\n", e.DOS)
	fmt.Fprintf(&b, "Rendering provider   : %s (%s)\n", e.Provider, e.Specialty)
	fmt.Fprintf(&b, "Line under appeal    : CPT %s — $%.2f\n", f.DeniedCode, amt)
	fmt.Fprintf(&b, "Remittance dated     : %s (appeal window: %d days)\n\n", eraDate, window)

	fmt.Fprintf(&b, "Dear Appeals Reviewer,\n\n")
	fmt.Fprintf(&b, "We respectfully request reconsideration of the denial applied to CPT %s on the\n"+
		"above claim. The remittance advice returned CARC %s with RARC %s.\n\n", f.DeniedCode, f.CARC, f.RARC)

	fmt.Fprintf(&b, "1. BASIS OF THE DENIAL AS RECEIVED\n")
	fmt.Fprintf(&b, "   CARC %s — %s\n", f.CARC, wrapIndent(f.CARCText, 3, 74))
	fmt.Fprintf(&b, "   RARC %s — %s\n\n", f.RARC, wrapIndent(f.RARCText, 3, 74))

	fmt.Fprintf(&b, "2. GOVERNING CODING AUTHORITY\n")
	fmt.Fprintf(&b, "   %s\n", wrapIndent(f.Citation, 3, 74))
	fmt.Fprintf(&b, "   %s\n\n", wrapIndent(f.Detail, 3, 74))

	fmt.Fprintf(&b, "3. WHY THE ADJUSTMENT SHOULD BE REVERSED\n")
	fmt.Fprintf(&b, "   %s\n\n", wrapIndent(argumentFor(j), 3, 74))

	fmt.Fprintf(&b, "4. DOCUMENTATION ENCLOSED\n")
	for _, d := range enclosures(j) {
		fmt.Fprintf(&b, "   - %s\n", d)
	}
	fmt.Fprintf(&b, "\n")

	fmt.Fprintf(&b, "5. ACTION REQUESTED\n")
	fmt.Fprintf(&b, "   %s\n\n", wrapIndent(requestedAction(j), 3, 74))

	fmt.Fprintf(&b, "Please direct correspondence regarding this reconsideration to the revenue\n"+
		"integrity contact on file. Thank you for your review.\n\n")
	fmt.Fprintf(&b, "Sincerely,\n\nRevenue Integrity Department\nOn behalf of %s\n", e.Provider)
	fmt.Fprintf(&b, "\n--\nDrafted by the pre-bill audit agent | rule %s | generated %s\n",
		f.RuleID, time.Now().Format(time.RFC3339))
	return b.String()
}

func correctionNotice(j *AppealJob) string {
	e, f := j.Encounter, j.Finding
	var b strings.Builder
	fmt.Fprintf(&b, "PRE-BILL CORRECTION NOTICE — HELD BEFORE SUBMISSION\n")
	fmt.Fprintf(&b, "%s\n\n", strings.Repeat("=", 68))
	fmt.Fprintf(&b, "Encounter    : %s        Patient: %s\n", e.ID, e.Patient)
	fmt.Fprintf(&b, "Date of svc  : %s        Payer:   %s\n", e.DOS, e.Payer)
	fmt.Fprintf(&b, "Provider     : %s (%s)\n", e.Provider, e.Specialty)
	fmt.Fprintf(&b, "Coded lines  : %s\n", lineSummary(e))
	fmt.Fprintf(&b, "Diagnoses    : %s\n\n", strings.Join(e.Dx, ", "))

	fmt.Fprintf(&b, "EDIT TRIPPED : %s [%s]\n", f.Title, f.RuleID)
	fmt.Fprintf(&b, "SEVERITY     : %s\n", strings.ToUpper(f.Severity))
	fmt.Fprintf(&b, "AT RISK      : $%.2f on CPT %s\n\n", f.AmountAtRisk, f.DeniedCode)

	fmt.Fprintf(&b, "WHY THIS WOULD DENY\n")
	fmt.Fprintf(&b, "  %s\n", wrapIndent(f.Detail, 2, 74))
	fmt.Fprintf(&b, "  Authority: %s\n\n", wrapIndent(f.Citation, 2, 74))

	fmt.Fprintf(&b, "PROJECTED REMITTANCE IF SUBMITTED AS CODED\n")
	fmt.Fprintf(&b, "  CARC %s — %s\n", f.CARC, wrapIndent(f.CARCText, 2, 74))
	fmt.Fprintf(&b, "  RARC %s — %s\n\n", f.RARC, wrapIndent(f.RARCText, 2, 74))

	fmt.Fprintf(&b, "CORRECTION TO APPLY BEFORE RELEASE\n")
	fmt.Fprintf(&b, "  %s\n\n", wrapIndent(f.Remediation, 2, 74))

	fmt.Fprintf(&b, "OUTCOME\n")
	fmt.Fprintf(&b, "  Claim held in pre-bill queue. Applying the correction above avoids a\n")
	fmt.Fprintf(&b, "  CARC %s denial, one appeal cycle, and roughly %d days of A/R aging on\n", f.CARC, 34)
	fmt.Fprintf(&b, "  $%.2f.\n", f.AmountAtRisk)
	fmt.Fprintf(&b, "\n--\nDrafted by the pre-bill audit agent | rule %s | generated %s\n",
		f.RuleID, time.Now().Format(time.RFC3339))
	return b.String()
}

func argumentFor(j *AppealJob) string {
	f := j.Finding
	switch f.Type {
	case "ncci_ptp":
		return fmt.Sprintf("This Procedure-to-Procedure pair carries a modifier indicator of 1, which "+
			"permits separate reporting when the services are distinct. The operative report for %s "+
			"documents the two procedures in separate anatomic compartments, satisfying the override "+
			"criteria. %s", j.Encounter.DOS, f.Remediation)
	case "ncci_mutually_exclusive":
		return fmt.Sprintf("We do not contest the edit. CPT %s was reported in error alongside the "+
			"global service and is withdrawn. The remaining line represents the service actually "+
			"performed and documented, and is payable at the contracted rate.", f.DeniedCode)
	case "modifier_required":
		return fmt.Sprintf("The documentation supports a significant, separately identifiable service "+
			"beyond the work inherent in the same-day procedure. The history, examination and medical "+
			"decision making stand on their own in the note for %s. %s", j.Encounter.DOS, f.Remediation)
	case "cpt_icd_mismatch":
		return fmt.Sprintf("The denial rests on diagnosis linkage rather than on the service itself. "+
			"The encounter documentation records an indication that supports medical necessity; the "+
			"claim carried the wrong diagnosis pointer. %s", f.Remediation)
	case "mue":
		return fmt.Sprintf("The units billed exceed the Medically Unlikely Edit for CPT %s. The "+
			"additional work was genuinely performed and documented, but must be reported with the "+
			"add-on code rather than as additional units. %s", f.DeniedCode, f.Remediation)
	case "addon_without_primary":
		return fmt.Sprintf("The qualifying primary service was performed and documented on %s but was "+
			"omitted from the submitted claim. %s", j.Encounter.DOS, f.Remediation)
	}
	return f.Remediation
}

func enclosures(j *AppealJob) []string {
	e := j.Encounter
	base := []string{
		fmt.Sprintf("Operative / encounter note, %s, signed by %s", e.DOS, e.Provider),
		fmt.Sprintf("Corrected claim detail for CPT %s", j.Finding.DeniedCode),
		fmt.Sprintf("Remittance advice excerpt showing CARC %s / RARC %s", j.Finding.CARC, j.Finding.RARC),
	}
	switch j.Finding.Type {
	case "ncci_ptp", "ncci_mutually_exclusive":
		base = append(base, "NCCI Policy Manual excerpt for the cited edit pair")
	case "cpt_icd_mismatch":
		base = append(base, "Local Coverage Determination excerpt and diagnosis crosswalk")
	case "mue":
		base = append(base, "CMS MUE table excerpt for the cited code")
	}
	return base
}

func requestedAction(j *AppealJob) string {
	f := j.Finding
	return fmt.Sprintf("Reprocess claim line CPT %s in the amount of $%.2f. %s Please issue a "+
		"corrected remittance reversing the CARC %s adjustment.", f.DeniedCode, f.AmountAtRisk,
		f.Remediation, f.CARC)
}

func (d *Denial) AppealWindow() int {
	if d.AppealDays == 0 {
		return 90
	}
	return d.AppealDays
}

func lineSummary(e Encounter) string {
	parts := make([]string, 0, len(e.Lines))
	for _, l := range e.Lines {
		s := l.CPT
		if len(l.Modifiers) > 0 {
			s += "-" + strings.Join(l.Modifiers, "-")
		}
		if l.Units > 1 {
			s += fmt.Sprintf(" x%d", l.Units)
		}
		parts = append(parts, s)
	}
	return strings.Join(parts, ", ")
}

// wrapIndent hard-wraps text at width, indenting continuation lines so the
// generated documents look like something a biller would actually send.
func wrapIndent(s string, indent, width int) string {
	pad := strings.Repeat(" ", indent)
	words := strings.Fields(s)
	if len(words) == 0 {
		return ""
	}
	var b strings.Builder
	lineLen := 0
	for i, w := range words {
		if i > 0 {
			if lineLen+1+len(w) > width {
				b.WriteString("\n" + pad)
				lineLen = 0
			} else {
				b.WriteString(" ")
				lineLen++
			}
		}
		b.WriteString(w)
		lineLen += len(w)
	}
	return b.String()
}
