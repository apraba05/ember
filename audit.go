package main

import (
	"encoding/json"
	"fmt"
	"strings"
	"sync"
)

// ---------- ruleset ----------

// Match is the declarative predicate half of a rule. Every populated field must
// hold for the rule to fire; empty fields are simply not evaluated.
type Match struct {
	CodesAll     []string `json:"codes_all"`      // every code must be on the claim
	CodesAny     []string `json:"codes_any"`      // at least one of these must be present
	WithCodesAny []string `json:"with_codes_any"` // ...alongside at least one of these
	DxOnly       []string `json:"dx_only"`        // claim carries no diagnosis outside this set
	MissingAll   []string `json:"missing_all"`    // none of these may be present
	UnitsGt      int      `json:"units_gt"`       // a trigger line exceeds this unit count
}

type Rule struct {
	ID                string   `json:"id"`
	Type              string   `json:"type"`
	Title             string   `json:"title"`
	Detail            string   `json:"detail"`
	Citation          string   `json:"citation"`
	Match             Match    `json:"match"`
	DeniedCode        string   `json:"denied_code"` // literal CPT, or "trigger" for the matched code
	RequiresModifier  []string `json:"requires_modifier"`
	OverrideModifiers []string `json:"override_modifiers"`
	Remediation       string   `json:"remediation"`
	CARC              string   `json:"carc"`
	CARCText          string   `json:"carc_text"`
	RARC              string   `json:"rarc"`
	RARCText          string   `json:"rarc_text"`
	Severity          string   `json:"severity"`
	Enabled           bool     `json:"enabled"`
}

type Ruleset struct {
	Version string  `json:"version"`
	Source  string  `json:"source"`
	Rules   []*Rule `json:"rules"`

	mu sync.RWMutex
}

func LoadRuleset(raw []byte) (*Ruleset, error) {
	var rs Ruleset
	if err := json.Unmarshal(raw, &rs); err != nil {
		return nil, err
	}
	if len(rs.Rules) == 0 {
		return nil, fmt.Errorf("ruleset contains no rules")
	}
	return &rs, nil
}

func (rs *Ruleset) SetEnabled(id string, enabled bool) bool {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	for _, r := range rs.Rules {
		if r.ID == id {
			r.Enabled = enabled
			return true
		}
	}
	return false
}

func (rs *Ruleset) Snapshot() []Rule {
	rs.mu.RLock()
	defer rs.mu.RUnlock()
	out := make([]Rule, 0, len(rs.Rules))
	for _, r := range rs.Rules {
		out = append(out, *r)
	}
	return out
}

func (rs *Ruleset) ByID(id string) *Rule {
	rs.mu.RLock()
	defer rs.mu.RUnlock()
	for _, r := range rs.Rules {
		if r.ID == id {
			return r
		}
	}
	return nil
}

// ---------- claim model ----------

type Line struct {
	CPT       string   `json:"cpt"`
	Desc      string   `json:"desc"`
	Units     int      `json:"units"`
	Modifiers []string `json:"modifiers"`
	Charge    float64  `json:"charge"`
}

type Encounter struct {
	ID         string   `json:"id"`
	Patient    string   `json:"patient"`
	DOS        string   `json:"dos"`
	Payer      string   `json:"payer"`
	Provider   string   `json:"provider"`
	Specialty  string   `json:"specialty"`
	Dx         []string `json:"dx"`
	Lines      []Line   `json:"lines"`
	SeededRule string   `json:"seeded_rule"` // which defect the generator injected ("" = clean)
}

func (e *Encounter) TotalCharge() float64 {
	var t float64
	for _, l := range e.Lines {
		t += l.Charge * float64(l.Units)
	}
	return t
}

// Finding is one rule violation on one encounter, carrying everything the
// appeal drafter needs: the citation, the payer-side denial codes and the money.
type Finding struct {
	RuleID       string   `json:"rule_id"`
	Type         string   `json:"type"`
	Title        string   `json:"title"`
	Detail       string   `json:"detail"`
	Citation     string   `json:"citation"`
	Remediation  string   `json:"remediation"`
	CARC         string   `json:"carc"`
	CARCText     string   `json:"carc_text"`
	RARC         string   `json:"rarc"`
	RARCText     string   `json:"rarc_text"`
	Severity     string   `json:"severity"`
	TriggerCodes []string `json:"trigger_codes"`
	DeniedCode   string   `json:"denied_code"`
	AmountAtRisk float64  `json:"amount_at_risk"`
}

// ---------- engine ----------

// Audit runs every enabled rule against one encounter. It is deliberately a
// pure function: same claim plus same ruleset always yields the same findings,
// which is what makes a pre-bill edit engine auditable.
func (rs *Ruleset) Audit(enc *Encounter) []Finding {
	rs.mu.RLock()
	defer rs.mu.RUnlock()

	var findings []Finding
	for _, r := range rs.Rules {
		if !r.Enabled {
			continue
		}
		if f := evalRule(r, enc); f != nil {
			findings = append(findings, *f)
		}
	}
	return findings
}

func evalRule(r *Rule, enc *Encounter) *Finding {
	byCPT := map[string]Line{}
	for _, l := range enc.Lines {
		byCPT[l.CPT] = l
	}

	var trigger []string

	// codes_all: every listed code has to be on the claim.
	for _, c := range r.Match.CodesAll {
		if _, ok := byCPT[c]; !ok {
			return nil
		}
		trigger = append(trigger, c)
	}

	// codes_any (+ with_codes_any): a pairing between two groups, e.g. an E/M
	// code sitting next to a minor procedure.
	if len(r.Match.CodesAny) > 0 {
		hit := firstPresent(byCPT, r.Match.CodesAny)
		if hit == "" {
			return nil
		}
		trigger = append(trigger, hit)
		if len(r.Match.WithCodesAny) > 0 {
			partner := firstPresent(byCPT, r.Match.WithCodesAny)
			if partner == "" {
				return nil
			}
			trigger = append(trigger, partner)
		}
	}

	if len(trigger) == 0 {
		return nil
	}

	// missing_all: an add-on code with no primary to attach to.
	for _, c := range r.Match.MissingAll {
		if _, ok := byCPT[c]; ok {
			return nil
		}
	}

	// units_gt: at least one trigger line must exceed the unit threshold.
	if r.Match.UnitsGt > 0 {
		over := false
		for _, c := range trigger {
			if byCPT[c].Units > r.Match.UnitsGt {
				over = true
				break
			}
		}
		if !over {
			return nil
		}
	}

	// dx_only: the claim carries no diagnosis outside the unsupported set, so
	// nothing on it establishes medical necessity.
	if len(r.Match.DxOnly) > 0 {
		if len(enc.Dx) == 0 {
			return nil
		}
		for _, dx := range enc.Dx {
			if !contains(r.Match.DxOnly, dx) {
				return nil
			}
		}
	}

	// The claim matches the edit. It is only a violation if the coder has not
	// already justified it with an override modifier.
	if len(r.RequiresModifier) > 0 {
		// The first trigger code is the line that must carry the modifier.
		if hasAnyModifier(byCPT[trigger[0]], r.RequiresModifier) {
			return nil
		}
	} else if len(r.OverrideModifiers) > 0 {
		for _, c := range trigger {
			if hasAnyModifier(byCPT[c], r.OverrideModifiers) {
				return nil
			}
		}
	}

	denied := r.DeniedCode
	if denied == "" || denied == "trigger" {
		denied = trigger[0]
	}
	line := byCPT[denied]

	return &Finding{
		RuleID:       r.ID,
		Type:         r.Type,
		Title:        r.Title,
		Detail:       r.Detail,
		Citation:     r.Citation,
		Remediation:  r.Remediation,
		CARC:         r.CARC,
		CARCText:     r.CARCText,
		RARC:         r.RARC,
		RARCText:     r.RARCText,
		Severity:     r.Severity,
		TriggerCodes: trigger,
		DeniedCode:   denied,
		AmountAtRisk: round2(line.Charge * float64(max(line.Units, 1))),
	}
}

func firstPresent(byCPT map[string]Line, codes []string) string {
	for _, c := range codes {
		if _, ok := byCPT[c]; ok {
			return c
		}
	}
	return ""
}

func hasAnyModifier(l Line, mods []string) bool {
	for _, m := range l.Modifiers {
		if contains(mods, strings.ToUpper(strings.TrimSpace(m))) {
			return true
		}
	}
	return false
}

func contains(hay []string, needle string) bool {
	for _, h := range hay {
		if h == needle {
			return true
		}
	}
	return false
}
