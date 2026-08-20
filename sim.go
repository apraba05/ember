package main

import (
	"fmt"
	"math"
	"math/rand"
	"sync/atomic"
	"time"
)

// claimTemplate is a shape of encounter the generator can emit. Templates with
// a RuleID are deliberately mis-coded so a specific edit fires; the rest are
// clean, including two that are clean *because* the coder used the right
// override modifier.
type claimTemplate struct {
	RuleID    string
	Specialty string
	Dx        []string
	Lines     []Line
	Note      string
}

var dirtyTemplates = []claimTemplate{
	{
		RuleID: "NCCI-PTP-29881-29877", Specialty: "Orthopedic Surgery", Dx: []string{"M23.221"},
		Lines: []Line{
			{CPT: "29881", Desc: "Knee arthroscopy w/ meniscectomy, medial", Units: 1, Charge: 1840.00},
			{CPT: "29877", Desc: "Knee arthroscopy w/ chondroplasty", Units: 1, Charge: 412.00},
		},
		Note: "Chondroplasty billed with no compartment modifier",
	},
	{
		RuleID: "NCCI-PTP-80053-82947", Specialty: "Internal Medicine", Dx: []string{"E11.9"},
		Lines: []Line{
			{CPT: "80053", Desc: "Comprehensive metabolic panel", Units: 1, Charge: 64.50},
			{CPT: "82947", Desc: "Glucose, quantitative, blood", Units: 1, Charge: 22.75},
		},
		Note: "Panel component billed separately",
	},
	{
		RuleID: "NCCI-MUTEX-93000-93005", Specialty: "Cardiology", Dx: []string{"R00.0"},
		Lines: []Line{
			{CPT: "93000", Desc: "ECG, routine w/ interpretation and report", Units: 1, Charge: 156.00},
			{CPT: "93005", Desc: "ECG, tracing only", Units: 1, Charge: 48.25},
		},
		Note: "Global ECG billed with tracing-only code",
	},
	{
		RuleID: "MOD-25-EM-WITH-PROC", Specialty: "Family Medicine", Dx: []string{"M17.11", "M25.561"},
		Lines: []Line{
			{CPT: "99213", Desc: "Office visit, established patient, low MDM", Units: 1, Charge: 134.00},
			{CPT: "20610", Desc: "Arthrocentesis, major joint", Units: 1, Charge: 92.50},
		},
		Note: "E/M same day as injection, modifier 25 omitted",
	},
	{
		RuleID: "MOD-50-BILATERAL-69210", Specialty: "Otolaryngology", Dx: []string{"H61.23"},
		Lines: []Line{
			{CPT: "69210", Desc: "Removal impacted cerumen, unilateral", Units: 2, Charge: 62.00},
		},
		Note: "Bilateral reported as 2 units instead of modifier 50",
	},
	{
		RuleID: "DX-MISMATCH-99214-Z0000", Specialty: "Family Medicine", Dx: []string{"Z00.00"},
		Lines: []Line{
			{CPT: "99214", Desc: "Office visit, established patient, moderate MDM", Units: 1, Charge: 178.00},
		},
		Note: "Problem-focused E/M pointed at a routine exam diagnosis",
	},
	{
		RuleID: "DX-MISMATCH-71046-M5450", Specialty: "Radiology", Dx: []string{"M54.50"},
		Lines: []Line{
			{CPT: "71046", Desc: "Radiologic exam, chest, 2 views", Units: 1, Charge: 96.00},
		},
		Note: "Chest film linked to a lumbar diagnosis",
	},
	{
		RuleID: "MUE-11042-UNITS", Specialty: "Wound Care", Dx: []string{"L97.909"},
		Lines: []Line{
			{CPT: "11042", Desc: "Debridement, subcutaneous tissue, first 20 sq cm", Units: 3, Charge: 205.00},
		},
		Note: "Three units of a code with an MUE of one",
	},
	{
		RuleID: "ADDON-99417-NO-PRIMARY", Specialty: "Internal Medicine", Dx: []string{"J44.1"},
		Lines: []Line{
			{CPT: "99214", Desc: "Office visit, established patient, moderate MDM", Units: 1, Charge: 178.00},
			{CPT: "99417", Desc: "Prolonged outpatient E/M, each 15 min", Units: 1, Charge: 122.00},
		},
		Note: "Prolonged services add-on with no qualifying primary",
	},
}

var cleanTemplates = []claimTemplate{
	{
		Specialty: "Orthopedic Surgery", Dx: []string{"M23.221"},
		Lines: []Line{
			{CPT: "29881", Desc: "Knee arthroscopy w/ meniscectomy, medial", Units: 1, Charge: 1840.00},
			{CPT: "29877", Desc: "Knee arthroscopy w/ chondroplasty, lateral", Units: 1, Modifiers: []string{"XS"}, Charge: 412.00},
		},
		Note: "Separate compartment documented, modifier XS applied",
	},
	{
		Specialty: "Family Medicine", Dx: []string{"M17.11"},
		Lines: []Line{
			{CPT: "99213", Desc: "Office visit, established patient, low MDM", Units: 1, Modifiers: []string{"25"}, Charge: 134.00},
			{CPT: "20610", Desc: "Arthrocentesis, major joint", Units: 1, Charge: 92.50},
		},
		Note: "Separately identifiable E/M, modifier 25 applied",
	},
	{
		Specialty: "Family Medicine", Dx: []string{"J06.9"},
		Lines: []Line{{CPT: "99213", Desc: "Office visit, established patient, low MDM", Units: 1, Charge: 134.00}},
	},
	{
		Specialty: "Cardiology", Dx: []string{"R00.0"},
		Lines: []Line{{CPT: "93000", Desc: "ECG, routine w/ interpretation and report", Units: 1, Charge: 156.00}},
	},
	{
		Specialty: "Internal Medicine", Dx: []string{"E11.9"},
		Lines: []Line{{CPT: "80053", Desc: "Comprehensive metabolic panel", Units: 1, Charge: 64.50}},
	},
	{
		Specialty: "Wound Care", Dx: []string{"L97.909"},
		Lines: []Line{
			{CPT: "11042", Desc: "Debridement, subcutaneous tissue, first 20 sq cm", Units: 1, Charge: 205.00},
			{CPT: "11045", Desc: "Debridement, each additional 20 sq cm", Units: 2, Charge: 58.00},
		},
	},
	{
		Specialty: "Otolaryngology", Dx: []string{"H61.23"},
		Lines: []Line{{CPT: "69210", Desc: "Removal impacted cerumen, bilateral", Units: 1, Modifiers: []string{"50"}, Charge: 62.00}},
	},
	{
		Specialty: "Family Medicine", Dx: []string{"Z00.00"},
		Lines: []Line{{CPT: "99395", Desc: "Preventive visit, established, 18-39 yrs", Units: 1, Charge: 210.00}},
	},
	{
		Specialty: "Radiology", Dx: []string{"R07.9"},
		Lines: []Line{{CPT: "71046", Desc: "Radiologic exam, chest, 2 views", Units: 1, Charge: 96.00}},
	},
}

var payers = []string{
	"Meridian Health Plan",
	"Cascade Mutual",
	"Northstar Medicaid MCO",
	"Blue Ridge PPO",
	"Allegiant Medicare Advantage",
}

var providers = []string{
	"A. Reyes, MD",
	"T. Okafor, DO",
	"L. Bhatt, MD",
	"S. Kowalski, PA-C",
	"M. Duarte, MD",
}

var encSeq uint64 = 10400

// Generate builds one synthetic encounter. errorRate is the probability that
// the encounter is drawn from the mis-coded pool.
func Generate(errorRate float64, onlyRule string) *Encounter {
	var t claimTemplate
	switch {
	case onlyRule != "":
		t = dirtyTemplates[0]
		for _, d := range dirtyTemplates {
			if d.RuleID == onlyRule {
				t = d
				break
			}
		}
	case rand.Float64() < errorRate:
		t = dirtyTemplates[rand.Intn(len(dirtyTemplates))]
	default:
		t = cleanTemplates[rand.Intn(len(cleanTemplates))]
	}

	id := atomic.AddUint64(&encSeq, 1)
	lines := make([]Line, len(t.Lines))
	for i, l := range t.Lines {
		l.Modifiers = append([]string{}, l.Modifiers...)
		l.Charge = round2(l.Charge * (0.92 + rand.Float64()*0.16))
		lines[i] = l
	}

	return &Encounter{
		ID:         fmt.Sprintf("ENC-%d", id),
		Patient:    fmt.Sprintf("P-%04d", 1000+rand.Intn(8999)),
		DOS:        time.Now().AddDate(0, 0, -rand.Intn(21)-1).Format("2006-01-02"),
		Payer:      payers[rand.Intn(len(payers))],
		Provider:   providers[rand.Intn(len(providers))],
		Specialty:  t.Specialty,
		Dx:         append([]string{}, t.Dx...),
		Lines:      lines,
		SeededRule: t.RuleID,
	}
}

func round2(f float64) float64 { return math.Round(f*100) / 100 }
