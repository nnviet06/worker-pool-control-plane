// Package probelog defines the JSONL lines the experiment 0 runner writes and the report reads.
package probelog

import "time"

// Request classes, line types, roles and statuses.
const (
	Prefill = "prefill"
	Decode  = "decode"

	TypeRun     = "run"
	TypeCase    = "case"
	TypeRequest = "request"

	RoleMeasured   = "measured"
	RoleWarmup     = "warmup"
	RoleBackground = "background"

	StatusOK      = "ok"
	StatusTimeout = "timeout"
	StatusError   = "error"
)

// Case names. In 0b, "a|b" is class a measured next to a background loop of class b.
const (
	CaseAlone = "alone"
	CaseCross = "cross"
	CaseSame  = "same"

	CaseP  = "p"
	CaseD  = "d"
	CasePP = "p|p"
	CasePD = "p|d"
	CaseDP = "d|p"
	CaseDD = "d|d"
)

// Run is the first line of a file: the settings the run used.
type Run struct {
	Type    string    `json:"type"`
	Exp     string    `json:"exp"`
	Model   string    `json:"model"`
	Rounds  int       `json:"rounds"`
	N       int       `json:"n"`
	Warmup  int       `json:"warmup"`
	Timeout string    `json:"timeout"`
	Args    []string  `json:"args"`
	Start   time.Time `json:"start"`
}

// Case closes one case of one round with the paging seen while it ran.
type Case struct {
	Type            string    `json:"type"`
	Exp             string    `json:"exp"`
	Round           int       `json:"round"`
	Case            string    `json:"case"`
	Start           time.Time `json:"start"`
	End             time.Time `json:"end"`
	CpusetA         string    `json:"cpuset_a"` // read back from Docker, not the intended value
	CpusetB         string    `json:"cpuset_b"`
	SwapInPages     int64     `json:"swap_in_pages"`
	HostSamples     int       `json:"host_samples"`
	HostPagesInMean float64   `json:"host_pages_in_mean"`
	HostPagesInMax  float64   `json:"host_pages_in_max"`
	HostAvailMinMB  float64   `json:"host_avail_min_mb"`
}

// Request is one finished request with the timings Ollama reported.
type Request struct {
	Type         string    `json:"type"`
	Exp          string    `json:"exp"`
	Round        int       `json:"round"`
	Case         string    `json:"case"`
	Role         string    `json:"role"`
	Worker       string    `json:"worker"`
	Class        string    `json:"class"`
	Start        time.Time `json:"start"`
	Status       string    `json:"status"`
	Err          string    `json:"err,omitempty"`
	PromptTokens int       `json:"prompt_tokens"`
	PromptMs     float64   `json:"prompt_ms"`
	EvalTokens   int       `json:"eval_tokens"`
	EvalMs       float64   `json:"eval_ms"`
	WallMs       float64   `json:"wall_ms"`
	Invalid      string    `json:"invalid,omitempty"`
}

// Bounded reports whether a timeout in the case counts as a latency of at least the timeout: the
// cases where A shares its cores or its other slot, so a timeout is extreme contention there, not
// a broken request.
func Bounded(cas string) bool {
	switch cas {
	case CaseSame, CasePP, CasePD, CaseDP, CaseDD:
		return true
	}
	return false
}

// Valid reports whether the request finished and passed the shape checks.
func (r Request) Valid() bool { return r.Status == StatusOK && r.Invalid == "" }
