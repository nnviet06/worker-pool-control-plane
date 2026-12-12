// Package slowdown reads the table of how much each class slows another on a shared worker.
package slowdown

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
)

// Sources a table may come from.
const (
	SourceCalibrate  = "calibrate"
	SourceFakeworker = "fakeworker"
)

// Table holds slowdown[a][b]: how much a request of class b slows down next to a running a.
type Table struct {
	Classes  []string               `json:"classes"`
	Slowdown [][]float64            `json:"slowdown"`
	Phases   map[string][][]float64 `json:"phases,omitempty"` // diagnosis only
	Source   string                 `json:"source"`
	Mix      map[string]float64     `json:"mix,omitempty"`  // share of each class it was measured at
	Load     float64                `json:"load,omitempty"` // fraction of pool capacity it was measured at

	index map[string]int
}

// Load reads and checks the table file at path.
func Load(path string) (*Table, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	t, err := Parse(f)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return t, nil
}

// Parse reads and checks one table; unknown fields are an error.
func Parse(r io.Reader) (*Table, error) {
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()
	var t Table
	if err := dec.Decode(&t); err != nil {
		return nil, err
	}
	if err := t.check(); err != nil {
		return nil, err
	}
	return &t, nil
}

// Ratio returns slowdown[running][incoming], or 1 when either class is not in the table.
func (t *Table) Ratio(running, incoming string) float64 {
	a, okA := t.index[running]
	b, okB := t.index[incoming]
	if !okA || !okB {
		return 1
	}
	return t.Slowdown[a][b]
}

func (t *Table) check() error {
	if len(t.Classes) == 0 {
		return errors.New("slowdown: no classes")
	}
	t.index = make(map[string]int, len(t.Classes))
	for i, c := range t.Classes {
		if c == "" {
			return errors.New("slowdown: empty class name")
		}
		if _, dup := t.index[c]; dup {
			return fmt.Errorf("slowdown: class %s listed twice", c)
		}
		t.index[c] = i
	}
	if err := t.checkMatrix("slowdown", t.Slowdown); err != nil {
		return err
	}
	for phase, m := range t.Phases {
		if err := t.checkMatrix("phase "+phase, m); err != nil {
			return err
		}
	}
	switch t.Source {
	case SourceFakeworker:
	case SourceCalibrate:
		if len(t.Mix) == 0 || t.Load <= 0 {
			return errors.New("slowdown: a calibrate table needs the mix and load it was measured at")
		}
	default:
		return fmt.Errorf("slowdown: source %q, want %s or %s", t.Source, SourceCalibrate, SourceFakeworker)
	}
	for c, share := range t.Mix {
		if _, ok := t.index[c]; !ok || share <= 0 {
			return fmt.Errorf("slowdown: mix entry %s=%v", c, share)
		}
	}
	return nil
}

func (t *Table) checkMatrix(name string, m [][]float64) error {
	n := len(t.Classes)
	if len(m) != n {
		return fmt.Errorf("slowdown: %s has %d rows, want %d", name, len(m), n)
	}
	for i, row := range m {
		if len(row) != n {
			return fmt.Errorf("slowdown: %s row %d has %d entries, want %d", name, i, len(row), n)
		}
		for _, v := range row {
			if v <= 0 {
				return fmt.Errorf("slowdown: %s has ratio %v, want a positive number", name, v)
			}
		}
	}
	return nil
}
