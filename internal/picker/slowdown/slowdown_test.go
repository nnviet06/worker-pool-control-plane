package slowdown

import (
	"strings"
	"testing"
)

const fake = `{"source": "fakeworker", "classes": ["p", "d"], "slowdown": [[1.5, 2.5], [1.1, 1.2]]}`

func TestParseAndRatio(t *testing.T) {
	tb, err := Parse(strings.NewReader(fake))
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		running, incoming string
		want              float64
	}{
		{"p", "p", 1.5}, {"p", "d", 2.5}, {"d", "p", 1.1}, {"d", "d", 1.2},
		{"p", "other", 1}, {"other", "d", 1},
	}
	for _, c := range cases {
		if got := tb.Ratio(c.running, c.incoming); got != c.want {
			t.Errorf("Ratio(%s, %s) = %v, want %v", c.running, c.incoming, got, c.want)
		}
	}
}

func TestParseCalibrateTable(t *testing.T) {
	in := `{"source": "calibrate", "classes": ["p", "d"], "slowdown": [[2, 3], [1, 1.5]],
		"phases": {"prompt": [[1, 1], [1, 1]]}, "mix": {"p": 0.5, "d": 0.5}, "load": 0.8}`
	if _, err := Parse(strings.NewReader(in)); err != nil {
		t.Fatal(err)
	}
}

func TestParseRejects(t *testing.T) {
	for name, in := range map[string]string{
		"unknown field":     `{"source": "fakeworker", "classes": ["p"], "slowdown": [[1]], "extra": 1}`,
		"no classes":        `{"source": "fakeworker", "classes": [], "slowdown": []}`,
		"empty class":       `{"source": "fakeworker", "classes": [""], "slowdown": [[1]]}`,
		"class twice":       `{"source": "fakeworker", "classes": ["p", "p"], "slowdown": [[1, 1], [1, 1]]}`,
		"missing row":       `{"source": "fakeworker", "classes": ["p", "d"], "slowdown": [[1, 1]]}`,
		"short row":         `{"source": "fakeworker", "classes": ["p", "d"], "slowdown": [[1, 1], [1]]}`,
		"zero ratio":        `{"source": "fakeworker", "classes": ["p"], "slowdown": [[0]]}`,
		"bad phase":         `{"source": "fakeworker", "classes": ["p"], "slowdown": [[1]], "phases": {"x": [[1, 1]]}}`,
		"unknown source":    `{"source": "lab", "classes": ["p"], "slowdown": [[1]]}`,
		"calibrate no mix":  `{"source": "calibrate", "classes": ["p"], "slowdown": [[1]], "load": 0.8}`,
		"calibrate no load": `{"source": "calibrate", "classes": ["p"], "slowdown": [[1]], "mix": {"p": 1}}`,
		"mix unknown class": `{"source": "fakeworker", "classes": ["p"], "slowdown": [[1]], "mix": {"d": 1}}`,
	} {
		if _, err := Parse(strings.NewReader(in)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
