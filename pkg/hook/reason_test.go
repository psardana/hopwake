package hook

import (
	"testing"

	"github.com/psardana/hopwake/internal/hop"
)

func TestReasonOnlyOnDrop(t *testing.T) {
	const why = "humidity_percent 140 is outside 0 to 100"
	cases := []struct {
		name string
		op   hop.Op
		opts []Option
		want string
	}{
		{"drop with a reason", Drop, []Option{WithReason(why)}, why},
		{"drop without one", Drop, nil, ""},
		{"drop with an empty one", Drop, []Option{WithReason("")}, ""},
		{"drop with a payload too", Drop, []Option{WithPayload([]byte(`{}`)), WithReason(why)}, why},
		{"receive", Receive, []Option{WithReason(why)}, ""},
		{"route", Route, []Option{WithReason(why)}, ""},
		{"store", Store, []Option{WithReason(why)}, ""},
		{"serve", Serve, []Option{WithReason(why)}, ""},
	}
	for _, c := range cases {
		if got := reasonOf(c.op, c.opts); got != c.want {
			t.Errorf("%s: reason %q, want %q", c.name, got, c.want)
		}
	}
}
