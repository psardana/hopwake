// Command guidedoc keeps the scenario guides (docs/guides) true to what
// Hopwake actually does. A guide is prose written by hand with marked blocks
// that hold real values: the payload at each hop, the rules that read it, the
// journey ID worked out from those values, the verdicts, alerts and mapping
// proposals. guidedoc fills those blocks.
//
//	guidedoc capture -scenario mqtt-kafka -device SN00000032 [-alerts file]
//	    watch the device on a running scenario, wait for one reading that
//	    reached every hop with its payload, and save it with the fleet's
//	    verdicts, the mapping proposals and the alerts to
//	    docs/guides/data/<scenario>.json
//	guidedoc render [-scenario s]   fill the guide's blocks from that file
//	guidedoc check                  fail when a guide differs from what render makes
//
// A block is written as
//
//	<!-- guide:payload hop=hook:latest.stored -->
//	(filled by guidedoc)
//	<!-- /guide -->
//
// Kinds: payload hop=…, rule hop=…, journey-id, hops, verdict device=…,
// verdicts, mapping from=… to=…, alerts, screenshot name=… alt="…".
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/psardana/hopwake/internal/journey"
)

// Capture is what one run of a scenario showed.
type Capture struct {
	Scenario   string          `json:"scenario"`
	CapturedAt time.Time       `json:"captured_at"`
	Note       string          `json:"note,omitempty"` // e.g. where it ran
	Tenant     string          `json:"tenant"`
	Precision  string          `json:"time_precision"`
	Route      string          `json:"route"`
	Journey    CapturedJourney `json:"journey"`
	Verdicts   []Verdict       `json:"verdicts"`
	Mappings   []Mapping       `json:"mappings"`
	Alerts     []Alert         `json:"alerts,omitempty"`
	Aggregates []Aggregate     `json:"aggregates,omitempty"` // outputs the device's readings went into
	Groups     []GroupVerdict  `json:"groups,omitempty"`     // groups whose devices failed together
}

// Aggregate is one output a job made from many readings.
type Aggregate struct {
	Hop      string    `json:"hop"`
	Op       string    `json:"op"`
	Key      string    `json:"key"`
	Start    time.Time `json:"start"`
	End      time.Time `json:"end"`
	InputHop string    `json:"input_hop"`
	Inputs   int       `json:"inputs"`
	Devices  int       `json:"device_count"`
	Output   string    `json:"output,omitempty"`
}

type CapturedJourney struct {
	ID          string `json:"id"`
	Device      string `json:"device"`
	MessageType string `json:"message_type,omitempty"`
	Time        string `json:"time,omitempty"` // as it enters the journey ID
	Seq         uint64 `json:"seq,omitempty"`  // for readings that carry a sequence number
	Hops        []Hop  `json:"hops"`
}

type Hop struct {
	Hop     string          `json:"hop"`
	Label   string          `json:"label,omitempty"`
	Via     string          `json:"via,omitempty"`
	Op      string          `json:"op"`
	At      time.Time       `json:"at"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

type Verdict struct {
	Device   string    `json:"device"`
	State    string    `json:"state"`
	Sentence string    `json:"sentence"`
	Findings []Finding `json:"findings,omitempty"` // readings that broke a confirmed mapping
	Invalid  []Invalid `json:"invalid,omitempty"`  // readings that broke a declared schema
	Group    string    `json:"group,omitempty"`    // name:value of a group failing together, this device among them
}

// GroupVerdict is a group of devices, such as a plant, whose devices failed
// together, as the fleet said it.
type GroupVerdict struct {
	Name    string `json:"name"`
	Value   string `json:"value"`
	Devices int    `json:"devices"`
	Event   *struct {
		State    string `json:"state"`
		Affected int    `json:"affected"`
		Sentence string `json:"sentence"`
	} `json:"event,omitempty"`
}

// Finding is a watched device's readings checked against a confirmed mapping.
type Finding struct {
	Via     string `json:"via"`
	Checked int    `json:"checked"`
	Broken  int    `json:"broken"`
	Seq     uint64 `json:"seq"`
	Example struct {
		Field string `json:"field"`
		Expr  string `json:"expr"`
		In    any    `json:"in"`
		Want  any    `json:"want"`
		Got   any    `json:"got"`
	} `json:"example"`
}

// Invalid is a hop where a device's readings broke the declared schema.
type Invalid struct {
	Hop    string `json:"hop"`
	Count  int    `json:"invalid"`
	Reason string `json:"invalid_reason"`
}

type Mapping struct {
	From      string     `json:"from"`
	To        string     `json:"to"`
	Via       string     `json:"via,omitempty"`
	Pairs     int        `json:"pairs"`
	Devices   int        `json:"devices"`
	Relations []Relation `json:"relations"`
	Dropped   []string   `json:"dropped,omitempty"`
	New       []string   `json:"new,omitempty"`
}

type Relation struct {
	Out  string `json:"out"`
	Expr string `json:"expr"`
	Kind string `json:"kind"`
}

type Alert struct {
	Event   string   `json:"event"`
	State   string   `json:"state"`
	Devices []string `json:"devices"`
	StopsAt string   `json:"stops_at,omitempty"`
	Service string   `json:"service,omitempty"`
	Reason  string   `json:"reason,omitempty"`
	// Group is set when the devices are most of one group failing together.
	Group     string `json:"group,omitempty"`
	GroupSize int    `json:"group_size,omitempty"`
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: guidedoc capture|render|check [flags]")
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "capture":
		err = capture(os.Args[2:])
	case "render":
		err = renderAll(os.Args[2:], false)
	case "check":
		err = renderAll(os.Args[2:], true)
	default:
		err = fmt.Errorf("unknown command %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "guidedoc:", err)
		os.Exit(1)
	}
}

// ---- capture

type client struct {
	base, token string
	http        *http.Client
}

func (c client) get(ctx context.Context, path string, v any) error {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, c.base+path, nil)
	req.Header.Set("Authorization", "Bearer "+c.token)
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 {
		return fmt.Errorf("GET %s: %s %s", path, resp.Status, bytes.TrimSpace(b))
	}
	return json.Unmarshal(b, v)
}

func (c client) post(ctx context.Context, path, body string) error {
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, c.base+path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		return fmt.Errorf("POST %s: %s", path, resp.Status)
	}
	return nil
}

func capture(args []string) error {
	fs := flag.NewFlagSet("capture", flag.ExitOnError)
	scenario := fs.String("scenario", "", "the scenario's name: the guide is docs/guides/<scenario>.md")
	device := fs.String("device", "", "a healthy device whose readings reach every hop")
	api := fs.String("api", envOr("API", "http://localhost:8090"), "the project's journey service base URL")
	token := fs.String("token", envOr("HOPWAKE_CHECKS_TOKEN", "hopwake-dev-checks"), "a token with viewer and watcher roles")
	alertsFile := fs.String("alerts", "", "a file with what the alert webhook received (JSON array), optional")
	note := fs.String("note", "", "where this run happened, shown in the guide")
	also := fs.String("also", "", "devices to capture in full though the fleet calls them healthy, comma-separated (wrong values, schema breaks)")
	wait := fs.Duration("wait", 6*time.Minute, "how long to wait for a complete reading")
	precision := fs.Duration("precision", time.Second, "the rules file's time_precision")
	_ = fs.Parse(args)
	if *scenario == "" || *device == "" {
		return errors.New("capture needs -scenario and -device")
	}
	ctx := context.Background()
	c := client{base: strings.TrimRight(*api, "/"), token: *token, http: &http.Client{Timeout: 30 * time.Second}}
	if err := c.post(ctx, "/api/devices/"+url.PathEscape(*device)+"/watch", `{"minutes":60,"note":"guide capture"}`); err != nil {
		return err
	}
	type devResp struct {
		Tenant    string            `json:"tenant"`
		RouteName string            `json:"route_name"`
		Route     []string          `json:"route"`
		Optional  []string          `json:"optional"`
		Labels    map[string]string `json:"labels"`
		Via       map[string]string `json:"via"`
		Verdict   Verdict           `json:"verdict"`
		Findings  []Finding         `json:"findings"`
		Aggr      struct {
			Fed []Aggregate `json:"fed"`
		} `json:"aggregates"`
		Hops     []Invalid `json:"hops"`
		Journeys []struct {
			ID   string `json:"journey_id"`
			Hops []struct {
				Hop string `json:"hop"`
			} `json:"hops"`
		} `json:"journeys"`
		Routes []struct {
			Name      string         `json:"name"`
			SeenTypes map[string]int `json:"seen_types"`
		} `json:"routes"`
	}
	type jResp struct {
		Hops []struct {
			Device  string    `json:"device"`
			Seq     uint64    `json:"seq"`
			Hop     string    `json:"hop"`
			Op      string    `json:"op"`
			At      time.Time `json:"at"`
			Payload string    `json:"payload"`
		} `json:"hops"`
	}
	started := time.Now()
	deadline := started.Add(*wait)
	var dev devResp
	var found *CapturedJourney
	for found == nil {
		if time.Now().After(deadline) {
			return fmt.Errorf("no reading of %s reached every hop with its payload within %s", *device, *wait)
		}
		if err := c.get(ctx, "/api/devices/"+url.PathEscape(*device), &dev); err != nil {
			return err
		}
		onRoute := map[string]bool{}
		for _, h := range dev.Route {
			onRoute[h] = true
		}
		for _, j := range dev.Journeys {
			if len(j.Hops) < len(dev.Route)-len(dev.Optional) {
				continue
			}
			var jr jResp
			if err := c.get(ctx, "/api/journeys/"+j.ID, &jr); err != nil {
				return err
			}
			cj := CapturedJourney{ID: j.ID, Device: *device}
			complete := true
			seen := map[string]bool{}
			for _, h := range jr.Hops {
				// Devices that start counting again when they restart give a
				// journey ID again; only readings since the capture began
				// belong to this one (payloads exist only while watched).
				if h.At.Before(started.Add(-time.Minute)) {
					continue
				}
				if seen[h.Hop] {
					continue // a served reading may be marked again; the first counts
				}
				if strings.HasPrefix(h.Hop, "group:") && !onRoute[h.Hop] {
					continue // another sink of the same topic: a channel of its own
				}
				seen[h.Hop] = true
				if h.Seq > 0 {
					cj.Seq = h.Seq
				}
				x := Hop{Hop: h.Hop, Label: dev.Labels[h.Hop], Via: dev.Via[h.Hop], Op: h.Op, At: h.At}
				if h.Payload != "" {
					x.Payload = json.RawMessage(h.Payload)
				} else if !strings.HasPrefix(h.Hop, "device:") && !strings.HasPrefix(h.Hop, "span:") && !strings.HasPrefix(h.Hop, "group:") {
					complete = false // device marks, services' own spans and consumer groups carry no payload; taps and hooks must
				}
				cj.Hops = append(cj.Hops, x)
			}
			optional := map[string]bool{}
			for _, h := range dev.Optional {
				optional[h] = true
			}
			// Prefer a reading that also reached the optional hops; settle for
			// one without them only in the second half of the wait.
			strict := time.Until(deadline) > *wait/2
			for _, h := range dev.Route {
				if !seen[h] && (strict || !optional[h]) {
					complete = false
				}
			}
			if complete {
				// In the route's order: hops a few microseconds apart may
				// have been recorded the other way round.
				// A hop off the route (a service's own span) goes after the
				// route hop it followed in time.
				pos := map[string]int{}
				for i, h := range dev.Route {
					pos[h] = 2 * i
				}
				key := map[string]int{}
				for _, h := range cj.Hops {
					if p, ok := pos[h.Hop]; ok {
						key[h.Hop] = p
						continue
					}
					k := -1
					for _, r := range cj.Hops {
						if p, ok := pos[r.Hop]; ok && !r.At.After(h.At) && p+1 > k {
							k = p + 1
						}
					}
					key[h.Hop] = k
				}
				sort.SliceStable(cj.Hops, func(a, b int) bool { return key[cj.Hops[a].Hop] < key[cj.Hops[b].Hop] })
				found = &cj
				break
			}
		}
		if found == nil {
			time.Sleep(10 * time.Second)
		}
	}
	// The journey ID worked out from the values: the type the route saw and
	// the device's own time at the first hop that carries it.
	for _, r := range dev.Routes {
		if r.Name == dev.RouteName {
			for t := range r.SeenTypes {
				found.MessageType = t
			}
		}
	}
	for _, h := range found.Hops {
		if len(h.Payload) == 0 {
			continue
		}
		var p map[string]any
		_ = json.Unmarshal(h.Payload, &p)
		for _, f := range []string{"measured_at", "timestamp", "time", "ts", "observed_at"} {
			if s, ok := p[f].(string); ok {
				if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
					found.Time = journey.FormatTime(t, *precision)
				}
			}
		}
		if found.Time != "" {
			break
		}
	}
	if found.Seq > 0 {
		found.MessageType, found.Time = "", "" // known by its number, not its time
		if id := journey.ID(dev.Tenant, *device, found.Seq); id != found.ID {
			return fmt.Errorf("the journey ID worked out from the values (%s) is not the one Hopwake gave (%s)", id, found.ID)
		}
	} else if found.Time != "" {
		k := journey.Key{Tenant: dev.Tenant, Device: *device, Type: found.MessageType, Time: found.Time}
		if k.ID() != found.ID {
			return fmt.Errorf("the journey ID worked out from the values (%s) is not the one Hopwake gave (%s)", k.ID(), found.ID)
		}
	}
	if n := len(dev.Aggr.Fed); n > 0 {
		dev.Aggr.Fed = dev.Aggr.Fed[:min(n, 1)]
	}
	out := Capture{Aggregates: dev.Aggr.Fed, Scenario: *scenario, CapturedAt: time.Now().UTC().Truncate(time.Second), Note: *note, Tenant: dev.Tenant,
		Precision: precision.String(), Route: dev.RouteName, Journey: *found}
	// Every device that is not healthy, in its own words.
	var fleet struct {
		Devices []struct {
			Device     string `json:"device"`
			State      string `json:"state"`
			GroupEvent string `json:"group_event"`
		} `json:"devices"`
		Groups []GroupVerdict `json:"groups"`
	}
	if err := c.get(ctx, "/api/fleet", &fleet); err != nil {
		return err
	}
	out.Verdicts = append(out.Verdicts, Verdict{Device: *device, State: dev.Verdict.State, Sentence: dev.Verdict.Sentence})
	extra := map[string]bool{}
	for _, d := range strings.Split(*also, ",") {
		if d = strings.TrimSpace(d); d != "" {
			extra[d] = true
		}
	}
	for _, d := range fleet.Devices {
		if (d.State == "ok" && !extra[d.Device]) || d.Device == *device {
			continue
		}
		var dr devResp
		if err := c.get(ctx, "/api/devices/"+url.PathEscape(d.Device), &dr); err != nil {
			return err
		}
		v := Verdict{Device: d.Device, State: d.State, Sentence: dr.Verdict.Sentence, Findings: dr.Findings, Group: d.GroupEvent}
		for _, h := range dr.Hops {
			if h.Count > 0 {
				v.Invalid = append(v.Invalid, h)
			}
		}
		out.Verdicts = append(out.Verdicts, v)
	}
	sort.Slice(out.Verdicts[1:], func(i, j int) bool { return out.Verdicts[i+1].Device < out.Verdicts[j+1].Device })
	for _, g := range fleet.Groups {
		if g.Event != nil {
			out.Groups = append(out.Groups, g)
		}
	}
	var maps struct {
		Edges []struct {
			Route     string     `json:"route"`
			From      string     `json:"from"`
			To        string     `json:"to"`
			Via       string     `json:"via"`
			Pairs     int        `json:"pairs"`
			Devices   int        `json:"devices"`
			Relations []Relation `json:"relations"`
			Dropped   []any      `json:"dropped"`
			New       []any      `json:"new"`
		} `json:"edges"`
	}
	if err := c.get(ctx, "/api/mappings", &maps); err != nil {
		return err
	}
	for _, e := range maps.Edges {
		if e.Route != dev.RouteName || e.Pairs == 0 {
			continue
		}
		m := Mapping{From: e.From, To: e.To, Via: e.Via, Pairs: e.Pairs, Devices: e.Devices}
		for _, r := range e.Relations {
			m.Relations = append(m.Relations, Relation{Out: r.Out, Expr: r.Expr, Kind: r.Kind})
		}
		m.Dropped, m.New = fieldNames(e.Dropped), fieldNames(e.New)
		out.Mappings = append(out.Mappings, m)
	}
	if *alertsFile != "" {
		b, err := os.ReadFile(*alertsFile)
		if err != nil {
			return err
		}
		if err := json.Unmarshal(b, &out.Alerts); err != nil {
			return fmt.Errorf("%s: %w", *alertsFile, err)
		}
	}
	b, _ := json.MarshalIndent(out, "", "  ")
	path := filepath.Join("docs/guides/data", *scenario+".json")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	if err := os.WriteFile(path, append(b, '\n'), 0o644); err != nil {
		return err
	}
	fmt.Printf("captured %s: journey %s over %d hops, %d verdicts, %d mapped edges, %d alerts\n",
		path, found.ID, len(found.Hops), len(out.Verdicts), len(out.Mappings), len(out.Alerts))
	return nil
}

// fieldNames reads a list of dropped or new fields, as names or {path: …}.
func fieldNames(xs []any) []string {
	var out []string
	for _, x := range xs {
		switch v := x.(type) {
		case string:
			out = append(out, v)
		case map[string]any:
			if p, ok := v["path"].(string); ok {
				out = append(out, p)
			} else if p, ok := v["field"].(string); ok {
				out = append(out, p)
			}
		}
	}
	return out
}

func envOr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

// ---- render and check

var block = regexp.MustCompile(`(?s)<!-- guide:([a-z-]+)((?: [a-z]+=(?:"[^"]*"|\S+))*) -->\n.*?<!-- /guide -->`)
var attr = regexp.MustCompile(`([a-z]+)=("[^"]*"|\S+)`)

func renderAll(args []string, check bool) error {
	fs := flag.NewFlagSet("render", flag.ExitOnError)
	only := fs.String("scenario", "", "one scenario; default every guide with a captured file")
	dir := fs.String("dir", "docs/guides", "the guides' folder")
	_ = fs.Parse(args)
	files, _ := filepath.Glob(filepath.Join(*dir, "data", "*.json"))
	if len(files) == 0 {
		return nil
	}
	var stale []string
	for _, f := range files {
		name := strings.TrimSuffix(filepath.Base(f), ".json")
		if *only != "" && name != *only {
			continue
		}
		b, err := os.ReadFile(f)
		if err != nil {
			return err
		}
		var c Capture
		if err := json.Unmarshal(b, &c); err != nil {
			return fmt.Errorf("%s: %w", f, err)
		}
		guide := filepath.Join(*dir, name+".md")
		src, err := os.ReadFile(guide)
		if err != nil {
			return err
		}
		rules, err := os.ReadFile(rulesFile(name))
		if err != nil {
			return err
		}
		out, err := render(string(src), c, string(rules), name)
		if err != nil {
			return fmt.Errorf("%s: %w", guide, err)
		}
		if out == string(src) {
			continue
		}
		if check {
			stale = append(stale, guide)
			continue
		}
		if err := os.WriteFile(guide, []byte(out), 0o644); err != nil {
			return err
		}
		fmt.Println("rendered", guide)
	}
	// The README quotes captured values too, each block naming its scenario.
	if *only == "" {
		if err := renderReadme("README.md", *dir, check, &stale); err != nil {
			return err
		}
	}
	if len(stale) > 0 {
		return fmt.Errorf("out of date with their captured data (run go run ./cmd/guidedoc render): %s", strings.Join(stale, ", "))
	}
	return nil
}

// renderReadme fills the README's blocks; each names its scenario
// (scenario=mqtt-kafka), whose capture it reads.
func renderReadme(path, dir string, check bool, stale *[]string) error {
	src, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	var firstErr error
	out := block.ReplaceAllStringFunc(string(src), func(m string) string {
		sub := block.FindStringSubmatch(m)
		as := map[string]string{}
		for _, a := range attr.FindAllStringSubmatch(sub[2], -1) {
			as[a[1]] = strings.Trim(a[2], `"`)
		}
		b, err := os.ReadFile(filepath.Join(dir, "data", as["scenario"]+".json"))
		var c Capture
		if err == nil {
			err = json.Unmarshal(b, &c)
		}
		var body string
		if err == nil {
			body, err = fill(sub[1], as, c, "", as["scenario"])
		}
		if err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("%s: guide:%s%s: %w", path, sub[1], sub[2], err)
			}
			return m
		}
		return "<!-- guide:" + sub[1] + sub[2] + " -->\n" + body + "<!-- /guide -->"
	})
	if firstErr != nil {
		return firstErr
	}
	if out == string(src) {
		return nil
	}
	if check {
		*stale = append(*stale, path)
		return nil
	}
	fmt.Println("rendered", path)
	return os.WriteFile(path, []byte(out), 0o644)
}

// rulesFile is the rules file a scenario's guide quotes.
func rulesFile(scenario string) string {
	switch scenario {
	case "plant":
		return "reference/journey-rules.yaml"
	case "aws", "azure":
		return filepath.Join("reference", scenario, "cloud-rules.yaml")
	}
	return filepath.Join("reference", scenario, "rules.yaml")
}

func render(src string, c Capture, rules, scenario string) (string, error) {
	var firstErr error
	out := block.ReplaceAllStringFunc(src, func(m string) string {
		sub := block.FindStringSubmatch(m)
		kind, as := sub[1], map[string]string{}
		for _, a := range attr.FindAllStringSubmatch(sub[2], -1) {
			as[a[1]] = strings.Trim(a[2], `"`)
		}
		body, err := fill(kind, as, c, rules, scenario)
		if err != nil && firstErr == nil {
			firstErr = fmt.Errorf("guide:%s%s: %w", kind, sub[2], err)
		}
		return "<!-- guide:" + kind + sub[2] + " -->\n" + body + "<!-- /guide -->"
	})
	return out, firstErr
}

func (c Capture) hop(name string) (Hop, bool) {
	for _, h := range c.Journey.Hops {
		if h.Hop == name {
			return h, true
		}
	}
	return Hop{}, false
}

func fill(kind string, as map[string]string, c Capture, rules, scenario string) (string, error) {
	var b strings.Builder
	switch kind {
	case "payload":
		h, ok := c.hop(as["hop"])
		if !ok || len(h.Payload) == 0 {
			return "", fmt.Errorf("no payload captured at %s", as["hop"])
		}
		var pretty bytes.Buffer
		if err := json.Indent(&pretty, h.Payload, "", "  "); err != nil {
			return "", err
		}
		b.WriteString("```json\n" + pretty.String() + "\n```\n")
	case "rule":
		lines, err := ruleLines(rules, as["hop"])
		if err != nil {
			return "", err
		}
		b.WriteString("```yaml\n" + lines + "```\n")
	case "journey-id":
		j := c.Journey
		if j.Seq > 0 {
			fmt.Fprintf(&b, "| Field | Value |\n| --- | --- |\n| project (tenant) | `%s` |\n| device | `%s` |\n| sequence number | `%d` |\n| **journey ID** | **`%s`** |\n", c.Tenant, j.Device, j.Seq, j.ID)
			break
		}
		timeRow := "time, rounded down to `" + c.Precision + "`"
		if c.Precision == "0s" || c.Precision == "" {
			timeRow = "time, as the device gave it"
		}
		fmt.Fprintf(&b, "| Field | Value |\n| --- | --- |\n| project (tenant) | `%s` |\n| device | `%s` |\n| message type | `%s` |\n| %s | `%s` |\n| **journey ID** | **`%s`** |\n",
			c.Tenant, j.Device, j.MessageType, timeRow, j.Time, j.ID)
	case "hops":
		b.WriteString("| # | Hop | Seen by | Op | After the first hop |\n| --- | --- | --- | --- | --- |\n")
		t0 := c.Journey.Hops[0].At
		for _, h := range c.Journey.Hops {
			if h.At.Before(t0) {
				t0 = h.At
			}
		}
		for i, h := range c.Journey.Hops {
			label := h.Label
			if label == "" {
				label = h.Hop
			}
			by := "tap"
			switch {
			case strings.HasPrefix(h.Hop, "hook:"):
				by = "hook in " + h.Via
			case strings.HasPrefix(h.Hop, "device:"):
				by = "the device's own mark"
			case strings.HasPrefix(h.Hop, "span:"):
				by = "the service's own trace span"
			}
			fmt.Fprintf(&b, "| %d | %s (`%s`) | %s | %s | %s |\n", i+1, label, h.Hop, by, h.Op, ms(h.At.Sub(t0)))
		}
	case "verdict":
		for _, v := range c.Verdicts {
			if v.Device == as["device"] {
				b.WriteString("> " + v.Sentence + "\n")
				return b.String(), nil
			}
		}
		return "", fmt.Errorf("no verdict captured for %s", as["device"])
	case "sentence":
		for _, v := range c.Verdicts {
			if v.Device == as["device"] {
				b.WriteString("```\n" + v.Sentence + "\n```\n")
				return b.String(), nil
			}
		}
		return "", fmt.Errorf("no verdict captured for %s", as["device"])
	case "finding":
		for _, v := range c.Verdicts {
			if v.Device != as["device"] || len(v.Findings) == 0 {
				continue
			}
			f := v.Findings[0]
			e := f.Example
			in := strings.Fields(e.Expr)
			fmt.Fprintf(&b, "> The %s turned `%s` %v into `%s` %v (reading %d); the confirmed mapping `%s = %s` expects %v. %d of %d watched readings broke it.\n",
				f.Via, in[0], e.In, e.Field, e.Got, f.Seq, e.Field, e.Expr, e.Want, f.Broken, f.Checked)
			return b.String(), nil
		}
		return "", fmt.Errorf("no mapping finding captured for %s", as["device"])
	case "invalid":
		for _, v := range c.Verdicts {
			if v.Device != as["device"] || len(v.Invalid) == 0 {
				continue
			}
			for i, x := range v.Invalid {
				if i > 0 {
					b.WriteString(">\n")
				}
				fmt.Fprintf(&b, "> At `%s`, %d readings broke the declared schema: %s.\n", x.Hop, x.Count, x.Reason)
			}
			return b.String(), nil
		}
		return "", fmt.Errorf("no schema break captured for %s", as["device"])
	case "aggregate":
		if len(c.Aggregates) == 0 {
			return "", errors.New("no aggregate captured")
		}
		a := c.Aggregates[0]
		fmt.Fprintf(&b, "| Field | Value |\n| --- | --- |\n| made at | `%s` (`%s`) |\n| key | `%s` |\n| window | %s to %s |\n| built from | %d readings of %d devices, read at `%s` |\n",
			a.Hop, a.Op, a.Key, a.Start.UTC().Format("15:04:05"), a.End.UTC().Format("15:04:05 UTC"), a.Inputs, a.Devices, a.InputHop)
		if a.Output != "" {
			fmt.Fprintf(&b, "| output | `%s` |\n", strings.ReplaceAll(a.Output, "|", "\\|"))
		}
	case "verdicts":
		b.WriteString("| Device | State | What Hopwake says |\n| --- | --- | --- |\n")
		for _, v := range c.Verdicts[1:] {
			if v.State == "ok" || v.Group != "" {
				continue // captured for its findings, or told with its group below
			}
			fmt.Fprintf(&b, "| `%s` | %s | %s |\n", v.Device, v.State, strings.ReplaceAll(v.Sentence, "|", "\\|"))
		}
		for _, g := range c.Groups {
			fmt.Fprintf(&b, "| %s `%s`, %d of its %d devices | %s | %s |\n", g.Name, g.Value, g.Event.Affected, g.Devices, g.Event.State, strings.ReplaceAll(g.Event.Sentence, "|", "\\|"))
		}
	case "mapping":
		for _, m := range c.Mappings {
			if m.From != as["from"] || m.To != as["to"] {
				continue
			}
			devices := fmt.Sprintf("%d watched devices", m.Devices)
			if m.Devices == 1 {
				devices = "1 watched device"
			}
			fmt.Fprintf(&b, "From %d paired readings of %s:\n\n| Field at `%s` | Proposed from `%s` | Kind |\n| --- | --- | --- |\n", m.Pairs, devices, m.To, m.From)
			for _, r := range m.Relations {
				fmt.Fprintf(&b, "| `%s` | `%s` | %s |\n", r.Out, r.Expr, r.Kind)
			}
			if len(m.Dropped) > 0 {
				fmt.Fprintf(&b, "\nNot passed on: %s.\n", codes(m.Dropped))
			}
			if len(m.New) > 0 {
				fmt.Fprintf(&b, "\nAdded at this hop: %s.\n", codes(m.New))
			}
			return b.String(), nil
		}
		return "", fmt.Errorf("no mapping captured from %s to %s", as["from"], as["to"])
	case "alerts":
		if len(c.Alerts) == 0 {
			return "", errors.New("no alerts captured")
		}
		b.WriteString("| Event | Devices | Where readings stop | Reason |\n| --- | --- | --- | --- |\n")
		for _, a := range c.Alerts {
			where := a.Service
			if where == "" {
				where = a.State
			}
			who := codes(a.Devices)
			if a.Group != "" {
				name, value, _ := strings.Cut(a.Group, ":")
				who = fmt.Sprintf("%s %s: %d of its %d devices", name, value, len(a.Devices), a.GroupSize)
			}
			fmt.Fprintf(&b, "| %s | %s | %s | %s |\n", a.Event, who, where, strings.ReplaceAll(a.Reason, "|", "\\|"))
		}
	case "screenshot":
		name := as["name"]
		light := fmt.Sprintf("img/%s-%s-light.png", scenario, name)
		dark := fmt.Sprintf("img/%s-%s-dark.png", scenario, name)
		fmt.Fprintf(&b, "<picture>\n  <source media=\"(prefers-color-scheme: dark)\" srcset=\"%s\">\n  <img alt=\"%s\" src=\"%s\" width=\"900\">\n</picture>\n", dark, as["alt"], light)
	case "captured":
		where := ""
		if c.Note != "" {
			where = ", " + c.Note
		}
		fmt.Fprintf(&b, "*Values captured from a run on %s%s (`go run ./cmd/guidedoc capture`).*\n", c.CapturedAt.Format("2 January 2006"), where)
	default:
		return "", fmt.Errorf("unknown block kind %q", kind)
	}
	return b.String(), nil
}

// codes lists names as code, the first eight and how many more.
func codes(xs []string) string {
	var q []string
	for i, x := range xs {
		if i == 8 {
			q = append(q, fmt.Sprintf("and %d more", len(xs)-8))
			break
		}
		q = append(q, "`"+x+"`")
	}
	return strings.Join(q, ", ")
}

func ms(d time.Duration) string {
	if d <= 0 {
		return "0 ms"
	}
	return fmt.Sprintf("%d ms", d.Milliseconds())
}

// ruleLines returns the rules file's source entry for a hop, as written.
func ruleLines(rules, hop string) (string, error) {
	_, match, ok := strings.Cut(hop, ":")
	if !ok {
		return "", fmt.Errorf("bad hop %q", hop)
	}
	lines := strings.Split(rules, "\n")
	in := false
	var cur []string
	flush := func() (string, bool) {
		e := strings.Join(cur, "\n")
		re := regexp.MustCompile(`(?m)match: ` + regexp.QuoteMeta(match) + `[ \t]*([,}]|$)`)
		if re.MatchString(e) {
			return e + "\n", true
		}
		return "", false
	}
	for _, l := range lines {
		if strings.HasPrefix(l, "sources:") {
			in = true
			continue
		}
		if !in {
			continue
		}
		if l != "" && !strings.HasPrefix(l, " ") && !strings.HasPrefix(l, "#") {
			break // the next top-level key
		}
		if strings.HasPrefix(l, "  - ") {
			if s, ok := flush(); ok {
				return s, nil
			}
			cur = []string{l}
			continue
		}
		if len(cur) > 0 && strings.TrimSpace(l) != "" && !strings.HasPrefix(strings.TrimSpace(l), "#") {
			cur = append(cur, l)
		}
	}
	if s, ok := flush(); ok {
		return s, nil
	}
	return "", fmt.Errorf("no source with match %s in the rules file", match)
}
