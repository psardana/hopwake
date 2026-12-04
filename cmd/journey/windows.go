package main

import (
	"context"
	"net/http"
	"sort"
	"strconv"
	"time"
)

// A device counts as missing from a window when it fed one of the key's
// windows in the lookback before it, but not this one.
const lookback = 30 * time.Minute

type windowRecord struct {
	Hop         string    `json:"hop"`
	Op          string    `json:"op"`
	Key         string    `json:"key"`
	Start       time.Time `json:"start"`
	End         time.Time `json:"end"`
	At          time.Time `json:"at"`
	InputHop    string    `json:"input_hop"`
	Inputs      uint32    `json:"inputs"`
	DeviceCount uint32    `json:"device_count"`
	Devices     []string  `json:"devices,omitempty"`
	Digest      string    `json:"device_digest,omitempty"`
	Output      string    `json:"output,omitempty"`
	Missing     []string  `json:"missing"` // devices that fed earlier windows of the key but not this one
	Made        uint64    `json:"made"`    // how many times the job made this window; more than once when late readings changed it
	// Expected is how many readings the window should hold, from its one
	// device's kind: the window over the channel's period. Zero when unknown.
	Expected int `json:"expected,omitempty"`
	// First marks the key's first window at its hop: its device or the job
	// began partway through it, so it is not judged short.
	First bool `json:"first,omitempty"`
	// Short: built from less than 90% of the readings its device should have
	// sent (ADR 0029).
	Short bool `json:"short,omitempty"`
}

// shortShare is the share of expected readings below which a window is short.
const shortShare = 0.9

// windowRecords reads the window records from `from` on, oldest first,
// optionally for one key, and works out which devices each one is missing.
func (s *server) windowRecords(ctx context.Context, key string, from time.Time) ([]windowRecord, error) {
	// A window made again (late readings changed it) counts as its newest
	// version.
	q := `SELECT hop, argMax(op, ts), group_key, window_start, argMax(window_end, ts), max(ts), argMax(input_hop, ts),
		argMax(inputs, ts), argMax(device_count, ts), argMax(devices, ts), argMax(device_digest, ts), argMax(output, ts), count()
		FROM window_records WHERE tenant = ? AND window_end >= ?`
	args := []any{s.rules.Tenant, from.Add(-lookback)}
	if key != "" {
		q += ` AND group_key = ?`
		args = append(args, key)
	}
	q += ` GROUP BY group_key, window_start, hop ORDER BY group_key, window_start`
	rows, err := s.db.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var all []windowRecord
	for rows.Next() {
		var w windowRecord
		if err := rows.Scan(&w.Hop, &w.Op, &w.Key, &w.Start, &w.End, &w.At, &w.InputHop, &w.Inputs, &w.DeviceCount, &w.Devices, &w.Digest, &w.Output, &w.Made); err != nil {
			return nil, err
		}
		all = append(all, w)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	// A job that knows devices by another name lists them as aliases
	// ("systemId:100046"); Hopwake knows the device behind each.
	pairs, err := s.aliasPairs(ctx)
	if err != nil {
		return nil, err
	}
	firsts, err := s.firstWindows(ctx, key)
	if err != nil {
		return nil, err
	}
	for i := range all {
		w := &all[i]
		for j, d := range w.Devices {
			if dev, ok := pairs[d]; ok {
				w.Devices[j] = dev
			}
		}
		if len(w.Devices) == 1 {
			w.Expected = s.expectedReadings(w.Devices[0], w.InputHop, w.End.Sub(w.Start))
		}
		w.First = w.Start.Equal(firsts[w.Hop+" "+w.Key])
		w.Short = !w.First && w.Expected > 0 && float64(w.Inputs) < shortShare*float64(w.Expected)
	}
	return markMissing(all, from), nil
}

// firstWindows gives each key's first window start at each hop, over all the
// records kept ("hop key" -> start).
func (s *server) firstWindows(ctx context.Context, key string) (map[string]time.Time, error) {
	q := `SELECT hop, group_key, min(window_start) FROM window_records WHERE tenant = ?`
	args := []any{s.rules.Tenant}
	if key != "" {
		q += ` AND group_key = ?`
		args = append(args, key)
	}
	rows, err := s.db.Query(ctx, q+` GROUP BY hop, group_key`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]time.Time{}
	for rows.Next() {
		var h, k string
		var t time.Time
		if err := rows.Scan(&h, &k, &t); err != nil {
			return nil, err
		}
		out[h+" "+k] = t
	}
	return out, rows.Err()
}

// aliasPairs maps "kind:value" to the device that has used that alias last.
func (s *server) aliasPairs(ctx context.Context) (map[string]string, error) {
	rows, err := s.db.Query(ctx, `SELECT alias, argMax(device, ts) FROM hop_events WHERE tenant = ? AND alias != '' GROUP BY alias`, s.rules.Tenant)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var a, d string
		if err := rows.Scan(&a, &d); err != nil {
			return nil, err
		}
		out[a] = d
	}
	return out, rows.Err()
}

// expectedReadings is how many readings a window of a device should hold at
// a hop: the window over the period of the device's channel through that
// hop. Zero when the device's kind gives no period there.
func (s *server) expectedReadings(device, inputHop string, window time.Duration) int {
	kind := s.rules.KindOf(device)
	for _, rt := range s.rules.AllRoutes() {
		ch, ok := kind.Channels[rt.Name]
		if !ok || ch.Every <= 0 {
			continue
		}
		for _, h := range rt.Hops() {
			if h == inputHop {
				return int(window / ch.Every)
			}
		}
	}
	return 0
}

// absentKey is a key whose job stopped making windows while it went on
// making them for other keys: its readings stopped arriving where it reads
// them.
type absentKey struct {
	Key     string    `json:"key"`
	Device  string    `json:"device,omitempty"`
	LastEnd time.Time `json:"last_end"`
}

// absentKeys finds keys of single-device windows whose newest window is at
// least two windows older than the newest of any key at the same hop.
func absentKeys(list []windowRecord) []absentKey {
	newest := map[string]time.Time{}
	last := map[string]windowRecord{}
	for _, w := range list {
		if w.Start.After(newest[w.Hop]) {
			newest[w.Hop] = w.Start
		}
		if len(w.Devices) == 1 && w.Start.After(last[w.Hop+" "+w.Key].Start) {
			last[w.Hop+" "+w.Key] = w
		}
	}
	out := []absentKey{}
	for _, w := range last {
		if newest[w.Hop].Sub(w.Start) >= 2*w.End.Sub(w.Start) {
			out = append(out, absentKey{Key: w.Key, Device: w.Devices[0], LastEnd: w.End})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}

// markMissing works out, for records in key and time order, which devices
// each one is missing: devices that fed the key's windows in the lookback
// before it but not this one. It returns the records that end at or after
// from. Records with only a digest of their devices get no missing list.
func markMissing(all []windowRecord, from time.Time) []windowRecord {
	out := []windowRecord{}
	for i := range all {
		w := &all[i]
		w.Missing = []string{}
		if w.Digest == "" {
			had := map[string]bool{}
			for _, d := range w.Devices {
				had[d] = true
			}
			before := map[string]bool{}
			for j := i - 1; j >= 0 && all[j].Key == w.Key && !all[j].Start.Before(w.Start.Add(-lookback)); j-- {
				for _, d := range all[j].Devices {
					before[d] = true
				}
			}
			for d := range before {
				if !had[d] {
					w.Missing = append(w.Missing, d)
				}
			}
			sort.Strings(w.Missing)
		}
		if !w.End.Before(from) {
			out = append(out, *w)
		}
	}
	return out
}

// windows lists recent aggregated outputs, newest first, with the devices
// each one is missing.
func (s *server) windows(w http.ResponseWriter, r *http.Request) {
	window := 15 * time.Minute
	if q := r.URL.Query().Get("window"); q != "" {
		if d, err := time.ParseDuration(q); err == nil && d > 0 && d <= s.maxWindow {
			window = d
		}
	}
	list, err := s.windowRecords(r.Context(), r.URL.Query().Get("key"), time.Now().Add(-window))
	if err != nil {
		httpError(w, err)
		return
	}
	absent := absentKeys(list)
	sort.SliceStable(list, func(i, j int) bool { return list[i].Start.After(list[j].Start) })
	if len(list) > 200 {
		list = list[:200]
	}
	writeJSON(w, map[string]any{"windows": list, "absent": absent})
}

// windowDetail resolves one output's inputs: the hop events at its input
// hop, inside its window, from the devices it lists.
func (s *server) windowDetail(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	startMs, err := strconv.ParseInt(r.PathValue("start"), 10, 64)
	if err != nil || key == "" {
		http.Error(w, "want /api/windows/{key}/{start in unix ms}", http.StatusBadRequest)
		return
	}
	start := time.UnixMilli(startMs)
	list, err := s.windowRecords(r.Context(), key, start)
	if err != nil {
		httpError(w, err)
		return
	}
	var rec *windowRecord
	for i := range list {
		if list[i].Start.Equal(start) {
			rec = &list[i]
			break
		}
	}
	if rec == nil {
		http.Error(w, "no such window", http.StatusNotFound)
		return
	}
	type input struct {
		Device   string `json:"device"`
		Readings uint64 `json:"readings"` // seen by Hopwake at the input hop in the window
	}
	inputs := []input{}
	var seen uint64
	if len(rec.Devices) > 0 {
		rows, err := s.db.Query(r.Context(), `
			SELECT device, count() FROM hop_events
			WHERE tenant = ? AND hop = ? AND device IN ? AND ts >= ? AND ts < ?
			GROUP BY device ORDER BY device`, s.rules.Tenant, rec.InputHop, rec.Devices, rec.Start, rec.End)
		if err != nil {
			httpError(w, err)
			return
		}
		for rows.Next() {
			var x input
			if err := rows.Scan(&x.Device, &x.Readings); err != nil {
				httpError(w, err)
				return
			}
			seen += x.Readings
			inputs = append(inputs, x)
		}
	}
	// Where each missing device's readings got to in the window.
	type absent struct {
		Device   string    `json:"device"`
		Furthest string    `json:"furthest,omitempty"` // the furthest route hop that saw it in the window
		LastSeen time.Time `json:"last_seen,omitempty"`
	}
	missing := []absent{}
	if len(rec.Missing) > 0 {
		rows, err := s.db.Query(r.Context(), `
			SELECT device, groupUniqArray(hop), max(ts) FROM hop_events
			WHERE tenant = ? AND device IN ? AND ts >= ? AND ts < ?
			GROUP BY device`, s.rules.Tenant, rec.Missing, rec.Start, rec.End)
		if err != nil {
			httpError(w, err)
			return
		}
		got := map[string]absent{}
		hops := s.rules.Hops()
		for rows.Next() {
			var a absent
			var seenAt []string
			if err := rows.Scan(&a.Device, &seenAt, &a.LastSeen); err != nil {
				httpError(w, err)
				return
			}
			for i := len(hops) - 1; i >= 0 && a.Furthest == ""; i-- {
				for _, h := range seenAt {
					if h == hops[i] {
						a.Furthest = h
					}
				}
			}
			got[a.Device] = a
		}
		for _, d := range rec.Missing {
			a, ok := got[d]
			if !ok {
				a = absent{Device: d}
			}
			missing = append(missing, a)
		}
	}
	writeJSON(w, map[string]any{"window": rec, "inputs": inputs, "seen": seen, "missing": missing})
}

// deviceWindows lists the outputs a device fed in the window, and those of
// its keys that it is missing from.
func (s *server) deviceWindows(ctx context.Context, device string, from time.Time) (fed, missed []windowRecord, err error) {
	list, err := s.windowRecords(ctx, "", from)
	if err != nil {
		return nil, nil, err
	}
	fed, missed = []windowRecord{}, []windowRecord{}
	for _, w := range list {
		for _, d := range w.Devices {
			if d == device {
				fed = append(fed, w)
			}
		}
		for _, d := range w.Missing {
			if d == device {
				missed = append(missed, w)
			}
		}
	}
	newest := func(l []windowRecord) {
		sort.SliceStable(l, func(i, j int) bool { return l[i].Start.After(l[j].Start) })
	}
	newest(fed)
	newest(missed)
	if len(fed) > 10 {
		fed = fed[:10]
	}
	// Strip long lists from what goes to the device page.
	for _, l := range [][]windowRecord{fed, missed} {
		for i := range l {
			l[i].Devices = nil
		}
	}
	return fed, missed, nil
}
