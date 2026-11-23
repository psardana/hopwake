package main

import (
	"context"
	"sync"
	"time"
)

// fleetCacheSpan is the longest window whose sightings the fleet keeps
// between rounds: the alerter's, and the fleet page's default. A longer
// window is read afresh each time.
const fleetCacheSpan = alertWindow

// sight is one device's latest sighting at one hop, for one message type.
type sight struct {
	at  int64 // Unix nanoseconds
	hop uint16
	typ uint16
}

// intern numbers strings, so millions of devices share one copy of each hop,
// message type and group name.
type intern struct {
	names []string
	idx   map[string]int
}

func (in *intern) id(s string) int {
	if i, ok := in.idx[s]; ok {
		return i
	}
	if in.idx == nil {
		in.idx = map[string]int{}
	}
	in.idx[s] = len(in.names)
	in.names = append(in.names, s)
	return len(in.names) - 1
}

// sightings is the fleet's last sightings in compact form: for each device,
// the latest time each hop saw each message type, and the group it was last
// seen in per group name. Over millions of devices it costs tens of bytes a
// device, where maps of maps cost hundreds; and it is kept between rounds,
// so a round reads only what arrived since the last.
type sightings struct {
	mark   time.Time // ClickHouse's clock when the last read began
	names  []string  // device index → device
	index  map[string]int32
	by     [][]sight          // device index → its sightings
	groups map[string][]int32 // group name → device index → value index + 1; 0 for none
	hops   intern
	types  intern
	values intern
}

func newSightings() *sightings {
	return &sightings{index: map[string]int32{}, groups: map[string][]int32{}}
}

// dev is a device's index, numbering it if new.
func (sg *sightings) dev(device string) int32 {
	if i, ok := sg.index[device]; ok {
		return i
	}
	i := int32(len(sg.names))
	sg.index[device] = i
	sg.names = append(sg.names, device)
	sg.by = append(sg.by, nil)
	return i
}

// add keeps the later of a sighting and the one already known.
func (sg *sightings) add(d int32, hop, msgType string, at time.Time) {
	h, t, ns := uint16(sg.hops.id(hop)), uint16(sg.types.id(msgType)), at.UnixNano()
	for i := range sg.by[d] {
		if x := &sg.by[d][i]; x.hop == h && x.typ == t {
			if ns > x.at {
				x.at = ns
			}
			return
		}
	}
	sg.by[d] = append(sg.by[d], sight{at: ns, hop: h, typ: t})
}

// setGroup records the group a device was last seen in.
func (sg *sightings) setGroup(name string, d int32, value string) {
	g := sg.groups[name]
	for int(d) >= len(g) {
		g = append(g, 0)
	}
	g[d] = int32(sg.values.id(value)) + 1
	sg.groups[name] = g
}

// groupOf is the group a device was last seen in, by the device's index.
func (sg *sightings) groupOf(name string, d int32) string {
	if g := sg.groups[name]; int(d) < len(g) && g[d] > 0 {
		return sg.values.names[g[d]-1]
	}
	return ""
}

// groupOfDevice is groupOf by the device's name.
func (sg *sightings) groupOfDevice(name, device string) string {
	if d, ok := sg.index[device]; ok {
		return sg.groupOf(name, d)
	}
	return ""
}

// groupOf is the group a device belongs to: the fleet file's, else the one
// it was last seen in.
func (s *server) groupOf(sg *sightings, name, device string) string {
	if v := s.fleetGroups[name][device]; v != "" {
		return v
	}
	return sg.groupOfDevice(name, device)
}

// prune forgets sightings from before a time; a device with none left keeps
// its number and its groups.
func (sg *sightings) prune(before time.Time) {
	cut := before.UnixNano()
	for d, ss := range sg.by {
		kept := ss[:0]
		for _, x := range ss {
			if x.at >= cut {
				kept = append(kept, x)
			}
		}
		if len(kept) == 0 {
			kept = nil
		}
		sg.by[d] = kept
	}
}

// read adds the sightings ClickHouse inserted since a time (all, for the
// zero time) and that are no older than from, and the groups devices were
// seen in. Hop events, which may be sampled, and counters, which cover all
// traffic but arrive every few seconds. Readings of ignored message types
// (Sparkplug births and deaths, for one) make no sighting.
func (s *server) readSightings(ctx context.Context, sg *sightings, from, since time.Time) error {
	if since.IsZero() {
		since = time.Unix(0, 0)
	}
	var mark time.Time
	if err := s.db.QueryRow(ctx, `SELECT now64(3)`).Scan(&mark); err != nil {
		return err
	}
	// The groups devices were seen in are read at the same time, and kept
	// until the sightings are in.
	type groupRow struct{ device, name, value string }
	type groupsResult struct {
		rows []groupRow
		err  error
	}
	groupsDone := make(chan groupsResult, 1)
	go func() {
		var res groupsResult
		defer func() { groupsDone <- res }()
		if len(s.rules.Groups) == 0 {
			return
		}
		grows, err := s.db.Query(ctx, `
			SELECT device, name, argMax(value, last) FROM device_groups
			WHERE tenant = ? AND inserted >= ? GROUP BY device, name`, s.rules.Tenant, since)
		if err != nil {
			res.err = err
			return
		}
		defer grows.Close()
		for grows.Next() {
			var g groupRow
			if res.err = grows.Scan(&g.device, &g.name, &g.value); res.err != nil {
				return
			}
			res.rows = append(res.rows, g)
		}
		res.err = grows.Err()
	}()
	rows, err := s.db.Query(ctx, `
		SELECT device, hop, message_type, max(t) FROM (
			SELECT device, hop, message_type, max(last) AS t FROM hop_last_seen
			WHERE tenant = ? AND day >= toDate(?) AND inserted >= ?
			GROUP BY device, hop, message_type
			HAVING t >= ?
			UNION ALL
			SELECT device, hop, ? AS message_type, toDateTime64(max(last_seen), 9) AS t FROM device_counters
			WHERE tenant = ? AND bucket >= toStartOfFiveMinutes(?) AND last_seen >= ? AND inserted >= ?
			GROUP BY device, hop)
		GROUP BY device, hop, message_type`,
		s.rules.Tenant, from, since, from, counterType, s.rules.Tenant, from, from, since)
	if err != nil {
		<-groupsDone
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var device, hopName, msgType string
		var at time.Time
		if err := rows.Scan(&device, &hopName, &msgType, &at); err != nil {
			return err
		}
		if msgType != "" && msgType != counterType && s.rules.Ignored(msgType) {
			continue
		}
		sg.add(sg.dev(device), hopName, msgType, at)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	groups := <-groupsDone
	if groups.err != nil {
		return groups.err
	}
	for _, g := range groups.rows {
		sg.setGroup(g.name, sg.dev(g.device), g.value)
	}
	// Five seconds of overlap: a row whose insert began before the clock was
	// read and ended after it is read again, never missed.
	sg.mark = mark.Add(-5 * time.Second)
	return nil
}

// fleetCache keeps the fleet's sightings between rounds. One round at a
// time uses it, so the alerter and the fleet page never hold two copies.
type fleetCache struct {
	mu sync.Mutex
	sg *sightings
}

// sightingsFor gives the sightings to judge a window by, and a function to
// call when done with them. A window up to fleetCacheSpan is judged from the
// kept sightings, brought up to date with what was inserted since the last
// round; a longer one is read afresh.
func (s *server) sightingsFor(ctx context.Context, window time.Duration, now time.Time) (*sightings, func(), error) {
	if window > fleetCacheSpan {
		sg := newSightings()
		return sg, func() {}, s.readSightings(ctx, sg, now.Add(-window), time.Time{})
	}
	c := &s.sights
	c.mu.Lock()
	from := now.Add(-fleetCacheSpan)
	if c.sg == nil {
		sg := newSightings()
		if err := s.readSightings(ctx, sg, from, time.Time{}); err != nil {
			c.mu.Unlock()
			return nil, nil, err
		}
		c.sg = sg
	} else {
		if err := s.readSightings(ctx, c.sg, from, c.sg.mark); err != nil {
			c.mu.Unlock()
			return nil, nil, err
		}
		c.sg.prune(from)
	}
	return c.sg, c.mu.Unlock, nil
}
