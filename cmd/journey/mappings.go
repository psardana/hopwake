package main

import (
	"context"
	"net/http"
	"sort"
	"time"

	"github.com/psardana/hopwake/internal/journey"
	"github.com/psardana/hopwake/internal/mapping"
)

// Mapping proposals need enough paired readings, nearly all agreeing, and a
// conversion (a scale or an offset) needs readings of more than one device.
const (
	minPairs          = 20
	agreeShare        = 0.95
	minConvertDevices = 2
)

type pairPoint struct {
	Device string
	Seq    uint64
	At     time.Time
	mapping.Pair
}

// pairs returns readings captured at both hops of an edge (watched devices
// only), newest first. device may be empty for all devices; types, when set,
// keeps only readings of those message types (one channel's), and those
// with no type.
func (s *server) pairs(ctx context.Context, inHop, outHop, device string, types []string, from time.Time, limit int) ([]pairPoint, error) {
	q := `SELECT a.device, a.seq, b.ts, a.payload, b.payload
		FROM payload_samples AS a
		INNER JOIN payload_samples AS b ON a.journey_id = b.journey_id AND a.device = b.device
		WHERE a.tenant = ? AND a.hop = ? AND b.hop = ? AND a.ts >= ? AND b.ts >= ?
			AND abs(dateDiff('second', a.ts, b.ts)) < ?`
	args := []any{s.rules.Tenant, inHop, outHop, from, from, int64(s.span.Seconds())}
	if device != "" {
		q += ` AND a.device = ?`
		args = append(args, device)
	}
	if len(types) > 0 {
		// A route's types are prefixes, as in TypedRoute.Covers. A reading
		// whose source names no type follows every typed route.
		q += ` AND (a.message_type = ''`
		for _, t := range types {
			q += ` OR a.message_type = ? OR startsWith(a.message_type, ?)`
			args = append(args, t, t+".")
		}
		q += `)`
	}
	q += ` ORDER BY b.ts DESC LIMIT ?`
	args = append(args, limit)
	rows, err := s.db.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []pairPoint
	for rows.Next() {
		var p pairPoint
		var in, outPayload string
		if err := rows.Scan(&p.Device, &p.Seq, &p.At, &in, &outPayload); err != nil {
			return nil, err
		}
		a, err1 := mapping.Flatten([]byte(in))
		b, err2 := mapping.Flatten([]byte(outPayload))
		if err1 != nil || err2 != nil {
			continue
		}
		p.In, p.Out, p.Label = a, b, p.Device
		out = append(out, p)
	}
	return out, rows.Err()
}

type proposedRelation struct {
	mapping.Relation
	Confirmed string `json:"confirmed,omitempty"` // the confirmed expression, if any
	Status    string `json:"status"`              // confirmed, differs or new
}

type edgeMapping struct {
	Route     string             `json:"route"` // the channel this edge belongs to
	From      string             `json:"from"`
	To        string             `json:"to"`
	Via       string             `json:"via,omitempty"`
	Pairs     int                `json:"pairs"`
	Devices   int                `json:"devices"`
	Relations []proposedRelation `json:"relations"`
	Unseen    map[string]string  `json:"unseen,omitempty"` // confirmed fields no proposal supports
	Dropped   []string           `json:"dropped"`
	New       []string           `json:"new"`
	YAML      string             `json:"yaml"`
	// Held lists conversions (scales, offsets) not proposed because the
	// pairs come from one device: counters that grow in step fit each other
	// for one device by chance. Watch another device to see them.
	Held []string `json:"held,omitempty"`
}

// mappings proposes, per channel and edge, how the service maps fields, from
// the readings of watched devices in the last 24 hours, next to what is
// confirmed. Each channel is paired only on its own message types, since
// channels sharing a hop carry different fields.
func (s *server) mappings(w http.ResponseWriter, r *http.Request) {
	from := time.Now().Add(-24 * time.Hour)
	out := []edgeMapping{}
	routes := []map[string]any{}
	for _, rt := range s.rules.AllRoutes() {
		hops, via := rt.Hops(), viaOf(rt)
		routes = append(routes, map[string]any{"name": rt.Name, "types": rt.Types, "hops": hops})
		for i := 0; i+1 < len(hops); i++ {
			e, err := s.edge(r.Context(), rt, hops[i], hops[i+1], via[hops[i+1]], from)
			if err != nil {
				httpError(w, err)
				return
			}
			out = append(out, e)
		}
	}
	writeJSON(w, map[string]any{"min_pairs": minPairs, "routes": routes, "edges": out})
}

func (s *server) edge(ctx context.Context, rt journey.TypedRoute, in, to, via string, from time.Time) (edgeMapping, error) {
	ps, err := s.pairs(ctx, in, to, "", rt.Types, from, 2000)
	if err != nil {
		return edgeMapping{}, err
	}
	raw := make([]mapping.Pair, len(ps))
	devices := map[string]bool{}
	for k, p := range ps {
		raw[k] = p.Pair
		devices[p.Device] = true
	}
	prop := mapping.Propose(raw, minPairs, agreeShare)
	var held []string
	if len(devices) < minConvertDevices {
		kept := prop.Relations[:0]
		for _, rel := range prop.Relations {
			if rel.Kind != "equal" {
				held = append(held, rel.Out)
				continue
			}
			kept = append(kept, rel)
		}
		prop.Relations = kept
	}
	confirmed := rt.Mapping(to)
	e := edgeMapping{Route: rt.Name, From: in, To: to, Via: via, Pairs: prop.Pairs, Devices: len(devices),
		Dropped: prop.Dropped, New: prop.New, YAML: mapping.YAML(prop.Relations), Relations: []proposedRelation{}, Held: held}
	seen := map[string]bool{}
	for _, rel := range prop.Relations {
		pr := proposedRelation{Relation: rel, Status: "new"}
		if c, ok := confirmed[rel.Out]; ok {
			pr.Confirmed = c.String()
			pr.Status = "differs"
			if c.String() == rel.Expr {
				pr.Status = "confirmed"
			}
		}
		seen[rel.Out] = true
		e.Relations = append(e.Relations, pr)
	}
	for f, c := range confirmed {
		if !seen[f] {
			if e.Unseen == nil {
				e.Unseen = map[string]string{}
			}
			e.Unseen[f] = c.String()
		}
	}
	return e, nil
}

// finding is a confirmed mapping that a device's readings broke.
type finding struct {
	Route   string           `json:"route,omitempty"`
	Via     string           `json:"via,omitempty"`
	From    string           `json:"from"`
	To      string           `json:"to"`
	Checked int              `json:"checked"` // paired readings checked
	Broken  int              `json:"broken"`  // of those, how many broke the mapping
	First   time.Time        `json:"first"`
	Last    time.Time        `json:"last"`
	Example mapping.Mismatch `json:"example"` // from the newest broken reading
	Seq     uint64           `json:"seq"`
}

// findings checks a device's watched readings against confirmed mappings.
func (s *server) findings(ctx context.Context, device string, from time.Time) ([]finding, error) {
	out := []finding{}
	for _, rt := range s.rules.AllRoutes() {
		hops := rt.Hops()
		for i := 0; i+1 < len(hops); i++ {
			m := rt.Mapping(hops[i+1])
			if len(m) == 0 {
				continue
			}
			ps, err := s.pairs(ctx, hops[i], hops[i+1], device, rt.Types, from, 500)
			if err != nil {
				return nil, err
			}
			f := finding{Route: rt.Name, Via: viaOf(rt)[hops[i+1]], From: hops[i], To: hops[i+1], Checked: len(ps)}
			for _, p := range ps { // newest first
				mm := mapping.Check(m, p.Pair)
				if len(mm) == 0 {
					continue
				}
				if f.Broken == 0 {
					f.Example, f.Seq, f.Last = mm[0], p.Seq, p.At
				}
				f.Broken++
				f.First = p.At
			}
			if f.Broken > 0 {
				out = append(out, f)
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Last.After(out[j].Last) })
	return out, nil
}
