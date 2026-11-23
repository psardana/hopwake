// Package verdict decides, from the hops a device's recent readings reached,
// whether its data gets through and, if not, where it stops.
package verdict

import (
	"fmt"
	"sort"
	"time"

	"github.com/psardana/hopwake/internal/journey"
)

// State is the one-word answer.
type State string

// The possible answers.
const (
	OK      State = "ok"      // recent readings reach every hop of the route
	Stopped State = "stopped" // recent readings stop part-way
	Silent  State = "silent"  // no readings at any hop in the window
	// Held: recent readings wait at a hop that keeps them, such as an edge
	// gateway whose uplink is down, for no longer than the route allows.
	Held    State = "held"
	Unknown State = "unknown" // never seen
)

// HopTime is one hop a journey reached, and when.
type HopTime struct {
	Hop string    `json:"hop"`
	At  time.Time `json:"at"`
	// Dropped: the reading was refused or lost here, so it did not reach
	// the hop, such as a sink whose store has no row for it.
	Dropped bool `json:"dropped,omitempty"`
}

// Journey is what was seen of one reading.
type Journey struct {
	ID      string    `json:"journey_id"`
	Seq     uint64    `json:"seq"`
	First   time.Time `json:"first"`
	Hops    []HopTime `json:"hops"`
	Reached int       `json:"reached"`            // index in the route of the furthest hop seen, -1 if none
	Reason  string    `json:"rejected,omitempty"` // set when a service rejected the reading: why
	// RejectedAt is the hop that said so, such as a dead-letter topic.
	RejectedAt string `json:"rejected_at,omitempty"`
	// Rejections: every hop that refused the reading, with why, such as
	// two sinks' dead-letter topics; a route takes the one for its own hop.
	Rejections []Rejection       `json:"-"`
	Invalid    map[string]string `json:"invalid,omitempty"` // hops where the reading broke the declared schema, with why
	Type       string            `json:"type,omitempty"`    // the message type, for sources that name one
}

// Rejection is one hop's refusal of a reading.
type Rejection struct {
	Hop, Reason string
}

// Verdict is the answer for one device.
type Verdict struct {
	State        State         `json:"state"`
	Sentence     string        `json:"sentence"`
	StoppedAfter string        `json:"stopped_after,omitempty"`
	StoppedAt    string        `json:"stopped_at,omitempty"` // the service between StoppedAfter and NotReached, when known
	NotReached   string        `json:"not_reached,omitempty"`
	Since        *time.Time    `json:"since,omitempty"`
	Missing      int           `json:"missing,omitempty"`
	LastComplete *time.Time    `json:"last_complete,omitempty"`
	Median       time.Duration `json:"median_ns,omitempty"`
	Rejected     int           `json:"rejected,omitempty"`   // of Missing, how many a service rejected
	Reason       string        `json:"reason,omitempty"`     // the most common reason given
	Unreadable   int           `json:"unreadable,omitempty"` // of Missing, how many broke their schema at the last hop they reached
	Why          string        `json:"why,omitempty"`        // the most common schema break among them
	WaitingOn    string        `json:"waiting_on,omitempty"` // Unsure: the hop the tap did not fully watch
	HoldsFor     time.Duration `json:"holds_ns,omitempty"`   // Held: how long the hop may keep them
	// Late: readings that went on from a hop that holds them only after
	// waiting there longer than the grace; LateMax is the longest wait,
	// LateAt the hop it was at.
	Late    int           `json:"late,omitempty"`
	LateMax time.Duration `json:"late_max_ns,omitempty"`
	LateAt  string        `json:"late_at,omitempty"`
	// Lost: readings kept at a hop that holds them that never went on
	// within its time, apart from a stop that is still going on.
	Lost      int        `json:"lost,omitempty"`
	LostAt    string     `json:"lost_at,omitempty"`
	LostSince *time.Time `json:"lost_since,omitempty"`
	LostWhy   string     `json:"lost_why,omitempty"` // the most common reason the hop gave for dropping them
	// Unnumbered: readings a hop of the route took in that the tap could not
	// number, such as a sequence field holding an object after a gateway
	// changed its encoding, so they cannot be followed from there.
	Unnumbered    int    `json:"unnumbered,omitempty"`
	UnnumberedAt  string `json:"unnumbered_at,omitempty"`
	UnnumberedWhy string `json:"unnumbered_why,omitempty"`
}

// Decide works out the verdict. Journeys must be newest first. Journeys that
// started less than grace ago are still under way and are not judged.
// lastSeen is the device's most recent hop event at any time, if any.
func Decide(device string, route []string, journeys []Journey, now time.Time, grace time.Duration, lastSeen *HopTime) Verdict {
	return Judge(device, route, nil, journeys, now, grace, lastSeen)
}

// Judge is Decide for a route with hops that hold readings: holds maps such
// a hop to how long readings may wait there before they go on.
func Judge(device string, route []string, holds map[string]time.Duration, journeys []Journey, now time.Time, grace time.Duration, lastSeen *HopTime) Verdict {
	index := map[string]int{}
	for i, h := range route {
		index[h] = i
	}
	last := len(route) - 1
	// Reached is set on the caller's journeys too, so they can show it.
	// A reading still waiting at a hop that holds it, within its time, is
	// held: not judged as lost. The newest such run makes the verdict.
	var settled []Journey
	heldRun, heldHop, atTop := 0, -1, true
	var heldSince time.Time
	numbered := 0
	unnum := map[string]map[string]int{} // route hop → why → readings
	for k := range journeys {
		j := &journeys[k]
		j.Reached = -1
		// Readings a hop took in but the tap could not number are no
		// journey: they say why readings stop there.
		if h, why, ok := unnumberedAt(*j, index); ok {
			if unnum[h] == nil {
				unnum[h] = map[string]int{}
			}
			unnum[h][why]++
			continue
		}
		numbered++
		for _, h := range j.Hops {
			if i, ok := index[h.Hop]; ok && i > j.Reached && !h.Dropped {
				j.Reached = i
			}
		}
		if now.Sub(j.First) < grace {
			continue
		}
		if keep := holdsAt(route, holds, j.Reached); keep > 0 && j.Reason == "" && now.Sub(arrived(*j, route[j.Reached])) < keep {
			if atTop && (heldHop < 0 || heldHop == j.Reached) {
				heldHop, heldSince = j.Reached, j.First
				heldRun++
			}
			continue
		}
		atTop = false
		settled = append(settled, *j)
	}

	if len(settled) == 0 && heldRun == 0 && numbered == 0 && len(unnum) > 0 {
		// Only readings that cannot be numbered: they stop where they arrive.
		v := Verdict{State: Stopped}
		v.unnumbered(unnum, route[0])
		v.NotReached = v.UnnumberedAt
		v.Sentence = fmt.Sprintf("%s: %d readings arrived at %s but could not be numbered there: %s.", device, v.Unnumbered, v.UnnumberedAt, v.UnnumberedWhy)
		return v
	}
	if len(settled) == 0 && heldRun == 0 {
		if numbered > 0 {
			return Verdict{State: OK, Sentence: fmt.Sprintf("%s: readings are arriving; the newest are still on their way.", device)}
		}
		if lastSeen == nil {
			return Verdict{State: Unknown, Sentence: fmt.Sprintf("%s: never seen at any hop.", device)}
		}
		at := lastSeen.At
		return Verdict{State: Silent, Since: &at,
			Sentence: fmt.Sprintf("%s: no readings at any hop since %s; last seen at %s.", device, at.Format("15:04:05 MST"), lastSeen.Hop)}
	}

	v := Verdict{}
	v.unnumbered(unnum, "")
	var lats []time.Duration
	for _, j := range settled {
		if j.Reached == last {
			if v.LastComplete == nil {
				t := j.First
				v.LastComplete = &t
			}
			if len(j.Hops) > 1 {
				lats = append(lats, span(onRoute(j.Hops, index)))
			}
		}
	}
	if len(lats) > 0 {
		sort.Slice(lats, func(a, b int) bool { return lats[a] < lats[b] })
		v.Median = lats[len(lats)/2]
	}

	if heldRun > 0 {
		v.late(route, holds, settled, grace)
		v.lost(route, holds, settled, 0)
		v.State = Held
		v.StoppedAfter, v.NotReached = route[heldHop], route[heldHop+1]
		v.unnumbered(unnum, v.NotReached)
		v.Missing, v.Since, v.HoldsFor = heldRun, &heldSince, holds[route[heldHop]]
		v.Sentence = v.heldSentence(device, v.StoppedAfter)
		return v
	}

	newest := settled[0]
	v.late(route, holds, settled, grace)
	if newest.Reached == last {
		v.lost(route, holds, settled, 0)
		v.State = OK
		v.Sentence = fmt.Sprintf("%s: readings reach every hop.", device)
		if v.Median > 0 {
			v.Sentence = fmt.Sprintf("%s: readings reach every hop, %s from first to last.", device, roundDur(v.Median))
		}
		v.Sentence += v.lateLost()
		return v
	}

	// The newest settled journeys stop at the same place: count them.
	stop := newest.Reached
	run := 0
	since := newest.First
	for _, j := range settled {
		if j.Reached != stop {
			break
		}
		run++
		since = j.First
	}
	v.lost(route, holds, settled, run)
	v.State = Stopped
	v.Missing = run
	v.Since = &since
	if stop < 0 {
		// Readings the first hop refused itself, such as an ingest service
		// marking a request it turned away: stopped there, with its reason.
		reasons := map[string]int{}
		for _, j := range settled[:run] {
			if j.Reason != "" && j.RejectedAt == route[0] {
				v.Rejected++
				reasons[j.Reason]++
			}
		}
		if v.Rejected > 0 {
			for r, n := range reasons {
				if n > reasons[v.Reason] || (n == reasons[v.Reason] && r < v.Reason) {
					v.Reason = r
				}
			}
			v.NotReached = route[0]
			v.Sentence = v.stopSentence(device, "")
			return v
		}
		v.Sentence = fmt.Sprintf("%s: readings seen, but at no hop of the route.", device)
		// Readings that could not be read are not known as any message
		// type, so they follow no route: say where and why.
		if hop, why := unreadable(newest); hop != "" {
			v.Sentence = fmt.Sprintf("%s: readings arrive at %s but cannot be read: %s.", device, hop, why)
		}
		return v
	}
	v.StoppedAfter = route[stop]
	v.NotReached = route[stop+1]
	v.unnumbered(unnum, v.NotReached)
	reasons := map[string]int{}
	for _, j := range settled[:run] {
		if j.Reason != "" {
			v.Rejected++
			reasons[j.Reason]++
		}
	}
	for r, n := range reasons {
		if n > reasons[v.Reason] || (n == reasons[v.Reason] && r < v.Reason) {
			v.Reason = r
		}
	}
	// Readings that could not be read where they stopped (a schema break,
	// a payload that does not decode) explain why the next service lost them.
	whys := map[string]int{}
	for _, j := range settled[:run] {
		if why, ok := j.Invalid[v.StoppedAfter]; ok && j.Reason == "" {
			v.Unreadable++
			whys[why]++
		}
	}
	for r, n := range whys {
		if n > whys[v.Why] || (n == whys[v.Why] && r < v.Why) {
			v.Why = r
		}
	}
	v.Sentence = v.stopSentence(device, "")
	return v
}

// holdsAt is how long readings may wait at route[i], or 0.
func holdsAt(route []string, holds map[string]time.Duration, i int) time.Duration {
	if i < 0 || i >= len(route)-1 {
		return 0
	}
	return holds[route[i]]
}

// arrived is when a journey first reached hop, or the zero time.
func arrived(j Journey, hop string) time.Time {
	var at time.Time
	for _, h := range j.Hops {
		if h.Hop == hop && (at.IsZero() || h.At.Before(at)) {
			at = h.At
		}
	}
	return at
}

// late counts the settled readings that went on from a hop that holds
// readings only after waiting there longer than grace.
func (v *Verdict) late(route []string, holds map[string]time.Duration, settled []Journey, grace time.Duration) {
	for _, j := range settled {
		for i := 0; i < len(route)-1 && i < j.Reached; i++ {
			if holds[route[i]] <= 0 {
				continue
			}
			from, to := arrived(j, route[i]), arrived(j, route[i+1])
			if from.IsZero() || to.IsZero() {
				continue
			}
			if wait := to.Sub(from); wait > grace {
				v.Late++
				if wait > v.LateMax {
					v.LateMax, v.LateAt = wait, route[i]
				}
			}
		}
	}
}

// lost counts the settled readings, past the newest skip of them, that stayed
// at a hop that holds readings and never went on: dropped there, or kept
// longer than its time.
func (v *Verdict) lost(route []string, holds map[string]time.Duration, settled []Journey, skip int) {
	at, why := map[string]int{}, map[string]int{}
	for _, j := range settled[min(skip, len(settled)):] {
		if holdsAt(route, holds, j.Reached) <= 0 {
			continue
		}
		v.Lost++
		at[route[j.Reached]]++
		if j.Reason != "" {
			why[j.Reason]++
		}
		since := j.First
		v.LostSince = &since
	}
	v.LostAt, v.LostWhy = most(at), most(why)
}

// most is the key with the highest count, the first in order on a tie.
func most(m map[string]int) string {
	best := ""
	for k, n := range m {
		if n > m[best] || (n == m[best] && k < best) {
			best = k
		}
	}
	return best
}

// lateLost is what late and lost readings add to a sentence.
func (v *Verdict) lateLost() string {
	s := ""
	if v.Late > 0 {
		s += fmt.Sprintf(" %d readings arrived late, after waiting up to %s at %s.", v.Late, roundDur(v.LateMax), v.LateAt)
	}
	if v.Lost > 0 {
		s += fmt.Sprintf(" %d readings kept at %s since %s never went on", v.Lost, v.LostAt, v.LostSince.Format("15:04:05 MST"))
		if v.LostWhy != "" {
			s += ": " + v.LostWhy
		}
		s += "."
	}
	if v.Unnumbered > 0 {
		s += fmt.Sprintf(" %d readings arrived at %s but could not be numbered there: %s.", v.Unnumbered, v.UnnumberedAt, v.UnnumberedWhy)
	}
	return s
}

// unnumberedAt is the route hop beside which a journey's only events lie
// (journey.UnnumberedHop), and why the tap could not number it there.
func unnumberedAt(j Journey, index map[string]int) (hop, why string, ok bool) {
	if len(j.Hops) == 0 {
		return "", "", false
	}
	for _, h := range j.Hops {
		base, side := journey.NumberedHop(h.Hop)
		if !side {
			return "", "", false
		}
		if _, onRoute := index[base]; !onRoute {
			return "", "", false
		}
		hop = base
	}
	return hop, j.Invalid[journey.UnnumberedHop(hop)], true
}

// unnumbered sets how many readings could not be numbered, where and the
// most common why: at prefer when any were there, else at the hop with most.
func (v *Verdict) unnumbered(by map[string]map[string]int, prefer string) {
	hop := ""
	total := func(h string) int {
		n := 0
		for _, c := range by[h] {
			n += c
		}
		return n
	}
	if _, ok := by[prefer]; ok && prefer != "" {
		hop = prefer
	} else {
		for h := range by {
			if hop == "" || total(h) > total(hop) || (total(h) == total(hop) && h < hop) {
				hop = h
			}
		}
	}
	if hop == "" {
		return
	}
	v.Unnumbered, v.UnnumberedAt, v.UnnumberedWhy = total(hop), hop, ""
	best := 0
	for why, n := range by[hop] {
		if n > best || (n == best && why < v.UnnumberedWhy) {
			v.UnnumberedWhy, best = why, n
		}
	}
}

// stopSentence describes a stop between two hops, naming the service between
// them when it is known.
func (v *Verdict) stopSentence(device, service string) string {
	since := v.Since.Format("15:04:05 MST")
	if v.Rejected > 0 {
		who := "a service before " + v.NotReached
		if service != "" {
			who = "the " + service
		}
		s := fmt.Sprintf("%s: %s rejected %d readings since %s: %s.", device, who, v.Rejected, since, v.Reason)
		if lost := v.Missing - v.Rejected; lost > 0 {
			s += fmt.Sprintf(" %d more never arrived at %s.", lost, v.NotReached)
		}
		return s + v.lateLost()
	}
	s := fmt.Sprintf("%s: readings stop after %s. %d readings since %s did not reach %s.",
		device, v.StoppedAfter, v.Missing, since, v.NotReached)
	if service != "" {
		s = fmt.Sprintf("%s: readings stop at %s. %d readings since %s reached %s and never arrived at %s.",
			device, service, v.Missing, since, v.StoppedAfter, v.NotReached)
	}
	if v.Unreadable > 0 {
		which := fmt.Sprintf("%d of them", v.Unreadable)
		if v.Unreadable == v.Missing {
			which = "They"
		}
		s += fmt.Sprintf(" %s could not be read at %s: %s.", which, v.StoppedAfter, v.Why)
	}
	return s + v.lateLost()
}

// At names the service between the hop readings reached and the one they
// did not, and says the stop is there. It does nothing unless the verdict is
// a stop between two hops.
func (v *Verdict) At(device, service string) {
	if (v.State != Stopped && v.State != Held) || v.NotReached == "" || service == "" || v.Since == nil {
		return
	}
	v.StoppedAt = service
	if v.State == Held {
		v.Sentence = v.heldSentence(device, "the "+service)
		return
	}
	v.Sentence = v.stopSentence(device, service)
}

// heldSentence says readings wait at place, a hop or the service after it.
func (v *Verdict) heldSentence(device, place string) string {
	return fmt.Sprintf("%s: readings are held at %s. %d readings since %s have not reached %s yet; they may wait there up to %s.",
		device, place, v.Missing, v.Since.Format("15:04:05 MST"), v.NotReached, roundDur(v.HoldsFor)) + v.lateLost()
}

// Quick judges a device from only the last time each hop saw it, which is
// cheap enough to run for a whole fleet. A hop counts as reached when it saw
// the device within grace of the first hop's latest sighting. silentAfter is
// how long without any reading at the first hop makes a device silent.
func Quick(route []string, last map[string]time.Time, now time.Time, grace, silentAfter time.Duration) (State, string) {
	return QuickHolds(route, nil, last, now, grace, silentAfter)
}

// QuickHolds is Quick for a route with hops that hold readings. A device
// whose readings stop at such a hop is held there while the next hop last saw
// it less than the hop's holding time ago.
func QuickHolds(route []string, holds map[string]time.Duration, last map[string]time.Time, now time.Time, grace, silentAfter time.Duration) (State, string) {
	if len(route) == 0 {
		return Unknown, ""
	}
	first, ok := last[route[0]]
	if !ok || first.IsZero() {
		if len(last) == 0 {
			return Unknown, ""
		}
		return Stopped, "" // seen downstream, never at the first hop
	}
	if now.Sub(first) > silentAfter {
		return Silent, ""
	}
	reference := first.Add(-grace)
	reached := 0
	for i := len(route) - 1; i > 0; i-- {
		if t, ok := last[route[i]]; ok && !t.Before(reference) {
			reached = i
			break
		}
	}
	if reached == len(route)-1 {
		return OK, ""
	}
	if keep := holdsAt(route, holds, reached); keep > 0 {
		if next := last[route[reached+1]]; !next.IsZero() && now.Sub(next) < keep {
			return Held, route[reached]
		}
	}
	return Stopped, route[reached]
}

// Event is one hop event as read from the store.
type Event struct {
	JourneyID string
	Seq       uint64
	Hop       string
	At        time.Time
	Op        string // "drop" marks a rejection, "error" a reading that broke a declared schema
	Reason    string
	Type      string // the message type, when the source names one
}

// Assemble groups hop events into journeys, newest first. Events that share a
// journey ID but lie more than maxSpan apart belong to different readings: a
// device that rebooted and started its sequence number again produces the
// same journey IDs as before, but long after them.
func Assemble(events []Event, maxSpan time.Duration) []Journey {
	sorted := append([]Event(nil), events...)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].JourneyID != sorted[j].JourneyID {
			return sorted[i].JourneyID < sorted[j].JourneyID
		}
		return sorted[i].At.Before(sorted[j].At)
	})
	var out []Journey
	for _, e := range sorted {
		n := len(out)
		if e.Op == "drop" && e.Reason == "" {
			e.Reason = "rejected"
		}
		if n == 0 || out[n-1].ID != e.JourneyID || e.At.Sub(out[n-1].First) > maxSpan {
			out = append(out, Journey{ID: e.JourneyID, Seq: e.Seq, First: e.At})
			n++
		}
		j := &out[n-1]
		j.Hops = append(j.Hops, HopTime{Hop: e.Hop, At: e.At, Dropped: e.Op == "drop"})
		if j.Type == "" {
			j.Type = e.Type
		}
		switch e.Op {
		case "drop":
			j.Reason, j.RejectedAt = e.Reason, e.Hop
			j.Rejections = append(j.Rejections, Rejection{e.Hop, e.Reason})
		case "error":
			if j.Invalid == nil {
				j.Invalid = map[string]string{}
			}
			j.Invalid[e.Hop] = e.Reason
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].First.After(out[j].First) })
	return out
}

// onRoute keeps the hops that are on the route: not another channel's, and
// not those that happen only on demand.
func onRoute(h []HopTime, index map[string]int) []HopTime {
	var out []HopTime
	for _, x := range h {
		if _, ok := index[x.Hop]; ok {
			out = append(out, x)
		}
	}
	return out
}

func span(h []HopTime) time.Duration {
	if len(h) == 0 {
		return 0
	}
	lo, hi := h[0].At, h[0].At
	for _, x := range h[1:] {
		if x.At.Before(lo) {
			lo = x.At
		}
		if x.At.After(hi) {
			hi = x.At
		}
	}
	return hi.Sub(lo)
}

func roundDur(d time.Duration) time.Duration {
	if d < time.Second {
		return d.Round(time.Millisecond)
	}
	return d.Round(100 * time.Millisecond)
}

// unreadable is the first hop, by name, where a journey's reading broke its
// declared schema or could not be decoded, and why.
func unreadable(j Journey) (hop, why string) {
	for h, w := range j.Invalid {
		if hop == "" || h < hop {
			hop, why = h, w
		}
	}
	return hop, why
}
