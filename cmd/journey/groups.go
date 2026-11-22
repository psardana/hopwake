package main

import (
	"fmt"
	"sort"
	"time"

	"github.com/psardana/hopwake/internal/journey"
	"github.com/psardana/hopwake/internal/verdict"
)

// groupView is one group of devices, such as a plant, on the fleet page:
// how many of its devices are ok, stopped or silent, and the one verdict it
// gets when most of them fail together.
type groupView struct {
	Name    string      `json:"name"`  // the group's name in the rules, e.g. plant
	Value   string      `json:"value"` // the group, e.g. P-0142
	Devices int         `json:"devices"`
	OK      int         `json:"ok"`
	Stopped int         `json:"stopped"`
	Silent  int         `json:"silent"`
	Other   int         `json:"other"` // held, unsure or not seen yet
	Event   *groupEvent `json:"event,omitempty"`
}

// groupEvent is a group whose devices fail together: Affected of them
// stopped or went silent at the same place, starting within the rule's
// window of each other.
type groupEvent struct {
	State        verdict.State `json:"state"`
	StoppedAfter string        `json:"stopped_after,omitempty"`
	StoppedAt    string        `json:"stopped_at,omitempty"`
	Affected     int           `json:"affected"`
	Since        time.Time     `json:"since"`
	Sentence     string        `json:"sentence"`
}

// groupKey names a group as silences and alerts do: name:value.
func groupRef(name, value string) string { return name + ":" + value }

// failSince is when a device's stop or silence began, as far as its last
// sightings tell: the last time the hop it no longer reaches saw it, or for
// silence the last time any hop did.
func failSince(fd fleetDevice, next string) time.Time {
	var t time.Time
	if fd.State == verdict.Stopped && next != "" {
		if x, ok := fd.LastSeen[next]; ok {
			return x
		}
	}
	for _, x := range fd.LastSeen {
		if x.After(t) {
			t = x
		}
	}
	return t
}

// judgeGroups counts each group's devices by verdict and gives a group its
// own verdict when its devices fail together (rules: groups, alert_when). It
// marks each device of such a group with the event, so alerts fold them into
// one message. member gives the group a device was last seen in, by group
// name; okBy counts the healthy devices of each group that a large fleet
// does not list (group name → group → devices).
func judgeGroups(groups []journey.Group, devices []fleetDevice, member func(name, device string) string, okBy map[string]map[string]int, next func(fleetDevice) string) []groupView {
	var out []groupView
	for _, g := range groups {
		when := g.When()
		byValue := map[string][]int{}
		for v := range okBy[g.Name] {
			byValue[v] = nil
		}
		for i, fd := range devices {
			if v := member(g.Name, fd.Device); v != "" {
				if fd.State != verdict.OK {
					// Alerts and silences need it, for devices with trouble only.
					if devices[i].Groups == nil {
						devices[i].Groups = map[string]string{}
					}
					devices[i].Groups[g.Name] = v
				}
				byValue[v] = append(byValue[v], i)
			}
		}
		values := make([]string, 0, len(byValue))
		for v := range byValue {
			values = append(values, v)
		}
		sort.Strings(values)
		for _, v := range values {
			unlisted := okBy[g.Name][v]
			gv := groupView{Name: g.Name, Value: v, Devices: len(byValue[v]) + unlisted, OK: unlisted}
			type failKey struct {
				state     verdict.State
				after, at string
			}
			failing := map[failKey][]int{}
			for _, i := range byValue[v] {
				fd := devices[i]
				switch fd.State {
				case verdict.OK:
					gv.OK++
				case verdict.Stopped:
					gv.Stopped++
					failing[failKey{fd.State, fd.StoppedAfter, fd.StoppedAt}] = append(failing[failKey{fd.State, fd.StoppedAfter, fd.StoppedAt}], i)
				case verdict.Silent:
					gv.Silent++
					failing[failKey{state: fd.State}] = append(failing[failKey{state: fd.State}], i)
				default:
					gv.Other++
				}
			}
			// The most common place, then the devices whose failure began
			// within the window of each other, from the latest back.
			var best failKey
			var bestIdx []int
			for k, is := range failing {
				if len(is) > len(bestIdx) || (len(is) == len(bestIdx) && fmt.Sprint(k) < fmt.Sprint(best)) {
					best, bestIdx = k, is
				}
			}
			if len(bestIdx) > 0 {
				since := make([]time.Time, len(bestIdx))
				for j, i := range bestIdx {
					since[j] = failSince(devices[i], next(devices[i]))
				}
				order := make([]int, len(bestIdx))
				for j := range order {
					order[j] = j
				}
				sort.Slice(order, func(a, b int) bool { return since[order[a]].Before(since[order[b]]) })
				// The largest run of starts that fit in the window.
				lo, bestLo, bestHi := 0, 0, 0
				for hi := range order {
					for since[order[hi]].Sub(since[order[lo]]) > when.Within {
						lo++
					}
					if hi-lo > bestHi-bestLo {
						bestLo, bestHi = lo, hi
					}
				}
				n := bestHi - bestLo + 1
				if n >= when.MinDevices && float64(n) >= when.Share*float64(gv.Devices) {
					ev := &groupEvent{State: best.state, StoppedAfter: best.after, StoppedAt: best.at, Affected: n, Since: since[order[bestLo]]}
					ref := groupRef(g.Name, v)
					for _, j := range order[bestLo : bestHi+1] {
						devices[bestIdx[j]].GroupEvent = ref
						devices[bestIdx[j]].GroupSize = gv.Devices
					}
					ev.Sentence = groupSentence(g.Name, v, ev, gv.Devices)
					gv.Event = ev
				}
			}
			out = append(out, gv)
		}
	}
	// Groups that fail together first, then those with the most trouble.
	sort.SliceStable(out, func(i, j int) bool {
		if (out[i].Event != nil) != (out[j].Event != nil) {
			return out[i].Event != nil
		}
		bi, bj := out[i].Stopped+out[i].Silent, out[j].Stopped+out[j].Silent
		if bi != bj {
			return bi > bj
		}
		return out[i].Name+out[i].Value < out[j].Name+out[j].Value
	})
	return out
}

// groupSentence says what happened to a group, in one line.
func groupSentence(name, value string, ev *groupEvent, size int) string {
	since := ev.Since.UTC().Format("15:04:05 MST")
	switch {
	case ev.State == verdict.Silent:
		return fmt.Sprintf("%s %s is silent: %d of its %d devices since %s; nothing of theirs arrives at any hop.", name, value, ev.Affected, size, since)
	case ev.StoppedAt != "":
		return fmt.Sprintf("%s %s stops at %s: %d of its %d devices since %s reach %s and go no further.", name, value, ev.StoppedAt, ev.Affected, size, since, ev.StoppedAfter)
	}
	return fmt.Sprintf("%s %s stops after %s: %d of its %d devices since %s.", name, value, ev.StoppedAfter, ev.Affected, size, since)
}
