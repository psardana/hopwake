package main

import (
	"context"
	"log"
	"sort"
	"strings"
	"time"

	"github.com/psardana/hopwake/internal/alert"
	"github.com/psardana/hopwake/internal/journey"
	"github.com/psardana/hopwake/internal/verdict"
)

// The alerter tells people when a device stops (ADR 0034). Every round it
// judges the fleet exactly as the fleet page does, and sends one message per
// group of devices whose readings on one channel stopped at the same place:
// once the stop has lasted Alerts.After, never in the first
// Alerts.QuietAfterStart after the service starts, and again when they are
// back.
const (
	alertEvery  = 30 * time.Second
	alertWindow = 15 * time.Minute // the fleet page's default window
)

type alerter struct {
	s       *server
	cfg     *journey.Alerts
	senders []alert.Sender
	base    string // the journey service's public URL
	started time.Time

	first map[string]time.Time // device key → when its stop was first seen
	open  map[string]alertStop // device key → the stop that was told
}

// alertStop is one device's stop on one channel.
type alertStop struct {
	group  string // channel, state, the last hop reached and the service after it
	device string
	g      alert.Group // the group's details, without devices
}

func startAlerter(ctx context.Context, s *server, base string, getenv func(string) string) error {
	senders, err := alert.Senders(s.rules.Alerts.Send, getenv)
	if err != nil {
		return err
	}
	a := newAlerter(s, senders, base, time.Now())
	go a.run(ctx)
	log.Printf("project %s: alerts to %d channels, after %s, quiet for %s after start", s.rules.Tenant, len(senders), a.cfg.After, a.cfg.QuietAfterStart)
	return nil
}

func newAlerter(s *server, senders []alert.Sender, base string, now time.Time) *alerter {
	return &alerter{s: s, cfg: s.rules.Alerts, senders: senders, base: strings.TrimRight(base, "/"), started: now,
		first: map[string]time.Time{}, open: map[string]alertStop{}}
}

func (a *alerter) run(ctx context.Context) {
	a.load(ctx)
	t := time.NewTicker(alertEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		view, err := a.s.fleetView(ctx, alertWindow)
		if err != nil {
			log.Printf("alerts: judging the fleet: %v", err)
			continue
		}
		devices, _ := view["devices"].([]fleetDevice)
		for _, g := range a.round(devices, time.Now()) {
			n := alert.Deliver(ctx, a.senders, g)
			a.record(ctx, g, n > 0)
		}
	}
}

// stopsOf lists a device's stops: one per channel that is stopped or silent,
// or the device's own when it has no channels. A device behind a silent
// gateway is told with its gateway, not on its own.
func stopsOf(fd fleetDevice) []alertStop {
	if fd.BehindSilent {
		return nil
	}
	// Silent means no readings at any hop: one stop for the device, not one
	// per channel.
	if fd.State == verdict.Silent {
		g := alert.Group{State: string(verdict.Silent)}
		return []alertStop{{group: groupKey(g), device: fd.Device, g: g}}
	}
	type state struct {
		route, after, at, reason string
		st                       verdict.State
	}
	var sts []state
	if len(fd.Channels) > 0 {
		for _, ch := range fd.Channels {
			reason := ""
			switch {
			case ch.Broken != "":
				reason = "Readings break the schema at " + ch.Broken
				if ch.BrokenReason != "" {
					reason += ": " + ch.BrokenReason
				}
			case ch.Rejected:
				reason = "The service rejects its readings"
			}
			sts = append(sts, state{ch.Route, ch.StoppedAfter, ch.StoppedAt, reason, ch.State})
		}
	} else {
		reason := ""
		if fd.Rejected {
			reason = "The service rejects its readings"
		}
		sts = append(sts, state{fd.Route, fd.StoppedAfter, fd.StoppedAt, reason, fd.State})
	}
	var out []alertStop
	for _, st := range sts {
		if st.st != verdict.Stopped && st.st != verdict.Silent {
			continue
		}
		after, at := st.after, st.at
		if st.st == verdict.Silent {
			after, at = "", ""
		}
		g := alert.Group{Channel: st.route, State: string(st.st), StopsAt: after, Service: at, Reason: st.reason}
		out = append(out, alertStop{group: groupKey(g), device: fd.Device, g: g})
	}
	return out
}

// groupKey is what makes one cause: the channel, the state, where readings
// stop and why. Two devices stopping at one place for different reasons are
// two messages.
func groupKey(g alert.Group) string {
	return strings.Join([]string{g.Channel, g.State, g.StopsAt, g.Service, g.Reason}, "|")
}

// round compares this round's stops with what was told and returns the
// groups to send now: new stops that have lasted long enough, and stops told
// earlier whose devices are back on that channel.
func (a *alerter) round(devices []fleetDevice, now time.Time) []alert.Group {
	current := map[string]alertStop{}
	okOn := map[string]bool{} // device|channel → that channel is ok now
	for _, fd := range devices {
		for _, st := range stopsOf(fd) {
			current[st.device+"\x00"+st.group] = st
		}
		if len(fd.Channels) > 0 {
			for _, ch := range fd.Channels {
				if ch.State == verdict.OK {
					okOn[fd.Device+"\x00"+ch.Route] = true
				}
			}
		} else if fd.State == verdict.OK {
			okOn[fd.Device+"\x00"+fd.Route] = true
		}
		if fd.State == verdict.OK {
			okOn[fd.Device+"\x00"] = true // back from silence: the device-wide stop
		}
	}
	for k := range a.first {
		if _, ok := current[k]; !ok {
			delete(a.first, k)
		}
	}
	quiet := now.Sub(a.started) < a.cfg.QuietAfterStart
	stopped := map[string]*alert.Group{}
	for k, st := range current {
		if _, ok := a.first[k]; !ok {
			a.first[k] = now
		}
		if _, told := a.open[k]; told || quiet || now.Sub(a.first[k]) < a.cfg.After {
			continue
		}
		g := stopped[st.group]
		if g == nil {
			gg := st.g
			gg.Event, gg.Since = "stopped", a.first[k]
			g = &gg
			stopped[st.group] = g
		}
		g.Devices = append(g.Devices, st.device)
		if a.first[k].Before(g.Since) {
			g.Since = a.first[k]
		}
		a.open[k] = st
	}
	// Back means seen ok on that channel again, not merely gone from the
	// window: a device that went quiet beyond the window is still not back.
	resolved := map[string]*alert.Group{}
	for k, st := range a.open {
		if _, still := current[k]; still || !okOn[st.device+"\x00"+st.g.Channel] {
			continue
		}
		g := resolved[st.group]
		if g == nil {
			gg := st.g
			gg.Event, gg.Since = "resolved", now
			g = &gg
			resolved[st.group] = g
		}
		g.Devices = append(g.Devices, st.device)
		delete(a.open, k)
	}
	var out []alert.Group
	for _, m := range []map[string]*alert.Group{stopped, resolved} {
		for _, g := range m {
			sort.Strings(g.Devices)
			g.Project = a.s.rules.Tenant
			g.URL = a.link(g.Devices)
			out = append(out, *g)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Event != out[j].Event {
			return out[i].Event > out[j].Event // stopped before resolved
		}
		return out[i].Title() < out[j].Title()
	})
	return out
}

// link is the device page for one device, the fleet for several.
func (a *alerter) link(devices []string) string {
	if a.base == "" {
		return ""
	}
	u := a.base + "/p/" + a.s.rules.Tenant + "/"
	if len(devices) == 1 {
		u += "#/device/" + devices[0]
	}
	return u
}

// record keeps every device of a told group in the alerts table.
func (a *alerter) record(ctx context.Context, g alert.Group, sent bool) {
	if a.s.db == nil {
		return
	}
	b, err := a.s.db.PrepareBatch(ctx, "INSERT INTO alerts (tenant, group_key, device, event, title, sent, at)")
	if err != nil {
		log.Printf("alerts: recording: %v", err)
		return
	}
	s := uint8(0)
	if sent {
		s = 1
	}
	for _, d := range g.Devices {
		if err := b.Append(a.s.rules.Tenant, groupKey(g), d, g.Event, g.Title(), s, time.Now()); err != nil {
			log.Printf("alerts: recording: %v", err)
			return
		}
	}
	if err := b.Send(); err != nil {
		log.Printf("alerts: recording: %v", err)
	}
}

// load takes up the stops told before a restart and not yet resolved, so
// they are neither told again nor left without their resolve message.
func (a *alerter) load(ctx context.Context) {
	if a.s.db == nil {
		return
	}
	rows, err := a.s.db.Query(ctx, `
		SELECT group_key, device FROM alerts
		WHERE tenant = ? AND at >= now() - INTERVAL 2 DAY
		GROUP BY group_key, device
		HAVING argMax(event, at) = 'stopped'`, a.s.rules.Tenant)
	if err != nil {
		log.Printf("alerts: reading what was told: %v", err)
		return
	}
	defer rows.Close()
	for rows.Next() {
		var key, device string
		if err := rows.Scan(&key, &device); err != nil {
			return
		}
		p := strings.SplitN(key, "|", 5)
		if len(p) != 5 {
			continue
		}
		g := alert.Group{Channel: p[0], State: p[1], StopsAt: p[2], Service: p[3], Reason: p[4]}
		a.open[device+"\x00"+key] = alertStop{group: key, device: device, g: g}
	}
}
