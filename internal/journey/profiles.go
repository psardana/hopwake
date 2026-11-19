package journey

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// A Profile says how a kind of device behaves; the rules file says where its
// readings travel. Device kinds are data, never code: every field is a
// parameter of a mechanism Hopwake has once, for every kind.
//
//	profile: ems-controller
//	extends: base
//	role: gateway
//	channels:
//	  measurements: {every: 5s}
//	  status:       {on_change: true, heartbeat: 30s}
//	  wallbox:      {every: 10s, optional: true}
//
// A channel is named after a route: its message types are the route's.
type Profile struct {
	Name    string `yaml:"profile"`
	Extends string `yaml:"extends"`
	// Role is device (the default), gateway (speaks for children) or child.
	Role string `yaml:"role"`
	// SilentAfter is how long a channel may go without a reading before it
	// is silent, unless the channel says otherwise.
	SilentAfter time.Duration      `yaml:"silent_after"`
	Channels    map[string]Channel `yaml:"channels"`
}

// Channel is what a device of a kind is expected to send on one route.
type Channel struct {
	Every       time.Duration `yaml:"every"`        // a fixed period
	OnChange    bool          `yaml:"on_change"`    // sent when something changes...
	Heartbeat   time.Duration `yaml:"heartbeat"`    // ...and at least this often
	SilentAfter time.Duration `yaml:"silent_after"` // overrides what Every or Heartbeat imply
	// Optional channels are expected only from devices that have sent on
	// them before: not every energy controller has a wallbox.
	Optional bool `yaml:"optional"`
	// Child, on a gateway's channel, says the readings are about devices
	// behind the gateway, each named in the payload. Each child is then
	// judged on its own, at this channel's cadence.
	Child *ChildSpec `yaml:"child"`
}

// ChildSpec says where a reading names the child it is about: one of a
// payload field, a header or a topic level.
type ChildSpec struct {
	IDField string `yaml:"id_field"` // dotted path in the payload, e.g. status.serial
	// IDHeader is a Kafka header or MQTT 5 user property naming the child.
	IDHeader string `yaml:"id_header"`
	// IDFromTopic is a topic pattern with {child} at the level naming the
	// child, e.g. gw/+/{child}/data; other levels are + or literal, and a
	// {device} level stands for any.
	IDFromTopic string `yaml:"id_from_topic"`
	Profile     string `yaml:"profile"` // the child's kind; a profile with role child
}

// DeviceKind assigns a profile to the devices whose IDs match a pattern
// (path.Match syntax, e.g. SEN*). The first match wins; a device no pattern
// matches is of the base kind.
type DeviceKind struct {
	Match   string `yaml:"match"`
	Profile string `yaml:"profile"`
}

// Base is the kind every device has unless the rules say otherwise. It
// expects no channel in particular: a device is judged on the channels it
// is seen on, as Hopwake always did.
var Base = Profile{Name: "base", Role: "device", SilentAfter: time.Minute}

// Silence is how long the channel may stay quiet before it is silent: the
// stated time, else three periods, else two heartbeats, else the fallback.
func (c Channel) Silence(fallback time.Duration) time.Duration {
	switch {
	case c.SilentAfter > 0:
		return c.SilentAfter
	case c.Every > 0:
		return max(3*c.Every, fallback)
	case c.OnChange && c.Heartbeat > 0:
		return max(2*c.Heartbeat, fallback)
	}
	return fallback
}

// ParseProfile reads one profile from YAML.
func ParseProfile(b []byte) (Profile, error) {
	var p Profile
	dec := yaml.NewDecoder(strings.NewReader(string(b)))
	dec.KnownFields(true)
	if err := dec.Decode(&p); err != nil {
		return p, err
	}
	if p.Name == "" {
		return p, errors.New("profile is required")
	}
	if p.Name == Base.Name {
		return p, errors.New("base is built in and cannot be redefined")
	}
	switch p.Role {
	case "", "device", "gateway", "child":
	default:
		return p, fmt.Errorf("role must be device, gateway or child, not %q", p.Role)
	}
	for name, ch := range p.Channels {
		if ch.Every < 0 || ch.Heartbeat < 0 || ch.SilentAfter < 0 {
			return p, fmt.Errorf("channel %s: durations must not be negative", name)
		}
		if ch.Every > 0 && ch.OnChange {
			return p, fmt.Errorf("channel %s: either every or on_change, not both", name)
		}
		if c := ch.Child; c != nil {
			n := 0
			for _, set := range []bool{c.IDField != "", c.IDHeader != "", c.IDFromTopic != ""} {
				if set {
					n++
				}
			}
			if n != 1 {
				return p, fmt.Errorf("channel %s: child needs exactly one of id_field, id_header and id_from_topic", name)
			}
			if c.IDFromTopic != "" && strings.Count(c.IDFromTopic, "{child}") != 1 {
				return p, fmt.Errorf("channel %s: id_from_topic needs {child} once", name)
			}
		}
	}
	return p, nil
}

// loadProfiles reads the profile files the rules name, relative to the
// rules file, and checks them and the device kinds against the routes.
func (c *Config) loadProfiles() error {
	c.profiles = map[string]*Profile{Base.Name: &Base}
	for _, f := range c.ProfileFiles {
		p := f
		if !filepath.IsAbs(p) {
			p = filepath.Join(c.Dir, p)
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return fmt.Errorf("profile %s: %w", f, err)
		}
		if err := c.AddProfile(b); err != nil {
			return fmt.Errorf("profile %s: %w", f, err)
		}
	}
	return c.checkKinds()
}

// AddProfile adds a profile from YAML; profiles a profile extends must be
// added first.
func (c *Config) AddProfile(b []byte) error {
	if c.profiles == nil {
		c.profiles = map[string]*Profile{Base.Name: &Base}
	}
	p, err := ParseProfile(b)
	if err != nil {
		return err
	}
	if _, dup := c.profiles[p.Name]; dup {
		return fmt.Errorf("profile %s is defined twice", p.Name)
	}
	if p.Extends != "" {
		parent, ok := c.profiles[p.Extends]
		if !ok {
			return fmt.Errorf("%s extends %s, which is not defined (or is defined after it)", p.Name, p.Extends)
		}
		if parent.Extends != "" {
			return fmt.Errorf("%s extends %s, which extends %s: profiles extend one level only", p.Name, p.Extends, parent.Extends)
		}
		p = inherit(*parent, p)
	}
	if p.Role == "" {
		p.Role = "device"
	}
	if p.SilentAfter == 0 {
		p.SilentAfter = Base.SilentAfter
	}
	routes := map[string]bool{}
	for _, r := range c.AllRoutes() {
		routes[r.Name] = true
	}
	for name := range p.Channels {
		if !routes[name] {
			return fmt.Errorf("%s: channel %s names no route", p.Name, name)
		}
	}
	c.profiles[p.Name] = &p
	return nil
}

// inherit fills what the child leaves unset from its parent; channels merge,
// the child's winning.
func inherit(parent, child Profile) Profile {
	if child.Role == "" {
		child.Role = parent.Role
	}
	if child.SilentAfter == 0 {
		child.SilentAfter = parent.SilentAfter
	}
	if len(parent.Channels) > 0 {
		merged := map[string]Channel{}
		for k, v := range parent.Channels {
			merged[k] = v
		}
		for k, v := range child.Channels {
			merged[k] = v
		}
		child.Channels = merged
	}
	return child
}

func (c *Config) checkKinds() error {
	for _, p := range c.profiles {
		for name, ch := range p.Channels {
			if ch.Child == nil || ch.Child.Profile == "" {
				continue
			}
			k, ok := c.profiles[ch.Child.Profile]
			if !ok {
				return fmt.Errorf("%s: channel %s: child profile %q is not defined", p.Name, name, ch.Child.Profile)
			}
			if k.Role != "child" {
				return fmt.Errorf("%s: channel %s: child profile %s must have role child", p.Name, name, k.Name)
			}
		}
	}
	for i, k := range c.Devices {
		if _, err := path.Match(k.Match, ""); err != nil || k.Match == "" {
			return fmt.Errorf("devices %d: match %q is not a valid pattern", i+1, k.Match)
		}
		if _, ok := c.profiles[k.Profile]; !ok {
			return fmt.Errorf("devices %d: profile %q is not defined", i+1, k.Profile)
		}
	}
	return nil
}

// KindOf returns the profile of a device.
func (c *Config) KindOf(device string) *Profile {
	for _, k := range c.Devices {
		if ok, _ := path.Match(k.Match, device); ok {
			if p := c.profiles[k.Profile]; p != nil {
				return p
			}
		}
	}
	return &Base
}

// Profiles lists the profiles in use, base first, then by name.
func (c *Config) Profiles() []*Profile {
	out := []*Profile{&Base}
	for name, p := range c.profiles {
		if name != Base.Name {
			out = append(out, p)
		}
	}
	sort.Slice(out[1:], func(i, j int) bool { return out[i+1].Name < out[j+1].Name })
	return out
}

// ChannelNames lists a profile's channels in route order.
func (c *Config) ChannelNames(p *Profile) []string {
	var out []string
	for _, r := range c.AllRoutes() {
		if _, ok := p.Channels[r.Name]; ok {
			out = append(out, r.Name)
		}
	}
	return out
}

// ChildOf returns the child a reading is about, when the device's kind says
// readings of this type are about devices behind it; "" otherwise. The
// payload is JSON (Protobuf payloads are decoded first).
func (c *Config) ChildOf(device, msgType string, payload []byte) string {
	if msgType == "" || len(payload) == 0 {
		return ""
	}
	kind := c.KindOf(device)
	if len(kind.Channels) == 0 {
		return ""
	}
	var body any
	for _, r := range c.RoutesFor(msgType) {
		ch, ok := kind.Channels[r.Name]
		if !ok || ch.Child == nil || ch.Child.IDField == "" {
			continue
		}
		if body == nil {
			dec := json.NewDecoder(strings.NewReader(string(payload)))
			dec.UseNumber()
			if dec.Decode(&body) != nil {
				return ""
			}
		}
		v, _ := Lookup(body, ch.Child.IDField)
		switch x := v.(type) {
		case string:
			return x
		case json.Number:
			return x.String()
		}
	}
	return ""
}

// ChildOutside returns the child a reading is about where the device's kind
// names it in a header or a topic level, not the payload; "" otherwise.
func (c *Config) ChildOutside(device, msgType, topic string, header func(string) string) string {
	if msgType == "" {
		return ""
	}
	kind := c.KindOf(device)
	if len(kind.Channels) == 0 {
		return ""
	}
	for _, r := range c.RoutesFor(msgType) {
		ch, ok := kind.Channels[r.Name]
		if !ok || ch.Child == nil {
			continue
		}
		if ch.Child.IDHeader != "" && header != nil {
			if v := strings.TrimSpace(header(ch.Child.IDHeader)); v != "" {
				return v
			}
		}
		if ch.Child.IDFromTopic != "" {
			pattern := strings.Replace(strings.ReplaceAll(ch.Child.IDFromTopic, "{device}", "+"), "{child}", "{device}", 1)
			if v, ok := deviceFromTopic(pattern, topic); ok && v != "" {
				return v
			}
		}
	}
	return ""
}

// ChildFields lists the payload fields that name the child of a reading of
// this type from this device, in the order ChildOf tries them; none when its
// readings are not about devices behind it.
func (c *Config) ChildFields(device, msgType string) []string {
	if msgType == "" {
		return nil
	}
	kind := c.KindOf(device)
	if len(kind.Channels) == 0 {
		return nil
	}
	var out []string
	for _, r := range c.RoutesFor(msgType) {
		if ch, ok := kind.Channels[r.Name]; ok && ch.Child != nil && ch.Child.IDField != "" {
			out = append(out, ch.Child.IDField)
		}
	}
	return out
}

// ChildFrom is ChildOf over fields already read (see Rule.ExtractFields).
func ChildFrom(fields map[string]any, paths []string) string {
	for _, p := range paths {
		switch x := fields[p].(type) {
		case string:
			return x
		case json.Number:
			return x.String()
		}
	}
	return ""
}

// ChildChannel returns the child spec of a kind's channel, if readings on it
// are about devices behind the gateway.
func (p *Profile) ChildChannel(route string) *ChildSpec {
	if ch, ok := p.Channels[route]; ok {
		return ch.Child
	}
	return nil
}
