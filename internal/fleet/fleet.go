// Package fleet reads the list of devices that are expected to report, so
// that a device which never sent anything shows up as a problem instead of
// simply being absent.
package fleet

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
)

// A device ID: letters, digits and ._:- in parts joined by "/", as
// Sparkplug B names devices (group/edge/device); at most 128 characters.
var validID = regexp.MustCompile(`^[A-Za-z0-9._:-]+(/[A-Za-z0-9._:-]+)*$`)

func validDevice(s string) bool { return len(s) <= 128 && validID.MatchString(s) }

// List is a fleet file: the devices expected to report, and the groups
// each belongs to, such as its plant, when the file says.
type List struct {
	Devices []string
	Groups  map[string]map[string]string // group name → device → group
}

// Load reads a fleet file: one device ID per line, optionally followed by
// its groups as name=value (dev-0001 plant=P-07 line=L2); blank lines and
// lines starting with # are ignored. Repeats are kept once, in first-seen
// order; a repeat's groups add to the first's.
func Load(path string) (*List, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return Parse(f)
}

// Parse reads a fleet list from r.
func Parse(r io.Reader) (*List, error) {
	out := &List{Groups: map[string]map[string]string{}}
	seen := map[string]bool{}
	sc := bufio.NewScanner(r)
	for n := 1; sc.Scan(); n++ {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		device := fields[0]
		if !validDevice(device) {
			return nil, fmt.Errorf("fleet: line %d: %q is not a device ID", n, device)
		}
		for _, kv := range fields[1:] {
			name, value, ok := strings.Cut(kv, "=")
			if !ok || !validGroup.MatchString(name) || value == "" || len(value) > 128 {
				return nil, fmt.Errorf("fleet: line %d: %q is not a group, as name=value (plant=P-07)", n, kv)
			}
			if out.Groups[name] == nil {
				out.Groups[name] = map[string]string{}
			}
			out.Groups[name][device] = value
		}
		if !seen[device] {
			seen[device] = true
			out.Devices = append(out.Devices, device)
		}
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("fleet: %w", err)
	}
	return out, nil
}

// A group's name, as in the rules file's groups.
var validGroup = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
