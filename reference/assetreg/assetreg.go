// Package assetreg reads a device-to-asset mapping kept as CSV
// ("serial,assetId" per line), the stand-in for an asset-registry cache.
package assetreg

import (
	"bufio"
	"os"
	"strings"
)

// Map holds both directions of the mapping.
type Map struct {
	bySerial map[string]string
	byAsset  map[string]string
}

// Load reads the file; lines starting with # are comments.
func Load(path string) (*Map, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	m := &Map{bySerial: map[string]string{}, byAsset: map[string]string{}}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		serial, asset, ok := strings.Cut(line, ",")
		if !ok {
			continue
		}
		serial, asset = strings.TrimSpace(serial), strings.TrimSpace(asset)
		m.bySerial[serial], m.byAsset[asset] = asset, serial
	}
	return m, sc.Err()
}

// System returns a device's asset ID.
func (m *Map) Asset(serial string) (string, bool) { s, ok := m.bySerial[serial]; return s, ok }

// Serial returns the device of an asset ID.
func (m *Map) Serial(asset string) (string, bool) { s, ok := m.byAsset[asset]; return s, ok }
