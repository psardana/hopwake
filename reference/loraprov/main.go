// Command loraprov sets up the LoRaWAN scenario's ChirpStack through its
// REST API, once, at start: a device profile with the sensors' payload
// decoder, an application, the three gateways and the sensors, each
// activated by personalisation with its session keys (reference/lorakeys).
// It uses a global API key that ChirpStack's command line made (the api-key
// service in the scenario's compose file). A setting that already exists is
// left as it is.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/psardana/hopwake/reference/lorakeys"
)

// decoder turns the sensors' four bytes into fields, as ChirpStack runs it.
const decoder = `function decodeUplink(input) {
  var b = input.bytes;
  var t = (b[0] << 8) | b[1];
  if (t & 0x8000) t -= 0x10000;
  return { data: { temperature_c: t / 100, humidity_percent: b[2], battery_percent: b[3] } };
}`

var api, token string

func main() {
	flag.StringVar(&api, "api", env("PROV_API", "http://rest-api:8090"), "ChirpStack REST API")
	tokenFile := flag.String("token-file", env("PROV_TOKEN_FILE", "/keys/token"), "file holding a ChirpStack API key")
	devices := flag.Int("devices", 10, "how many sensors")
	flag.Parse()
	b, err := os.ReadFile(*tokenFile)
	if err != nil {
		log.Fatalf("no ChirpStack API key: %v", err)
	}
	token = strings.TrimSpace(string(b))
	for i := 0; ; i++ {
		err := call("GET", "/api/tenants?limit=1", nil, nil)
		if err == nil {
			break
		} else if i > 60 {
			log.Fatalf("ChirpStack never answered: %v", err)
		}
		time.Sleep(2 * time.Second)
	}
	var tenants struct {
		Result []struct{ ID, Name string }
	}
	must(call("GET", "/api/tenants?limit=10", nil, &tenants))
	if len(tenants.Result) == 0 {
		log.Fatal("no tenant")
	}
	tenant := tenants.Result[0].ID

	var created struct{ ID string }
	must(call("POST", "/api/device-profiles", map[string]any{"deviceProfile": map[string]any{
		"tenantId": tenant, "name": "plant sensor", "region": "EU868", "macVersion": "LORAWAN_1_0_3", "regParamsRevision": "A",
		"adrAlgorithmId": "default", "uplinkInterval": 60, "supportsOtaa": false,
		"abpRx1Delay": 1, "abpRx1DrOffset": 0, "abpRx2Dr": 0, "abpRx2Freq": 869525000,
		"payloadCodecRuntime": "JS", "payloadCodecScript": decoder,
	}}, &created))
	profile := created.ID
	must(call("POST", "/api/applications", map[string]any{"application": map[string]any{"tenantId": tenant, "name": "plant-sensors"}}, &created))
	app := created.ID
	for i, g := range lorakeys.Gateways {
		ok(call("POST", "/api/gateways", map[string]any{"gateway": map[string]any{
			"gatewayId": g, "name": fmt.Sprintf("gateway-%d", i+1), "tenantId": tenant, "statsInterval": 30, "location": map[string]any{},
		}}, nil))
	}
	for n := 1; n <= *devices; n++ {
		d := lorakeys.Dev(n)
		ok(call("POST", "/api/devices", map[string]any{"device": map[string]any{
			"devEui": d.DevEUI, "name": d.Name(), "applicationId": app, "deviceProfileId": profile, "skipFcntCheck": true,
		}}, nil))
		ok(call("POST", "/api/devices/"+d.DevEUI+"/activate", map[string]any{"deviceActivation": map[string]any{
			"devEui": d.DevEUI, "devAddr": d.DevAddr, "appSKey": d.AppSKey,
			"nwkSEncKey": d.NwkSKey, "sNwkSIntKey": d.NwkSKey, "fNwkSIntKey": d.NwkSKey,
		}}, nil))
	}
	log.Printf("application %s: %d gateways, %d sensors", app, len(lorakeys.Gateways), *devices)
}

func call(method, path string, body, out any) error {
	var r io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		r = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, api+path, r)
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s %s: %s %s", method, path, resp.Status, strings.TrimSpace(string(b)))
	}
	if out != nil {
		return json.Unmarshal(b, out)
	}
	return nil
}

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

// ok accepts a setting that is there already.
func ok(err error) {
	if err != nil && !strings.Contains(strings.ToLower(err.Error()), "exist") {
		log.Fatal(err)
	}
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
