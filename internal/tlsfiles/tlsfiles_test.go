package tlsfiles

import "testing"

func TestConfigNeedsBothHalvesOfACertificate(t *testing.T) {
	if cfg, err := Config("", "", ""); cfg != nil || err != nil {
		t.Fatalf("no TLS settings gave %v, %v", cfg, err)
	}
	if _, err := Config("", "client.pem", ""); err == nil {
		t.Fatal("a certificate without its key was accepted")
	}
	if _, err := Config("/nonexistent/ca.pem", "", ""); err == nil {
		t.Fatal("a missing CA file was accepted")
	}
}
