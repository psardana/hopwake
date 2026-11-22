package main

import (
	"crypto/x509"
	"testing"
	"time"
)

func TestOPCUACertNamesTheTap(t *testing.T) {
	c, err := makeOPCUACert(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	x, err := x509.ParseCertificate(c.der)
	if err != nil {
		t.Fatal(err)
	}
	if len(x.URIs) != 1 || x.URIs[0].String() != opcuaAppURI || x.PublicKeyAlgorithm != x509.RSA || len(c.thumbprint()) != 40 {
		t.Fatalf("certificate: %v %v", x.URIs, x.PublicKeyAlgorithm)
	}
}
