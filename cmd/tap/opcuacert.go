package main

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha1"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"fmt"
	"log"
	"math/big"
	"net/url"
	"os"
	"sync"
	"time"
)

// opcuaAppURI names the tap as an OPC UA application; its certificate
// carries it.
const opcuaAppURI = "urn:hopwake:tap"

// opcuaIdentity is the tap's OPC UA application certificate and key, for
// sessions that sign or encrypt. From TAP_OPCUA_CERT and TAP_OPCUA_KEY (PEM
// files) when set; otherwise made at start, which a server can trust only
// until the tap restarts, so it is for trying things out.
var opcuaIdentity = sync.OnceValues(func() (*opcuaCert, error) {
	certFile, keyFile := os.Getenv("TAP_OPCUA_CERT"), os.Getenv("TAP_OPCUA_KEY")
	if certFile != "" || keyFile != "" {
		pair, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return nil, fmt.Errorf("TAP_OPCUA_CERT and TAP_OPCUA_KEY: %w", err)
		}
		key, ok := pair.PrivateKey.(*rsa.PrivateKey)
		if !ok {
			return nil, fmt.Errorf("TAP_OPCUA_KEY: OPC UA needs an RSA key")
		}
		return &opcuaCert{der: pair.Certificate[0], key: key}, nil
	}
	c, err := makeOPCUACert(time.Now())
	if err != nil {
		return nil, err
	}
	log.Printf("opcua: no TAP_OPCUA_CERT given; made a certificate for this run only (SHA-1 thumbprint %s): a server must trust it again after a restart", c.thumbprint())
	return c, nil
})

type opcuaCert struct {
	der []byte
	key *rsa.PrivateKey
}

func (c *opcuaCert) thumbprint() string {
	sum := sha1.Sum(c.der)
	return hex.EncodeToString(sum[:])
}

// makeOPCUACert makes a self-signed application certificate, as OPC UA
// wants it: RSA 2048, the application URI in its subject alternative names,
// for both client and server authentication.
func makeOPCUACert(now time.Time) (*opcuaCert, error) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return nil, err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 64))
	if err != nil {
		return nil, err
	}
	uri, _ := url.Parse(opcuaAppURI)
	host, _ := os.Hostname()
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: "Hopwake tap", Organization: []string{"Hopwake"}},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.AddDate(1, 0, 0),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment | x509.KeyUsageDataEncipherment | x509.KeyUsageContentCommitment | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		URIs:                  []*url.URL{uri},
		DNSNames:              []string{host},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return nil, err
	}
	return &opcuaCert{der: der, key: key}, nil
}
