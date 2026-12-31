// Package withoutserver_test checks bennunats in a program that leaves out the embedded package.
package withoutserver_test

import (
	"strings"
	"testing"

	bennunats "github.com/bilus/bennu-nats"
)

func TestServe_errorWithoutEmbeddedImport(t *testing.T) {
	bus, err := bennunats.Serve(bennunats.Cluster{Name: "test", Listen: "127.0.0.1:6222", Peers: nil, Server: "", StoreDir: ""})
	if err == nil {
		bus.Close()
		t.Fatal("Serve without the embedded package returned no error")
	}
	if want := `import _ "github.com/bilus/bennu-nats/embedded"`; !strings.Contains(err.Error(), want) {
		t.Fatalf("Serve = %v; want an error with %q", err, want)
	}
}
