package bennunats

import (
	"errors"
	"sync/atomic"
)

// Cluster says how the server of this process finds those of the other processes.
type Cluster struct {
	// Name is the cluster's name, the same in every process.
	Name string
	// Listen is this server's address for the other servers, such as "0.0.0.0:6222".
	Listen string
	// Peers lists Listen addresses of other processes; one reachable peer is enough.
	// With a StoreDir it must list all the others, at least two.
	Peers []string
	// Server is this server's own name, such as "app-0", the same after each restart.
	// Only a server with a StoreDir needs one.
	Server string
	// StoreDir is a directory of this server alone, on a disk that outlives the process.
	// With one, the servers of the cluster can hold a RegistryStore.
	StoreDir string
}

// Serve starts a NATS server in this process and returns its only client bus.
//
// The program must import github.com/bilus/bennu-nats/embedded for its effect.
// Closing the bus stops the server.
func Serve(cluster Cluster) (*Bus, error) {
	start := embeddedServer.Load()
	if start == nil {
		return nil, errors.New(`bennunats: serve: no server is registered; add the import _ "github.com/bilus/bennu-nats/embedded"`)
	}
	return (*start)(cluster)
}

// RegisterServer sets the function behind Serve, once; the embedded package calls it.
func RegisterServer(start func(Cluster) (*Bus, error)) {
	if start == nil {
		panic("bennunats: RegisterServer got no function")
	}
	if !embeddedServer.CompareAndSwap(nil, &start) {
		panic("bennunats: RegisterServer called twice")
	}
}

// embeddedServer holds the function that RegisterServer got, nil before its call.
var embeddedServer atomic.Pointer[func(Cluster) (*Bus, error)]
