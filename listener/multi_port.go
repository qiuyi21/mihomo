package listener

import (
	"net"
	"slices"
	"strconv"
	"sync"

	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/listener/http"
	"github.com/metacubex/mihomo/listener/mixed"
	"github.com/metacubex/mihomo/listener/socks"
	"github.com/metacubex/mihomo/log"
)

// ExtraPorts holds additional ports beyond the primary port for HTTP, SOCKS, and Mixed listeners.
type ExtraPorts struct {
	HTTP  []int `json:"-"`
	Socks []int `json:"-"`
	Mixed []int `json:"-"`
}

var (
	extraPortsMux  sync.RWMutex
	lastExtraPorts ExtraPorts

	extraHTTPMux       sync.Mutex
	extraHTTPListeners = map[string]*http.Listener{}

	extraSocksMux          sync.Mutex
	extraSocksListeners    = map[string]*socks.Listener{}
	extraSocksUDPListeners = map[string]*socks.UDPListener{}

	extraMixedMux          sync.Mutex
	extraMixedListeners    = map[string]*mixed.Listener{}
	extraMixedUDPListeners = map[string]*socks.UDPListener{}
)

// GetExtraPorts returns a copy of the currently configured extra ports.
func GetExtraPorts() ExtraPorts {
	extraPortsMux.RLock()
	defer extraPortsMux.RUnlock()

	return ExtraPorts{
		HTTP:  slices.Clone(lastExtraPorts.HTTP),
		Socks: slices.Clone(lastExtraPorts.Socks),
		Mixed: slices.Clone(lastExtraPorts.Mixed),
	}
}

// ReCreateExtraPorts reconciles all extra HTTP, SOCKS, and Mixed listeners incrementally.
func ReCreateExtraPorts(extra ExtraPorts, tunnel C.Tunnel) {
	extraPortsMux.Lock()
	lastExtraPorts = ExtraPorts{
		HTTP:  slices.Clone(extra.HTTP),
		Socks: slices.Clone(extra.Socks),
		Mixed: slices.Clone(extra.Mixed),
	}
	extraPortsMux.Unlock()

	reCreateExtraHTTP(extra.HTTP, tunnel)
	reCreateExtraSocks(extra.Socks, tunnel)
	reCreateExtraMixed(extra.Mixed, tunnel)
}

// ReleaseConflictingExtraPorts closes and removes any extra listeners whose port
// conflicts with any target primary port before primary listeners are recreated.
func ReleaseConflictingExtraPorts(httpPort, socksPort, mixedPort int) {
	conflictPorts := map[int]struct{}{}
	for _, p := range []int{httpPort, socksPort, mixedPort} {
		if p > 0 {
			conflictPorts[p] = struct{}{}
		}
	}
	if len(conflictPorts) == 0 {
		return
	}

	extraPortsMux.Lock()
	lastExtraPorts.HTTP = removePorts(lastExtraPorts.HTTP, conflictPorts)
	lastExtraPorts.Socks = removePorts(lastExtraPorts.Socks, conflictPorts)
	lastExtraPorts.Mixed = removePorts(lastExtraPorts.Mixed, conflictPorts)
	extraPortsMux.Unlock()

	extraHTTPMux.Lock()
	for addr, l := range extraHTTPListeners {
		if addrMatchesAnyPort(addr, conflictPorts) {
			_ = l.Close()
			delete(extraHTTPListeners, addr)
		}
	}
	extraHTTPMux.Unlock()

	extraSocksMux.Lock()
	for addr, l := range extraSocksListeners {
		if addrMatchesAnyPort(addr, conflictPorts) {
			_ = l.Close()
			delete(extraSocksListeners, addr)
		}
	}
	for addr, l := range extraSocksUDPListeners {
		if addrMatchesAnyPort(addr, conflictPorts) {
			_ = l.Close()
			delete(extraSocksUDPListeners, addr)
		}
	}
	extraSocksMux.Unlock()

	extraMixedMux.Lock()
	for addr, l := range extraMixedListeners {
		if addrMatchesAnyPort(addr, conflictPorts) {
			_ = l.Close()
			delete(extraMixedListeners, addr)
		}
	}
	for addr, l := range extraMixedUDPListeners {
		if addrMatchesAnyPort(addr, conflictPorts) {
			_ = l.Close()
			delete(extraMixedUDPListeners, addr)
		}
	}
	extraMixedMux.Unlock()
}

func reCreateExtraHTTP(ports []int, tunnel C.Tunnel) {
	httpMux.Lock()
	primaryAddr := ""
	if httpListener != nil {
		primaryAddr = httpListener.RawAddress()
	}
	httpMux.Unlock()

	targetSet, orderedAddrs := buildExtraTargetAddrs(ports, primaryAddr)

	extraHTTPMux.Lock()
	defer extraHTTPMux.Unlock()

	for addr, l := range extraHTTPListeners {
		if _, keep := targetSet[addr]; !keep {
			_ = l.Close()
			delete(extraHTTPListeners, addr)
		}
	}

	for _, addr := range orderedAddrs {
		if _, exists := extraHTTPListeners[addr]; exists {
			continue
		}
		l, err := http.New(addr, tunnel)
		if err != nil {
			log.Errorln("Start HTTP server error: %s", err.Error())
			continue
		}
		extraHTTPListeners[addr] = l
		log.Infoln("HTTP proxy listening at: %s", l.Address())
	}
}

func reCreateExtraSocks(ports []int, tunnel C.Tunnel) {
	socksMux.Lock()
	primaryAddr := ""
	if socksListener != nil {
		primaryAddr = socksListener.RawAddress()
	}
	socksMux.Unlock()

	targetSet, orderedAddrs := buildExtraTargetAddrs(ports, primaryAddr)

	extraSocksMux.Lock()
	defer extraSocksMux.Unlock()

	for addr, l := range extraSocksListeners {
		if _, keep := targetSet[addr]; !keep {
			_ = l.Close()
			delete(extraSocksListeners, addr)
		}
	}
	for addr, l := range extraSocksUDPListeners {
		if _, keep := targetSet[addr]; !keep {
			_ = l.Close()
			delete(extraSocksUDPListeners, addr)
		}
	}

	for _, addr := range orderedAddrs {
		_, hasTCP := extraSocksListeners[addr]
		_, hasUDP := extraSocksUDPListeners[addr]
		if hasTCP && hasUDP {
			continue
		}
		if hasTCP {
			_ = extraSocksListeners[addr].Close()
			delete(extraSocksListeners, addr)
		}
		if hasUDP {
			_ = extraSocksUDPListeners[addr].Close()
			delete(extraSocksUDPListeners, addr)
		}

		tcpListener, err := socks.New(addr, tunnel)
		if err != nil {
			log.Errorln("Start SOCKS server error: %s", err.Error())
			continue
		}
		udpListener, err := socks.NewUDP(addr, tunnel)
		if err != nil {
			_ = tcpListener.Close()
			log.Errorln("Start SOCKS server error: %s", err.Error())
			continue
		}
		extraSocksListeners[addr] = tcpListener
		extraSocksUDPListeners[addr] = udpListener
		log.Infoln("SOCKS proxy listening at: %s", tcpListener.Address())
	}
}

func reCreateExtraMixed(ports []int, tunnel C.Tunnel) {
	mixedMux.Lock()
	primaryAddr := ""
	if mixedListener != nil {
		primaryAddr = mixedListener.RawAddress()
	}
	mixedMux.Unlock()

	targetSet, orderedAddrs := buildExtraTargetAddrs(ports, primaryAddr)

	extraMixedMux.Lock()
	defer extraMixedMux.Unlock()

	for addr, l := range extraMixedListeners {
		if _, keep := targetSet[addr]; !keep {
			_ = l.Close()
			delete(extraMixedListeners, addr)
		}
	}
	for addr, l := range extraMixedUDPListeners {
		if _, keep := targetSet[addr]; !keep {
			_ = l.Close()
			delete(extraMixedUDPListeners, addr)
		}
	}

	for _, addr := range orderedAddrs {
		_, hasTCP := extraMixedListeners[addr]
		_, hasUDP := extraMixedUDPListeners[addr]
		if hasTCP && hasUDP {
			continue
		}
		if hasTCP {
			_ = extraMixedListeners[addr].Close()
			delete(extraMixedListeners, addr)
		}
		if hasUDP {
			_ = extraMixedUDPListeners[addr].Close()
			delete(extraMixedUDPListeners, addr)
		}

		tcpListener, err := mixed.New(addr, tunnel)
		if err != nil {
			log.Errorln("Start Mixed(http+socks) server error: %s", err.Error())
			continue
		}
		udpListener, err := socks.NewUDP(addr, tunnel)
		if err != nil {
			_ = tcpListener.Close()
			log.Errorln("Start Mixed(http+socks) server error: %s", err.Error())
			continue
		}
		extraMixedListeners[addr] = tcpListener
		extraMixedUDPListeners[addr] = udpListener
		log.Infoln("Mixed(http+socks) proxy listening at: %s", tcpListener.Address())
	}
}

func buildExtraTargetAddrs(ports []int, primaryAddr string) (map[string]struct{}, []string) {
	targetSet := make(map[string]struct{}, len(ports))
	ordered := make([]string, 0, len(ports))

	for _, port := range ports {
		if port <= 0 {
			continue
		}
		addr := genAddr(bindAddress, port, allowLan)
		if portIsZero(addr) || addr == primaryAddr {
			continue
		}
		if _, dup := targetSet[addr]; dup {
			continue
		}
		targetSet[addr] = struct{}{}
		ordered = append(ordered, addr)
	}

	return targetSet, ordered
}

func addrMatchesAnyPort(addr string, ports map[int]struct{}) bool {
	_, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	p, err := strconv.Atoi(portStr)
	if err != nil {
		return false
	}
	_, ok := ports[p]
	return ok
}

func removePorts(ports []int, targets map[int]struct{}) []int {
	if len(targets) == 0 || len(ports) == 0 {
		return ports
	}
	result := ports[:0]
	for _, p := range ports {
		if _, remove := targets[p]; !remove {
			result = append(result, p)
		}
	}
	if len(result) == 0 {
		return nil
	}
	return result
}
