package outboundgroup

import (
	"context"
	"errors"
	"github.com/metacubex/mihomo/adapter/outboundgroup/osutil"
	"github.com/metacubex/mihomo/common/callback"
	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/component/profile/cachefile"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/constant/provider"
	"github.com/metacubex/mihomo/log"
	"math/rand"
	"os"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"
)

type selector2 struct {
	*Selector
	inited bool
	mutex  sync.Mutex
	ctx    context.Context
	cancel context.CancelFunc
	kickCh chan struct{}
}

func (s *selector2) init() {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if !s.inited {
		s.inited = true
		go s.checkLoop()
	}

	if s.selected == "" || s.selected == "COMPATIBLE" {
		proxies := s.GetProxies(false)
		if len(proxies) > 0 {
			name := proxies[rand.Intn(len(proxies))].Name()
			s.ForceSet(name)
			log.Infoln("%s init set proxy %s", s.Name(), name)

			//go func() {
			//	s.healthCheck()
			//
			//	alive := make([]C.Proxy, 0)
			//	ok := false
			//	s.mutex.Lock()
			//	defer s.mutex.Unlock()
			//	for _, pxy := range s.GetProxies(false) {
			//		if pxy.Name() == s.selected {
			//			if pxy.AliveForTestUrl(s.testUrl) {
			//				ok = true
			//				break
			//			}
			//		} else if pxy.AliveForTestUrl(s.testUrl) {
			//			alive = append(alive, pxy)
			//		}
			//	}
			//	if !ok && len(alive) > 0 {
			//		name := alive[rand.Intn(len(alive))].Name()
			//		s.ForceSet(name)
			//		log.Infoln("%s reset proxy %q", name, s.Name())
			//	}
			//}()
		}
	}
}

func (s *selector2) DialContext(ctx context.Context, metadata *C.Metadata) (conn C.Conn, err error) {
	s.init()

	pxy := s.selectedProxy(true)
	conn, err = pxy.DialContext(ctx, metadata)
	if err != nil {
		s.onDialFailed(pxy.Type(), err, s.kickCheck)
		return
	}

	conn.AppendToChains(s)

	if N.NeedHandshake(conn) {
		conn = callback.NewFirstWriteCallBackConn(conn, func(e error) {
			if e == nil {
				s.onDialSuccess()
			} else {
				s.onDialFailed(pxy.Type(), e, s.kickCheck)
			}
		})
	}
	return
}

func (s *selector2) ListenPacketContext(ctx context.Context, metadata *C.Metadata) (pc C.PacketConn, err error) {
	s.init()

	pxy := s.selectedProxy(true)
	pc, err = pxy.ListenPacketContext(ctx, metadata)
	if err != nil {
		s.onDialFailed(pxy.Type(), err, s.kickCheck)
		return
	}

	pc.AppendToChains(s)
	return
}

func (s *selector2) SupportUDP() bool {
	s.init()
	return s.Selector.SupportUDP()
}

func (s *selector2) IsL3Protocol(metadata *C.Metadata) bool {
	s.init()
	return s.Selector.IsL3Protocol(metadata)
}

func (s *selector2) ForceSet(name string) {
	s.Selector.ForceSet(name)
	if s.inited {
		s.saveSelected(name)
	} else {
		log.Infoln("%s init set proxy %s", s.Name(), name)
	}
}

func (s *selector2) Unwrap(metadata *C.Metadata, touch bool) C.Proxy {
	s.init()
	return s.Selector.Unwrap(metadata, touch)
}

func (s *selector2) Close() error {
	if s.cancel != nil {
		s.cancel()
	}
	return s.Selector.Close()
}

func (s *selector2) checkLoop() {
	interval := time.Second * 3
	timer := time.NewTimer(interval)
	defer timer.Stop()

	var lastKick time.Time
	var lastName string
	var pxy C.Proxy
	okCount := 0
	failCount := 2
	failTimes := make([]time.Time, 0, 4)

	log.Infoln("%s testUrl: %s", s.Name(), s.testUrl)

	for {
		select {
		case <-s.ctx.Done():
			return
		case <-timer.C:
		case <-s.kickCh:
			okCount = 0
			if d := time.Since(lastKick); d < time.Second*3 {
				timer.Reset(time.Second*3 - d)
				continue
			}
			lastKick = time.Now()
		}

		s.mutex.Lock()
		name := s.selected
		s.mutex.Unlock()

	retry:
		if lastName != "" && name != lastName {
			failCount, okCount = 2, 0
			failTimes = failTimes[:0]
		}
		interval = time.Second * 3

		pxy = nil
		if name != "" {
			proxies := s.GetProxies(false)
			if n := len(proxies); n > 1 {
				for _, p := range proxies {
					if p.Name() == name {
						pxy = p
						break
					}
				}
				if pxy == nil {
					name = proxies[rand.Intn(n)].Name()
					s.mutex.Lock()
					s.ForceSet(name)
					s.mutex.Unlock()
					goto retry
				}
			} else if n == 1 && proxies[0].Name() != name {
				name = proxies[0].Name()
				s.mutex.Lock()
				s.ForceSet(name)
				s.mutex.Unlock()
			}
		}

		if pxy != nil && s.needUrlTest() {
			if err := s.urlTest(pxy); err != nil {
				if s.needSelect(err) && s.needUrlTest() {
					failTimes = s.addFailTime(failTimes)
					failCount++
					okCount = 0
					log.Infoln("%s[%s] urlTest error (count=%d): %v", s.Name(), name, failCount, err)
					if (failCount >= 3 || len(failTimes) >= 4) && s.selectNextProxy(name) {
						interval = time.Second
					}
				} else {
					interval *= 2
				}
			} else {
				if failCount > 0 {
					failCount--
				}
				if failCount == 0 {
					okCount++
					if interval *= time.Duration(okCount); interval > time.Second*30 {
						interval = time.Second * 30
					}
				}
				log.Debugln("%s[%s] urlTest OK (count=%d)", s.Name(), name, failCount)
			}
		}

		lastName = name
		timer.Reset(interval)
	}
}

func (s *selector2) needUrlTest() bool {
	if st := osutil.GetPowerState(); st.IsClamClosed() || st.IsSlept() {
		return false
	}
	return true
}

func (s *selector2) urlTest(pxy C.Proxy) error {
	ctx, cancel := context.WithTimeout(s.ctx, time.Second*2)
	defer cancel()
	_, err := pxy.URLTest(ctx, s.testUrl, nil)
	if err != nil {
		select {
		case <-ctx.Done():
			if errors.Is(err, ctx.Err()) && os.IsTimeout(err) {
				return os.ErrDeadlineExceeded
			}
		default:
		}
	}
	return err
}

func (s *selector2) needSelect(err error) bool {
	if errors.Is(err, syscall.ENETUNREACH) {
		return false
	}
	if strings.Contains(err.Error(), "network is unreachable") {
		return false
	}
	return true
}

func (s *selector2) selectNextProxy(curName string) bool {
	proxies := s.GetProxies(false)
	if len(proxies) == 0 {
		return false
	}
	sort.Slice(proxies, func(i, j int) bool { return proxies[i].Name() < proxies[j].Name() })

	var pxy C.Proxy
	for i, p := range proxies {
		if p.Name() == curName {
			if i < len(proxies)-1 {
				pxy = proxies[i+1]
			}
			break
		}
	}
	if pxy == nil {
		pxy = proxies[0]
	}
	name := pxy.Name()

	s.mutex.Lock()
	prev := s.selected
	s.ForceSet(name)
	s.mutex.Unlock()

	if prev != name {
		log.Infoln("%s reset proxy %s -> %s", s.Name(), prev, name)
		return true
	}
	return false
}

func (s *selector2) kickCheck() {
	select {
	case s.kickCh <- struct{}{}:
	default:
	}
}

func (s *selector2) saveSelected(name string) {
	cachefile.Cache().SetSelected(s.Name(), name)
}

func (s *selector2) addFailTime(times []time.Time) []time.Time {
	now := time.Now()
	rm, size := 0, len(times)
	for i := 0; i < size; i++ {
		if now.Sub(times[i]) > time.Minute*3 {
			rm++
		} else {
			break
		}
	}
	if rm > 0 {
		a := times[:size-rm]
		copy(a, times[rm:])
		times = a
	}
	return append(times, now)
}

func newSelector2(option *GroupCommonOption, providers []provider.ProxyProvider) C.ProxyAdapter {
	osutil.ListenPowerEvent()

	s := &selector2{
		Selector: newSelector(option, providers),
		kickCh:   make(chan struct{}, 1),
	}
	s.ctx, s.cancel = context.WithCancel(context.Background())
	return s
}
