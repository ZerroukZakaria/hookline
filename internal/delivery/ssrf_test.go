package delivery

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestIsBlocked(t *testing.T) {
	tests := []struct {
		ip      string
		blocked bool
	}{
		// loopback and unspecified
		{"127.0.0.1", true}, {"127.1.2.3", true}, {"::1", true}, {"0.0.0.0", true}, {"::", true},
		// private
		{"10.0.0.5", true}, {"172.16.0.1", true}, {"172.31.255.255", true}, {"192.168.1.1", true},
		{"fc00::1", true}, {"fd00::1", true},
		// link-local, including the cloud metadata address
		{"169.254.169.254", true}, {"fe80::1", true}, {"fe80::1%eth0", true},
		// carrier-grade NAT, this-network, special-purpose, benchmarking, reserved
		{"100.64.0.1", true}, {"100.127.255.255", true}, {"0.1.2.3", true}, {"192.0.0.8", true},
		{"198.18.0.1", true}, {"198.19.255.255", true}, {"240.0.0.1", true}, {"255.255.255.255", true},
		// multicast
		{"224.0.0.1", true}, {"ff02::1", true},
		// IPv4-mapped IPv6 is judged by the embedded IPv4 address
		{"::ffff:127.0.0.1", true}, {"::ffff:10.0.0.1", true}, {"::ffff:169.254.169.254", true},
		// NAT64 and 6to4 embed IPv4 addresses
		{"64:ff9b::a00:1", true}, {"2002:7f00:1::", true},

		// public addresses and the edges just outside blocked ranges
		{"8.8.8.8", false}, {"1.1.1.1", false}, {"93.184.216.34", false},
		{"2606:4700:4700::1111", false}, {"::ffff:8.8.8.8", false},
		{"172.15.255.255", false}, {"172.32.0.1", false},
		{"100.63.255.255", false}, {"100.128.0.1", false},
		{"198.17.255.255", false}, {"198.20.0.1", false},
	}
	for _, tc := range tests {
		t.Run(tc.ip, func(t *testing.T) {
			ip, err := netip.ParseAddr(tc.ip)
			if err != nil {
				t.Fatal(err)
			}
			if got := isBlocked(ip); got != tc.blocked {
				t.Errorf("isBlocked(%s) = %v, want %v", tc.ip, got, tc.blocked)
			}
		})
	}
}

func TestGuardControl(t *testing.T) {
	tests := []struct {
		addr    string
		blocked bool
	}{
		{"127.0.0.1:80", true},
		{"[::1]:443", true},
		{"10.1.2.3:8080", true},
		{"169.254.169.254:80", true},
		{"garbage", true},
		{"8.8.8.8:443", false},
		{"[2606:4700:4700::1111]:443", false},
	}
	for _, tc := range tests {
		t.Run(tc.addr, func(t *testing.T) {
			err := guardControl("tcp", tc.addr, nil)
			if (err != nil) != tc.blocked {
				t.Fatalf("guardControl(%q) err = %v, want blocked=%v", tc.addr, err, tc.blocked)
			}
			if tc.blocked && !errors.Is(err, ErrBlockedAddress) {
				t.Errorf("guardControl(%q) err = %v, want ErrBlockedAddress", tc.addr, err)
			}
		})
	}
}

func TestSendBlocksPrivateTargetsByDefault(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
	}))
	defer srv.Close()

	s := New(2*time.Second, testPolicy, false)
	s.rand = func() float64 { return 1 }

	targets := map[string]string{
		"loopback ip":                    srv.URL,
		"hostname resolving to loopback": strings.Replace(srv.URL, "127.0.0.1", "localhost", 1),
	}
	for name, target := range targets {
		t.Run(name, func(t *testing.T) {
			res := s.Send(context.Background(), testClaim(target))
			if res.Delivered || res.StatusCode != nil || !strings.Contains(res.Error, "not allowed") {
				t.Fatalf("result = %+v, want a failed attempt mentioning the blocked address", res)
			}
			if res.GiveUp || res.RetryIn != 10*time.Second {
				t.Errorf("a blocked target should be an ordinary failure: %+v", res)
			}
		})
	}
	if n := hits.Load(); n != 0 {
		t.Errorf("the guarded target was contacted %d times, want 0", n)
	}
}

func TestSendAllowsPrivateTargetsWhenConfigured(t *testing.T) {
	srv, _ := capturingServer(t, 200, "ok")
	res := New(2*time.Second, testPolicy, true).Send(context.Background(), testClaim(srv.URL))
	if !res.Delivered {
		t.Errorf("result = %+v, want delivered", res)
	}
}

func TestTransportIgnoresProxyEnvironment(t *testing.T) {
	for _, allow := range []bool{false, true} {
		if newTransport(allow).Proxy != nil {
			t.Errorf("newTransport(%v) uses a proxy function; deliveries must connect directly", allow)
		}
	}
}
