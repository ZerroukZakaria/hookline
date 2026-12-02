package delivery

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"syscall"
	"time"
)

// ErrBlockedAddress is returned (wrapped) when a delivery would connect to a
// destination that is not publicly routable.
var ErrBlockedAddress = errors.New("destination address is not allowed")

// Ranges that net/netip's helper methods do not cover.
var blockedPrefixes = mustPrefixes(
	"0.0.0.0/8",     // "this network"
	"100.64.0.0/10", // carrier-grade NAT
	"192.0.0.0/24",  // IETF protocol assignments
	"198.18.0.0/15", // benchmarking
	"240.0.0.0/4",   // reserved, includes the broadcast address
	"64:ff9b::/96",  // NAT64: embeds IPv4 addresses
	"2002::/16",     // 6to4: embeds IPv4 addresses
)

func mustPrefixes(cidrs ...string) []netip.Prefix {
	out := make([]netip.Prefix, 0, len(cidrs))
	for _, c := range cidrs {
		out = append(out, netip.MustParsePrefix(c))
	}
	return out
}

// isBlocked reports whether ip is loopback, private, link-local (which
// includes the cloud metadata address 169.254.169.254), multicast,
// unspecified, or otherwise not a public unicast address.
func isBlocked(ip netip.Addr) bool {
	ip = ip.Unmap().WithZone("")
	if !ip.IsValid() || ip.IsUnspecified() || ip.IsLoopback() || ip.IsPrivate() ||
		ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() ||
		ip.IsInterfaceLocalMulticast() || ip.IsMulticast() {
		return true
	}
	for _, p := range blockedPrefixes {
		if p.Contains(ip) {
			return true
		}
	}
	return false
}

// guardControl is a net.Dialer Control hook. It runs for every connection
// attempt, after DNS resolution, with the numeric destination address, so a
// hostname that resolves to (or is rebound to) an internal address is refused.
func guardControl(_, address string, _ syscall.RawConn) error {
	ap, err := netip.ParseAddrPort(address)
	if err != nil {
		return fmt.Errorf("%w: cannot parse %q", ErrBlockedAddress, address)
	}
	if isBlocked(ap.Addr()) {
		return fmt.Errorf("%w: %s", ErrBlockedAddress, ap.Addr())
	}
	return nil
}

// newTransport builds the HTTP transport used for deliveries. It never uses
// proxy settings from the environment. Unless allowPrivate is set, it refuses
// to connect to non-public addresses.
func newTransport(allowPrivate bool) *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.Proxy = nil
	d := &net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}
	if !allowPrivate {
		d.Control = guardControl
	}
	t.DialContext = d.DialContext
	return t
}
