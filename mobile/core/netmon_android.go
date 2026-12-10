//go:build android

package driftcore

import (
	"net"
	"strings"
	"sync"

	"tailscale.com/net/netmon"
)

var (
	androidNetMu     sync.RWMutex
	androidIfaces    []netmon.Interface
	androidHookInited bool
)

func initAndroidNetmonHook() {
	androidNetMu.Lock()
	defer androidNetMu.Unlock()
	if androidHookInited {
		return
	}
	androidHookInited = true
	netmon.RegisterInterfaceGetter(func() ([]netmon.Interface, error) {
		androidNetMu.RLock()
		if len(androidIfaces) > 0 {
			cp := make([]netmon.Interface, len(androidIfaces))
			copy(cp, androidIfaces)
			androidNetMu.RUnlock()
			return cp, nil
		}
		androidNetMu.RUnlock()
		// Fallback to stdlib if host has not pushed a snapshot yet.
		raw, err := net.Interfaces()
		if err != nil {
			return nil, err
		}
		out := make([]netmon.Interface, 0, len(raw))
		for i := range raw {
			iface := raw[i]
			out = append(out, netmon.Interface{Interface: &iface})
		}
		return out, nil
	})
}

func applyPlatformNetworkSnapshot(snap NetworkSnapshot) {
	initAndroidNetmonHook()

	if len(snap.Interfaces) > 0 {
		converted := convertNetmonInterfaces(snap.Interfaces)
		androidNetMu.Lock()
		androidIfaces = converted
		androidNetMu.Unlock()
	}
	if snap.DefaultIfName != "" || snap.NetworkChanged {
		netmon.UpdateLastKnownDefaultRouteInterface(strings.TrimSpace(snap.DefaultIfName))
	}
	if snap.DefaultGateway != "" || snap.NetworkChanged {
		netmon.UpdateLastKnownDefaultGateway(strings.TrimSpace(snap.DefaultGateway))
	}
}

func convertNetmonInterfaces(dtos []NetworkInterfaceDTO) []netmon.Interface {
	out := make([]netmon.Interface, 0, len(dtos))
	for i, d := range dtos {
		name := strings.TrimSpace(d.Name)
		if name == "" {
			continue
		}
		idx := d.Index
		if idx <= 0 {
			idx = i + 1
		}
		mtu := d.MTU
		if mtu <= 0 {
			mtu = 1500
		}
		var flags net.Flags
		if d.IsUp {
			flags |= net.FlagUp | net.FlagRunning
		}
		if d.Loopback {
			flags |= net.FlagLoopback
		}
		if d.Multicast {
			flags |= net.FlagMulticast
		}
		addrs := make([]net.Addr, 0, len(d.Addrs))
		for _, raw := range d.Addrs {
			raw = strings.TrimSpace(raw)
			if raw == "" {
				continue
			}
			if ip, ipNet, err := net.ParseCIDR(raw); err == nil && ip != nil {
				addrs = append(addrs, &net.IPNet{IP: ip, Mask: ipNet.Mask})
				continue
			}
			if ip := net.ParseIP(raw); ip != nil {
				mask := net.CIDRMask(128, 128)
				if v4 := ip.To4(); v4 != nil {
					ip = v4
					mask = net.CIDRMask(24, 32)
				}
				addrs = append(addrs, &net.IPNet{IP: ip, Mask: mask})
			}
		}
		ni := &net.Interface{
			Index: idx,
			MTU:   mtu,
			Name:  name,
			Flags: flags,
		}
		out = append(out, netmon.Interface{
			Interface: ni,
			AltAddrs:  addrs,
		})
	}
	return out
}
