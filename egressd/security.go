package main

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"strings"
)

func validateDestination(host string, port int, limits LimitsConfig) error {
	if host == "" {
		return fmt.Errorf("empty destination host")
	}
	if port <= 0 || port > 65535 {
		return fmt.Errorf("invalid destination port %d", port)
	}
	if len(limits.AllowPorts) > 0 {
		allowed := false
		for _, p := range limits.AllowPorts {
			if p == port {
				allowed = true
				break
			}
		}
		if !allowed {
			return fmt.Errorf("destination port %d is not allowed", port)
		}
	}

	trimmed := strings.Trim(host, "[]")
	if strings.EqualFold(trimmed, "localhost") && limits.DenyLoopbackIPs {
		return fmt.Errorf("loopback destination is denied")
	}
	addr, err := netip.ParseAddr(trimmed)
	if err == nil {
		return validateAddr(addr, limits)
	}
	return nil
}

func validateUDPDestination(host string, port int, limits LimitsConfig) error {
	if len(limits.UDPAllowPorts) == 0 {
		return fmt.Errorf("udp destination ports are not configured")
	}
	udpLimits := limits
	udpLimits.AllowPorts = limits.UDPAllowPorts
	return validateDestination(host, port, udpLimits)
}

func validateAddr(addr netip.Addr, limits LimitsConfig) error {
	if limits.DenyLoopbackIPs && addr.IsLoopback() {
		return fmt.Errorf("loopback destination is denied")
	}
	if limits.DenyPrivateIPs && addr.IsPrivate() {
		return fmt.Errorf("private destination is denied")
	}
	if limits.DenyLinkLocalIPs && addr.IsLinkLocalUnicast() {
		return fmt.Errorf("link-local destination is denied")
	}
	return nil
}

func resolveAndValidateRunnerDestination(host string, limits LimitsConfig) error {
	_, err := resolveDialAddress(context.Background(), host, 0, limits)
	return err
}

// resolveDialAddress prevents DNS TOCTOU: domains are resolved once, every
// returned IP is policy-checked, and the TCP dial target is the selected checked
// IP address rather than the original hostname.
func resolveDialAddress(ctx context.Context, host string, port int, limits LimitsConfig) (string, error) {
	trimmed := strings.Trim(host, "[]")
	if addr, err := netip.ParseAddr(trimmed); err == nil {
		if err := validateAddr(addr, limits); err != nil {
			return "", err
		}
		if port <= 0 {
			return addr.String(), nil
		}
		return net.JoinHostPort(addr.String(), strconv.Itoa(port)), nil
	}
	if strings.EqualFold(trimmed, "localhost") && limits.DenyLoopbackIPs {
		return "", fmt.Errorf("loopback destination is denied")
	}
	ips, err := net.DefaultResolver.LookupIPAddr(ctx, trimmed)
	if err != nil {
		return "", err
	}
	if len(ips) == 0 {
		return "", fmt.Errorf("domain resolved to no addresses")
	}
	var selected netip.Addr
	for _, ip := range ips {
		addr, ok := netip.AddrFromSlice(ip.IP)
		if !ok {
			continue
		}
		addr = addr.Unmap()
		if err := validateAddr(addr, limits); err != nil {
			return "", err
		}
		if !selected.IsValid() {
			selected = addr
		}
	}
	if !selected.IsValid() {
		return "", fmt.Errorf("domain resolved to no usable addresses")
	}
	if port <= 0 {
		return selected.String(), nil
	}
	return net.JoinHostPort(selected.String(), strconv.Itoa(port)), nil
}

func resolveUDPAddr(ctx context.Context, host string, port int, limits LimitsConfig) (*net.UDPAddr, error) {
	if err := validateUDPDestination(host, port, limits); err != nil {
		return nil, err
	}
	dialAddress, err := resolveDialAddress(ctx, host, port, limits)
	if err != nil {
		return nil, err
	}
	// dialAddress is already an IP literal produced by resolveDialAddress, so
	// ResolveUDPAddr will not perform a second DNS lookup.
	return net.ResolveUDPAddr("udp", dialAddress)
}

func hostPort(host string, port int) string {
	return net.JoinHostPort(host, strconv.Itoa(port))
}
