package yggsync

import (
	"crypto/ed25519"
	"net/netip"
)

// yggdrasil is where the addresses of Yggdrasil's nodes are.
var yggdrasil = netip.MustParsePrefix("200::/8")

// parse is a node's address written the one way.
func parse(address string) (string, bool) {
	ip, err := netip.ParseAddr(address)
	if err != nil || ip.Zone() != "" || !yggdrasil.Contains(ip) {
		return "", false
	}
	return ip.String(), true
}

// AddressOf is the address of the Yggdrasil node with that key: 02, the
// number of the leading ones in the key inverted, and the bits after them and
// the zero that ends them.
func AddressOf(key ed25519.PublicKey) string {
	if len(key) != ed25519.PublicKeySize {
		return ""
	}
	bit := func(i int) byte { return ^key[i/8] >> (7 - i%8) & 1 }
	ones := 0
	for ones < 255 && bit(ones) == 1 {
		ones++
	}
	a := [16]byte{2, byte(ones)}
	for i, from := 0, ones+1; i < 14*8 && from+i < 8*len(key); i++ {
		a[2+i/8] |= bit(from+i) << (7 - i%8)
	}
	return netip.AddrFrom16(a).String()
}
