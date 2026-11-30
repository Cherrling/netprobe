package icmp

import (
	"encoding/binary"
	"testing"
)

func TestEchoIdentityAndChecksum(t *testing.T) {
	nonce := [16]byte{1, 2, 3, 4}
	for _, ipv4 := range []bool{true, false} {
		packet := make([]byte, 65)
		echoPacket(packet, ipv4, 123, 65537, nonce)
		if ipv4 && checksum(packet) != 0 {
			t.Fatal("invalid checksum")
		}
		if serial, ok := identity(packet, ipv4, false, 123, nonce); !ok || serial != 65537 {
			t.Fatal("identity lost at sequence wrap")
		}
		if binary.BigEndian.Uint16(packet[6:8]) != 1 {
			t.Fatal("sequence did not wrap")
		}
		for _, mutate := range []func([]byte){func(p []byte) { p[0]++ }, func(p []byte) { p[1]++ }, func(p []byte) { p[4]++ }, func(p []byte) { p[6]++ }, func(p []byte) { p[8]++ }} {
			bad := append([]byte{}, packet...)
			mutate(bad)
			if _, ok := identity(bad, ipv4, false, 123, nonce); ok {
				t.Fatal("foreign packet accepted")
			}
		}
		for n := 0; n < 32; n++ {
			if _, ok := identity(packet[:n], ipv4, false, 123, nonce); ok {
				t.Fatal("short quote accepted")
			}
		}
	}
}
func TestIPv4HeaderBounds(t *testing.T) {
	for _, p := range [][]byte{nil, make([]byte, 19), {0x4f}, make([]byte, 32)} {
		if stripIPv4(p) != nil {
			t.Fatal("invalid header accepted")
		}
	}
	p := make([]byte, 32)
	p[0] = 0x46
	p[9] = 1
	if len(stripIPv4(p)) != 8 {
		t.Fatal("options length ignored")
	}
	p[0] = 0x44
	if stripIPv4(p) != nil {
		t.Fatal("short IHL accepted")
	}
}
func FuzzPackets(f *testing.F) {
	f.Add([]byte{8, 0, 0, 0})
	p := make([]byte, 64)
	echoPacket(p, true, 1, 1, [16]byte{})
	f.Add(p)
	f.Fuzz(func(t *testing.T, p []byte) {
		if len(p) > 65536 {
			return
		}
		checksum(p)
		stripIPv4(p)
		identity(p, true, true, 1, [16]byte{})
		identity(p, false, false, 1, [16]byte{})
	})
}
