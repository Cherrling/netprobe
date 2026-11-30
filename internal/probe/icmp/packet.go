package icmp

import (
	"bytes"
	"encoding/binary"
	"net/netip"
)

// Echo payloads contain a random backend nonce and a non-reused 64-bit serial.
// Sequence alone is never an identity, including for quoted ICMP errors.
func echoPacket(dst []byte, ipv4 bool, id uint16, serial uint64, nonce [16]byte) {
	clear(dst)
	if ipv4 {
		dst[0] = 8
	} else {
		dst[0] = 128
	}
	binary.BigEndian.PutUint16(dst[4:6], id)
	binary.BigEndian.PutUint16(dst[6:8], uint16(serial))
	copy(dst[8:24], nonce[:])
	binary.BigEndian.PutUint64(dst[24:32], serial)
	if ipv4 {
		binary.BigEndian.PutUint16(dst[2:4], checksum(dst))
	}
	// Linux ICMPv6 sockets supply the checksum including their selected source IP.
}
func checksum(data []byte) uint16 {
	var sum uint32
	for len(data) >= 2 {
		sum += uint32(binary.BigEndian.Uint16(data))
		data = data[2:]
	}
	if len(data) > 0 {
		sum += uint32(data[0]) << 8
	}
	for sum>>16 != 0 {
		sum = (sum & 0xffff) + (sum >> 16)
	}
	return ^uint16(sum)
}
func stripIPv4(packet []byte) []byte {
	if len(packet) < 20 || packet[0]>>4 != 4 || packet[9] != 1 {
		return nil
	}
	header := int(packet[0]&15) * 4
	if header < 20 || header > len(packet) {
		return nil
	}
	// Fragmented ICMP is reassembled by the kernel before socket delivery.
	return packet[header:]
}
func identity(packet []byte, ipv4, reply bool, id uint16, nonce [16]byte) (uint64, bool) {
	if len(packet) < 32 || packet[1] != 0 {
		return 0, false
	}
	want := byte(128)
	if ipv4 {
		want = 8
	}
	if reply {
		if ipv4 {
			want = 0
		} else {
			want = 129
		}
	}
	if packet[0] != want || binary.BigEndian.Uint16(packet[4:6]) != id || !bytes.Equal(packet[8:24], nonce[:]) {
		return 0, false
	}
	serial := binary.BigEndian.Uint64(packet[24:32])
	if binary.BigEndian.Uint16(packet[6:8]) != uint16(serial) {
		return 0, false
	}
	return serial, true
}
func sameAddress(a, b netip.Addr) bool { return a.IsValid() && b.IsValid() && a.Unmap() == b.Unmap() }
