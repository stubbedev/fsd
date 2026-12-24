//go:build !fsd_poll && (linux || windows || darwin || freebsd || openbsd || netbsd || dragonfly)

package fsd

type kindBits [lastKind + 1]uint32

func (t *kindBits) mask(kinds kindSet) uint32 {
	var bits uint32
	for k := range kinds.each {
		bits |= t[k]
	}
	return bits
}

func (t *kindBits) kinds(bits uint32) kindSet {
	var kinds kindSet
	for k, kb := range t {
		if bits&kb != 0 {
			kinds |= 1 << k
		}
	}
	return kinds
}

func (t *kindBits) reported() kindSet { return entryKinds | t.kinds(^uint32(0)) }
