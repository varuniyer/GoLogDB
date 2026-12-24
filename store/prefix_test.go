package store

import "testing"

// A prefix that ends in a byte that is not valid UTF-8 selects its own keys alone.
func TestPrefixEndingInAHighByte(t *testing.T) {
	for prefix, end := range map[string]string{"k\x80": "k\x81", "k\x80\xff": "k\x81", "k\xfe": "k\xff", "k\xff\xff": "l"} {
		if got, bounded := prefixEnd(prefix); !bounded || got != end {
			t.Errorf("prefixEnd(%q) = %q, %v, want %q", prefix, got, bounded, end)
		}
	}
	if _, bounded := prefixEnd("\xff"); bounded {
		t.Error("a prefix of 0xff bytes is bounded")
	}
}
