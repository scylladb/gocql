//go:build unit
// +build unit

package inet

import (
	"bytes"
	"testing"
)

// TestDecArrayOverlappingInput verifies that decoding into a destination array
// whose backing storage overlaps the input slice does not clobber the input
// before it is read.
func TestDecArrayOverlappingInput(t *testing.T) {
	t.Run("Unmarshal4In16", func(t *testing.T) {
		var buf [16]byte
		copy(buf[:], []byte{192, 168, 1, 7})
		if err := Unmarshal(buf[:4], &buf); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		want := [16]byte{192, 168, 1, 7}
		if buf != want {
			t.Fatalf("got %v, want %v", buf, want)
		}
	})

	t.Run("DecArray16SelfAliased4", func(t *testing.T) {
		var buf [16]byte
		copy(buf[:], []byte{10, 0, 0, 1})
		if err := DecArray16(buf[:4], &buf); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		want := [16]byte{10, 0, 0, 1}
		if buf != want {
			t.Fatalf("got %v, want %v", buf, want)
		}
	})

	t.Run("DecArray4InPlace16", func(t *testing.T) {
		// 16-byte IPv4-mapped input: first 10 bytes zero, then ffff, then v4.
		var buf [16]byte
		copy(buf[12:], []byte{172, 16, 0, 9})
		// The destination overlaps the IPv4 tail of the input (bytes 12..15).
		dst := (*[4]byte)(buf[12:16])
		if err := DecArray4(buf[:], dst); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		want := []byte{172, 16, 0, 9}
		if !bytes.Equal(dst[:], want) {
			t.Fatalf("got %v, want %v", dst[:], want)
		}
	})

	t.Run("DecArray4InPlace4", func(t *testing.T) {
		var buf [4]byte
		copy(buf[:], []byte{1, 2, 3, 4})
		if err := DecArray4(buf[:], &buf); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		want := [4]byte{1, 2, 3, 4}
		if buf != want {
			t.Fatalf("got %v, want %v", buf, want)
		}
	})
}
