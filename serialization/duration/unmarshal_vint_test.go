package duration

import (
	"math"
	"testing"
	"time"
)

func TestDecVint32(t *testing.T) {
	for i := int32(math.MaxInt32); i != 1; i = i / 2 {
		testDec32(t, i)
		testDec32(t, -i-1)
	}
}

func TestDecVint64(t *testing.T) {
	for i := int64(math.MaxInt64); i != 1; i = i / 2 {
		testDec64(t, i)
		testDec64(t, -i-1)
	}
}

func testDec32(t *testing.T, expected int32) {
	t.Helper()
	// appending one byte is necessary because the `decVint32` function looks at the length of the data for the next vint len read.
	data := append(genVintData(int64(expected)), 0)

	vint, read := decVint32(data, 0)
	if read == 0 {
		t.Fatalf("decVint32 function can`t read vint data: value %d, data %b", expected, data)
	}

	received := decZigZag32(vint)
	if expected != received {
		t.Fatalf("\nexpected:%d\nreceived:%d\ndata:%b", expected, received, data)
	}
}

func testDec64(t *testing.T, expected int64) {
	t.Helper()
	data := genVintData(int64(expected))

	vint, read := decVint64(data, 0)
	if read == 0 {
		t.Fatalf("decVint64 function can`t read vint data: value %d, data %b", expected, data)
	}

	received := decZigZag64(vint)
	if expected != received {
		t.Fatalf("\nexpected:%d\nreceived:%d\ndata:%b", expected, received, data)
	}
}

func TestDecodeErrorPreservesDestination(t *testing.T) {
	before := Duration{Months: 1, Days: 2, Nanoseconds: 3}
	for _, tc := range []struct {
		data []byte
		err  error
	}{
		{[]byte{0, 0, 0, 0}, errBrokenData},
		{[]byte{1, 2, 0}, errInvalidSign},
	} {
		got := before
		if err := DecDuration(tc.data, &got); err != tc.err || got != before {
			t.Errorf("DecDuration(%v): got (%v, %v), want (%v, %v)", tc.data, got, err, before, tc.err)
		}
	}

	broken := []byte{0, 0, 0xff}
	nanos := int64(42)
	if err := DecInt64(broken, &nanos); err != errBrokenData || nanos != 42 {
		t.Errorf("DecInt64: got (%d, %v), want (42, %v)", nanos, err, errBrokenData)
	}
	elapsed := time.Second
	if err := DecDur(broken, &elapsed); err != errBrokenData || elapsed != time.Second {
		t.Errorf("DecDur: got (%v, %v), want (1s, %v)", elapsed, err, errBrokenData)
	}

	// Adding one day to the largest nanosecond count overflows int64.
	overflow := append([]byte{0, 2}, genVintData(math.MaxInt64)...)
	nanos = 42
	if err := DecInt64(overflow, &nanos); err == nil || nanos != 42 {
		t.Errorf("DecInt64 overflow: got (%d, %v), want unchanged destination and error", nanos, err)
	}
}
