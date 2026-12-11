package amqp

import (
	"bytes"
	"reflect"
	"testing"
	"time"
)

func TestRoundTrip(t *testing.T) {
	big := string(bytes.Repeat([]byte("x"), 300))
	cases := []interface{}{
		nil, true, false, uint8(7), int8(-3), uint16(9000), int16(-9000),
		uint32(0), uint32(200), uint32(70000), int32(-5), int32(100000),
		uint64(0), uint64(9), uint64(1 << 40), int64(-1), int64(1 << 40),
		float32(1.5), float64(-2.25), time.UnixMilli(1700000000123).UTC(),
		UUID{1, 2, 3}, []byte("bin"), []byte(big), "héllo", big, Symbol("amqp:accepted:list"),
		[]interface{}{}, []interface{}{uint32(1), "a", nil},
		map[interface{}]interface{}{Symbol("k"): "v", "n": int64(5)},
		Described{uint64(0x24), []interface{}{}},
		Array{Symbol("queue"), Symbol("topic")},
	}
	for _, in := range cases {
		b := Encode(nil, in)
		out, n, err := Decode(b)
		if err != nil || n != len(b) {
			t.Fatalf("%#v: err=%v n=%d len=%d", in, err, n, len(b))
		}
		if !reflect.DeepEqual(in, out) {
			t.Fatalf("round trip\n in  %#v\n out %#v", in, out)
		}
	}
}

func TestBigList(t *testing.T) {
	var in []interface{}
	for i := 0; i < 400; i++ {
		in = append(in, "item")
	}
	out, _, err := Decode(Encode(nil, in))
	if err != nil || len(out.([]interface{})) != 400 {
		t.Fatalf("%v", err)
	}
}

// Hostile input must error, never panic or allocate unboundedly.
func TestMalformed(t *testing.T) {
	for _, b := range [][]byte{
		{}, {0xa1}, {0xa1, 5, 'a'}, {0xd0, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff},
		{0xc0, 3, 200, 0x40}, {0xc1, 3, 1, 0x40}, {0xff}, {0x00, 0x40},
		append(bytes.Repeat([]byte{0x00, 0x40}, 100), 0x40),
	} {
		if _, _, err := Decode(b); err == nil {
			t.Fatalf("%x decoded without error", b)
		}
	}
}

func FuzzDecode(f *testing.F) {
	f.Add(Encode(nil, []interface{}{uint32(1), "a", map[interface{}]interface{}{"k": nil}}))
	f.Fuzz(func(t *testing.T, b []byte) { _, _, _ = Decode(b) })
}
