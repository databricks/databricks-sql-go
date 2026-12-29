package decimalfmt

import (
	"math"
	"math/big"
	"math/rand"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/decimal128"
)

func TestHighPrecisionParity(t *testing.T) {
	rng := rand.New(rand.NewSource(42)) //nolint:gosec // deterministic test inputs
	cases := []decimal128.Num{
		decimal128.New(1, 0),
		decimal128.New(-2, math.MaxUint64),
		decimal128.New(math.MaxInt64, math.MaxUint64),
		decimal128.New(math.MinInt64, 0),
		decimal128.New(0, math.MaxUint64),
	}
	// Exercise the split boundary and the zero-padded low chunk explicitly.
	for _, v := range []string{"100000000000000000000", "100000000000000000001", "100000000000000000009", "99999999999999999999999999999999999999"} {
		n, ok := new(big.Int).SetString(v, 10)
		if !ok {
			t.Fatal("invalid fixture")
		}
		cases = append(cases, decimal128.FromBigInt(n), decimal128.FromBigInt(n.Neg(n)))
	}
	for i := 0; i < 10000; i++ {
		cases = append(cases, decimal128.New(int64(rng.Uint64()), rng.Uint64()))
	}
	for _, n := range cases {
		for _, sc := range []int32{-1, 0, 1, 17, 19, 20, 38} {
			want := exactStringOracle(n, sc)
			if got := ExactString(n, sc); got != want {
				t.Fatalf("high=%d low=%d scale=%d: got %q want %q", n.HighBits(), n.LowBits(), sc, got, want)
			}
			var buf [64]byte
			copy(buf[:], "PFX|")
			if got := string(Append(buf[:4], n, sc)); got != "PFX|"+want {
				t.Fatalf("Append: got %q want prefix and %q", got, want)
			}
		}
	}
}

func BenchmarkHighPrecisionFormat(b *testing.B) {
	cases := []struct {
		name  string
		num   decimal128.Num
		scale int32
	}{
		{"uint64_control", decimal128.FromI64(1999), 2},
		{"first_wide", decimal128.New(1, 0), 4},
		{"wide_positive", decimal128.New(0x102030405060708, 0x1020304050607080), 18},
		{"wide_negative", decimal128.New(-0x102030405060708, 0x1020304050607080), 18},
		{"largest_128", decimal128.New(math.MaxInt64, math.MaxUint64), 38},
	}
	for _, c := range cases {
		b.Run(c.name+"/String", func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				benchSink = ExactString(c.num, c.scale)
			}
		})
		b.Run(c.name+"/Append", func(b *testing.B) {
			buf := make([]byte, 0, 64)
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				buf = Append(buf[:0], c.num, c.scale)
			}
			_ = buf
		})
	}
}

// A reused buffer must not allocate even when the input needs both 64-bit words.
func TestHighPrecisionAppendAllocations(t *testing.T) {
	for _, n := range []decimal128.Num{
		decimal128.New(1, 0),
		decimal128.New(math.MaxInt64, math.MaxUint64),
		decimal128.New(math.MinInt64, 0),
	} {
		var buf [64]byte
		if got := testing.AllocsPerRun(100, func() {
			_ = Append(buf[:0], n, 38)
		}); got != 0 {
			t.Errorf("wide decimal allocated %g times, want zero", got)
		}
	}
}
