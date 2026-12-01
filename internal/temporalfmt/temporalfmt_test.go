package temporalfmt

import (
	"testing"
	"time"
)

func TestAppendDateExtendedYears(t *testing.T) {
	for _, testCase := range []struct {
		name string
		year int
		want string
	}{
		{"bc", -2015, `"-2015-01-01"`},
		{"five_digit", 10000, `"10000-01-01"`},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			value := time.Date(testCase.year, 1, 1, 0, 0, 0, 0, time.UTC)
			if got := string(AppendDate(nil, value)); got != testCase.want {
				t.Fatalf("got %q, want %q", got, testCase.want)
			}
		})
	}
}

func TestAppendTemporal(testState *testing.T) {
	for _, testCase := range []struct {
		name      string
		value     time.Time
		date, ntz string
	}{
		{"fraction", time.Date(2024, 6, 15, 9, 15, 0, 123456000, time.UTC), `"2024-06-15"`, `"2024-06-15 09:15:00.123456"`},
		{"whole_second", time.Unix(0, 0).UTC(), `"1970-01-01"`, `"1970-01-01 00:00:00"`},
		{"trim_fraction", time.Unix(0, 123400000).UTC(), `"1970-01-01"`, `"1970-01-01 00:00:00.1234"`},
		{"pre_epoch", time.Date(1969, 12, 31, 23, 59, 59, 999999000, time.UTC), `"1969-12-31"`, `"1969-12-31 23:59:59.999999"`},
		{"non_utc", time.Date(2024, 6, 15, 23, 15, 0, 123456000, time.FixedZone("west", -8*60*60)), `"2024-06-16"`, `"2024-06-16 07:15:00.123456"`},
	} {
		testState.Run(testCase.name, func(testState *testing.T) {
			for _, formatter := range []struct {
				name   string
				append func([]byte, time.Time) []byte
				want   string
			}{
				{"date", AppendDate, testCase.date},
				{"ntz", AppendNTZ, testCase.ntz},
			} {
				testState.Run(formatter.name, func(testState *testing.T) {
					var scratch [128]byte
					prefix := append(scratch[:0], "prefix|"...)
					if got := string(formatter.append(prefix, testCase.value)); got != "prefix|"+formatter.want {
						testState.Fatalf("got %q, want %q", got, "prefix|"+formatter.want)
					}
				})
			}
		})
	}
}
