package action

import "testing"

func TestGetIntValue(t *testing.T) {
	for _, tc := range []struct {
		value string
		def   int
		want  int
	}{
		{"", 7, 7},
		{"4096", 1, 4096},
		{"1000", 1, 1000},
		{"-3", 1, -3},
		{"abc", 5, 5},
	} {
		if got := getIntValue(tc.value, tc.def); got != tc.want {
			t.Errorf("getIntValue(%q, %d) = %d, want %d", tc.value, tc.def, got, tc.want)
		}
	}
}
