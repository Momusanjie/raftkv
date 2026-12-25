package lincheck

import "testing"

func str(s string) *string { return &s }

func TestCheck(t *testing.T) {
	put := func(v string, call, ret int64) Op {
		return Op{Kind: "put", Key: "k", Value: v, Call: call, Return: ret, OK: true}
	}
	get := func(v string, call, ret int64) Op {
		return Op{Kind: "get", Key: "k", Got: v, Found: v != "", Call: call, Return: ret}
	}
	cas := func(from, to string, ok bool, call, ret int64) Op {
		return Op{Kind: "cas", Key: "k", Expect: str(from), Value: to, OK: ok, Call: call, Return: ret}
	}
	tests := []struct {
		name string
		ops  []Op
		ok   bool
	}{
		{"sequential", []Op{put("a", 1, 2), get("a", 3, 4)}, true},
		{"stale read", []Op{put("a", 1, 2), put("b", 3, 4), get("a", 5, 6)}, false},
		{"lost write", []Op{put("a", 1, 2), get("", 3, 4)}, false},
		{"concurrent read sees either", []Op{put("a", 1, 2), put("b", 3, 9), get("a", 4, 5), get("b", 6, 7)}, true},
		{"reads go backwards", []Op{put("a", 1, 2), put("b", 3, 9), get("b", 4, 5), get("a", 6, 7)}, false},
		{"pending write took effect", []Op{put("a", 1, Pending), get("", 2, 3), get("a", 4, 5)}, true},
		{"pending write never did", []Op{put("a", 1, Pending), get("", 2, 3)}, true},
		{"pending write undone", []Op{put("a", 1, Pending), get("a", 2, 3), get("", 4, 5)}, false},
		{"two CAS both win", []Op{put("a", 1, 2), cas("a", "b", true, 3, 6), cas("a", "c", true, 4, 7)}, false},
		{"one CAS wins", []Op{put("a", 1, 2), cas("a", "b", true, 3, 6), cas("a", "c", false, 4, 7)}, true},
		{"write applied twice", []Op{put("a", 1, 9), put("b", 2, 3), get("a", 4, 5), get("b", 6, 7), get("a", 8, 9)}, false},
	}
	for _, tt := range tests {
		if err := Check(tt.ops); (err == nil) != tt.ok {
			t.Errorf("%s: linearizable = %v, want %v (%v)", tt.name, err == nil, tt.ok, err)
		}
	}
}
