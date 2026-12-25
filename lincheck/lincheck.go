// Package lincheck decides whether a recorded history is linearizable: whether
// every operation can be placed at one instant between its call and its return
// so that the results match a single, unreplicated map.
//
// It is the Wing & Gong search with Lowe's memoization. Keys are independent,
// so each is checked alone, which keeps the search small.
package lincheck

import (
	"fmt"
	"math"
	"slices"
	"strings"
)

// Pending is the Return of an operation whose outcome was never learned. It may
// have taken effect at any time after its call, or never.
const Pending = math.MaxInt64

type Op struct {
	Client       int
	Kind         string // get, put, delete or cas
	Key          string
	Value        string  // put, cas: the value written
	Expect       *string // cas: nil means "absent"
	Call, Return int64

	// The observed result.
	OK    bool   // cas: whether it matched
	Found bool   // get, delete
	Got   string // get
}

func (o Op) String() string {
	ret := "pending"
	if o.Return != Pending {
		ret = fmt.Sprint(o.Return)
	}
	s := fmt.Sprintf("client %d  [%d, %s]  %s %s", o.Client, o.Call, ret, o.Kind, o.Key)
	switch o.Kind {
	case "get":
		s += fmt.Sprintf(" -> %q found=%v", o.Got, o.Found)
	case "put":
		s += fmt.Sprintf(" %q", o.Value)
	case "delete":
		s += fmt.Sprintf(" -> found=%v", o.Found)
	case "cas":
		want := "absent"
		if o.Expect != nil {
			want = fmt.Sprintf("%q", *o.Expect)
		}
		s += fmt.Sprintf(" %s => %q -> ok=%v", want, o.Value, o.OK)
	}
	return s
}

type state struct {
	exists bool
	value  string
}

// step applies op to the model. It returns false if the observed result is impossible.
func step(s state, o *Op) (state, bool) {
	known := o.Return != Pending
	switch o.Kind {
	case "get":
		return s, o.Found == s.exists && o.Got == s.value
	case "put":
		return state{true, o.Value}, true
	case "delete":
		return state{}, !known || o.Found == s.exists
	case "cas":
		match := s.exists == (o.Expect != nil) && (o.Expect == nil || *o.Expect == s.value)
		if known && o.OK != match {
			return s, false
		}
		if match {
			return state{true, o.Value}, true
		}
		return s, true
	}
	return s, false
}

// Check returns nil if the history is linearizable, or an error that shows the
// operations around the point where no valid order exists.
func Check(history []Op) error {
	byKey := map[string][]Op{}
	for _, o := range history {
		if o.Kind == "get" && o.Return == Pending {
			continue // it returned nothing, so it constrains nothing
		}
		byKey[o.Key] = append(byKey[o.Key], o)
	}
	for key, ops := range byKey {
		slices.SortStableFunc(ops, func(a, b Op) int {
			if a.Call < b.Call {
				return -1
			} else if a.Call > b.Call {
				return 1
			}
			return 0
		})
		c := checker{ops: ops, done: make([]bool, len(ops)), seen: map[string]bool{}}
		if !c.search(0, state{}) {
			lines := []string{fmt.Sprintf("key %q is not linearizable near:", key)}
			for i := max(0, c.deepest-4); i < min(len(ops), c.deepest+6); i++ {
				lines = append(lines, "  "+ops[i].String())
			}
			return fmt.Errorf("%s", strings.Join(lines, "\n"))
		}
	}
	return nil
}

type checker struct {
	ops     []Op // by call time
	done    []bool
	seen    map[string]bool // configurations already proven to be dead ends
	deepest int
}

// search tries every operation that could come next. All ops before lo are done.
func (c *checker) search(lo int, s state) bool {
	for lo < len(c.ops) && c.done[lo] {
		lo++
	}
	c.deepest = max(c.deepest, lo)

	var next []int
	firstReturn, finished := int64(Pending), true
	for i := lo; i < len(c.ops); i++ {
		if c.done[i] {
			continue
		}
		if c.ops[i].Return != Pending {
			finished = false
		}
		if c.ops[i].Call > firstReturn {
			break // something else returned before this one began
		}
		next = append(next, i)
		firstReturn = min(firstReturn, c.ops[i].Return)
	}
	if finished {
		return true
	}
	key := c.key(lo, s)
	if c.seen[key] {
		return false
	}
	for _, i := range next {
		if after, ok := step(s, &c.ops[i]); ok {
			c.done[i] = true
			if c.search(lo, after) {
				return true
			}
			c.done[i] = false
		}
	}
	c.seen[key] = true
	return false
}

func (c *checker) key(lo int, s state) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%d|%v|%s|", lo, s.exists, s.value)
	// Nothing that began after ops[lo] returned can already be done.
	for i := lo; i < len(c.ops) && c.ops[i].Call <= c.ops[lo].Return; i++ {
		if c.done[i] {
			fmt.Fprintf(&b, "%d,", i)
		}
	}
	return b.String()
}
