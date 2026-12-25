// Package kv is the replicated state machine: a key-value map plus the client
// sessions that make retried commands take effect exactly once.
package kv

import "encoding/json"

const (
	Put    = "put"
	Delete = "delete"
	CAS    = "cas"
)

type Command struct {
	Op     string `json:"op"`
	Key    string `json:"key"`
	Value  []byte `json:"value"`
	Expect []byte `json:"expect"` // CAS: the value required now; null means "absent"
	Client string `json:"client"` // with Seq, identifies a retry of the same command
	Seq    uint64 `json:"seq"`
}

type Result struct {
	OK    bool   `json:"ok"` // false when a CAS did not match
	Found bool   `json:"found"`
	Value []byte `json:"value"`
}

type session struct {
	Seq    uint64
	Result Result
}

type Store struct {
	Data     map[string][]byte
	Sessions map[string]session
}

func New() *Store {
	return &Store{Data: map[string][]byte{}, Sessions: map[string]session{}}
}

func (s *Store) Get(key string) Result {
	v, ok := s.Data[key]
	return Result{OK: true, Found: ok, Value: v}
}

// Apply runs one committed log entry. It must be deterministic: every replica
// runs the same entries and has to reach the same state.
func (s *Store) Apply(data []byte) Result {
	var c Command
	if len(data) == 0 || json.Unmarshal(data, &c) != nil {
		return Result{}
	}
	if c.Client != "" {
		if last, ok := s.Sessions[c.Client]; ok && c.Seq <= last.Seq {
			return last.Result
		}
	}
	res := Result{OK: true}
	switch c.Op {
	case Put:
		s.Data[c.Key] = c.Value
	case Delete:
		_, res.Found = s.Data[c.Key]
		delete(s.Data, c.Key)
	case CAS:
		cur, ok := s.Data[c.Key]
		res.OK = ok == (c.Expect != nil) && string(cur) == string(c.Expect)
		if res.OK {
			s.Data[c.Key] = c.Value
		}
	default:
		res.OK = false
	}
	if c.Client != "" {
		s.Sessions[c.Client] = session{c.Seq, res}
	}
	return res
}

func (s *Store) Snapshot() ([]byte, error) { return json.Marshal(s) }

func Restore(data []byte) (*Store, error) {
	s := New()
	if len(data) == 0 {
		return s, nil
	}
	return s, json.Unmarshal(data, s)
}
