// Package client talks to a cluster. It finds the leader, retries through
// failures, and numbers its writes so that a retry never applies twice.
package client

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/Momusanjie/raftkv/kv"
)

// Client sends one operation at a time. Give each goroutine its own.
type Client struct {
	addrs  []string
	target int
	id     string
	seq    uint64
	http   *http.Client
}

func New(addrs []string, start int) *Client {
	return &Client{
		addrs: addrs, target: start % len(addrs), id: rand.Text(),
		http: &http.Client{
			Timeout:   2 * time.Second,
			Transport: &http.Transport{MaxIdleConnsPerHost: 4, IdleConnTimeout: 30 * time.Second},
		},
	}
}

func (c *Client) Get(ctx context.Context, key string) (value []byte, found bool, err error) {
	res, err := c.do(ctx, http.MethodGet, "/kv/", key, nil)
	return res.Value, res.Found, err
}

func (c *Client) Put(ctx context.Context, key string, value []byte) error {
	_, err := c.do(ctx, http.MethodPut, "/kv/", key, value)
	return err
}

func (c *Client) Delete(ctx context.Context, key string) (existed bool, err error) {
	res, err := c.do(ctx, http.MethodDelete, "/kv/", key, nil)
	return res.Found, err
}

// CAS writes value if the key currently holds expect. A nil expect means that
// the key must not exist.
func (c *Client) CAS(ctx context.Context, key string, expect *string, value string) (bool, error) {
	body, err := json.Marshal(map[string]any{"expect": expect, "value": value})
	if err != nil {
		return false, err
	}
	res, err := c.do(ctx, http.MethodPost, "/cas/", key, body)
	return res.OK, err
}

// do retries until it gets a definite answer or ctx ends. If ctx ends, a write
// may still have taken effect.
func (c *Client) do(ctx context.Context, method, prefix, key string, body []byte) (kv.Result, error) {
	c.seq++
	for wait := 5 * time.Millisecond; ; wait = min(2*wait, 100*time.Millisecond) {
		res, final, err := c.try(ctx, method, prefix, key, body)
		if final {
			return res, err
		}
		c.target = (c.target + 1) % len(c.addrs)
		select {
		case <-ctx.Done():
			return kv.Result{}, fmt.Errorf("%w (last error: %v)", ctx.Err(), err)
		case <-time.After(wait):
		}
	}
}

func (c *Client) try(ctx context.Context, method, prefix, key string, body []byte) (res kv.Result, final bool, err error) {
	u := url.URL{Scheme: "http", Host: c.addrs[c.target], Path: prefix + key}
	req, err := http.NewRequestWithContext(ctx, method, u.String(), bytes.NewReader(body))
	if err != nil {
		return res, true, err
	}
	req.Header.Set("X-Client", c.id)
	req.Header.Set("X-Seq", strconv.FormatUint(c.seq, 10))
	resp, err := c.http.Do(req)
	if err != nil {
		return res, false, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return res, false, err
	}
	// After a redirect, go straight to the leader next time.
	for i, a := range c.addrs {
		if a == resp.Request.URL.Host {
			c.target = i
		}
	}
	switch resp.StatusCode {
	case http.StatusOK:
		if method == http.MethodGet {
			return kv.Result{OK: true, Found: true, Value: data}, true, nil
		}
		return res, true, json.Unmarshal(data, &res)
	case http.StatusNotFound:
		return kv.Result{OK: true}, true, nil
	case http.StatusConflict:
		return res, true, json.Unmarshal(data, &res)
	case http.StatusBadRequest:
		return res, true, fmt.Errorf("rejected: %s", data)
	}
	return res, false, fmt.Errorf("%s: %s", resp.Status, bytes.TrimSpace(data))
}
