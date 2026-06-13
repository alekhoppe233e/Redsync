package redsync

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/go-redsync/redsync/v4/redis"
)

func TestMutex(t *testing.T) {
	pools := newPools(8)
	if len(pools) == 0 {
		t.Skip("no pools")
	}

	rs := New(pools)

	mutex := rs.NewMutex("test-mutex")

	err := mutex.Lock()
	if err != nil {
		t.Fatal(err)
	}

	ok, err := mutex.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("expected ok")
	}
}

func TestMutexExtend(t *testing.T) {
	pools := newPools(8)
	if len(pools) == 0 {
		t.Skip("no pools")
	}

	rs := New(pools)

	mutex := rs.NewMutex("test-mutex-extend", WithExpiry(2*time.Second))

	err := mutex.Lock()
	if err != nil {
		t.Fatal(err)
	}

	defer mutex.Unlock()

	ok, err := mutex.Extend()
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("expected ok")
	}
}

type mockPool struct {
	delay time.Duration
	mu    sync.Mutex
	keys  map[string]string
}

func (p *mockPool) Get(ctx context.Context) (redis.Conn, error) {
	return &mockConn{pool: p}, nil
}

type mockConn struct {
	pool *mockPool
}

func (c *mockConn) Close() error {
	return nil
}

func (c *mockConn) Get(ctx context.Context, name string) (string, error) {
	c.pool.mu.Lock()
	defer c.pool.mu.Unlock()
	return c.pool.keys[name], nil
}

func (c *mockConn) Set(ctx context.Context, name string, value string, expiry time.Duration) (bool, error) {
	c.pool.mu.Lock()
	defer c.pool.mu.Unlock()
	c.pool.keys[name] = value
	return true, nil
}

func (c *mockConn) SetNX(ctx context.Context, name string, value string, expiry time.Duration) (bool, error) {
	time.Sleep(c.pool.delay)
	c.pool.mu.Lock()
	defer c.pool.mu.Unlock()
	if _, ok := c.pool.keys[name]; ok {
		return false, nil
	}
	c.pool.keys[name] = value
	return true, nil
}

func (c *mockConn) Eval(ctx context.Context, script *redis.Script, keysAndArgs ...interface{}) (interface{}, error) {
	time.Sleep(c.pool.delay)
	c.pool.mu.Lock()
	defer c.pool.mu.Unlock()
	key := keysAndArgs[0].(string)
	val := keysAndArgs[1].(string)
	if script == releaseScript {
		if c.pool.keys[key] == val {
			delete(c.pool.keys, key)
			return int64(1), nil
		}
		return int64(0), nil
	}
	if script == touchScript {
		if c.pool.keys[key] == val {
			return int64(1), nil
		}
		return int64(0), nil
	}
	return nil, nil
}

func TestMutexClockDrift(t *testing.T) {
	pool := &mockPool{
		delay: 100 * time.Millisecond,
		keys:  make(map[string]string),
	}

	rs := New([]redis.Pool{pool})
	mutex := rs.NewMutex("test-clock-drift",
		WithExpiry(150*time.Millisecond),
		WithTries(1),
	)

	err := mutex.Lock()
	if err == nil {
		t.Fatal("expected lock acquisition to fail due to clock drift/delay")
	}

	// Verify that the key was released
	pool.mu.Lock()
	_, exists := pool.keys["test-clock-drift"]
	pool.mu.Unlock()
	if exists {
		t.Fatal("expected key to be released after failed acquisition")
	}
}
