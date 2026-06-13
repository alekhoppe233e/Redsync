package redsync

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"time"

	"github.com/go-redsync/redsync/v4/redis"
)

// Mutex ...
type Mutex struct {
	name   string
	expiry time.Duration

	tries     int
	delayFunc DelayFunc

	factor float64

	quorum int

	genValueFunc func() (string, error)
	value        string
	until        time.Time

	pools []redis.Pool
}

// Name returns mutex name.
func (m *Mutex) Name() string {
	return m.name
}

// Value returns mutex value.
func (m *Mutex) Value() string {
	return m.value
}

// Until returns the time until which the mutex is valid.
func (m *Mutex) Until() time.Time {
	return m.until
}

// Lock locks m. In case it returns an error on failure, you may retry to acquire the lock by calling this method again.
func (m *Mutex) Lock() error {
	return m.LockContext(context.Background())
}

// LockContext locks m. In case it returns an error on failure, you may retry to acquire the lock by calling this method again.
func (m *Mutex) LockContext(ctx context.Context) error {
	value, err := m.genValueFunc()
	if err != nil {
		return err
	}

	for i := 0; i < m.tries; i++ {
		if i > 0 {
			select {
			case <-ctx.Done():
				return ErrFailed
			case <-time.After(m.delayFunc(i)):
			}
		}

		start := time.Now()

		n, err := m.actOnPoolsAsync(func(pool redis.Pool) (bool, error) {
			return m.acquire(ctx, pool, value)
		})
		if n < m.quorum {
			m.actOnPoolsAsync(func(pool redis.Pool) (bool, error) {
				return m.release(ctx, pool, value)
			})
			continue
		}

		now := time.Now()
		drift := time.Duration(int64(float64(m.expiry)*m.factor)) + 2*time.Millisecond
		until := now.Add(m.expiry - now.Sub(start) - drift)
		if now.Before(until) {
			m.value = value
			m.until = until
			return nil
		}

		m.actOnPoolsAsync(func(pool redis.Pool) (bool, error) {
			return m.release(ctx, pool, value)
		})
	}

	return ErrFailed
}

// Unlock unlocks m and returns the status of unlock.
func (m *Mutex) Unlock() (bool, error) {
	return m.UnlockContext(context.Background())
}

// UnlockContext unlocks m and returns the status of unlock.
func (m *Mutex) UnlockContext(ctx context.Context) (bool, error) {
	n, err := m.actOnPoolsAsync(func(pool redis.Pool) (bool, error) {
		return m.release(ctx, pool, m.value)
	})
	if n < m.quorum {
		return false, err
	}
	return true, nil
}

// Extend extends the lock.
func (m *Mutex) Extend() (bool, error) {
	return m.ExtendContext(context.Background())
}

// ExtendContext extends the lock.
func (m *Mutex) ExtendContext(ctx context.Context) (bool, error) {
	start := time.Now()
	n, err := m.actOnPoolsAsync(func(pool redis.Pool) (bool, error) {
		return m.touch(ctx, pool, m.value, m.expiry)
	})
	if n < m.quorum {
		return false, err
	}

	now := time.Now()
	drift := time.Duration(int64(float64(m.expiry)*m.factor)) + 2*time.Millisecond
	until := now.Add(m.expiry - now.Sub(start) - drift)
	if now.Before(until) {
		m.until = until
		return true, nil
	}

	m.actOnPoolsAsync(func(pool redis.Pool) (bool, error) {
		return m.release(ctx, pool, m.value)
	})

	return false, ErrFailed
}

func (m *Mutex) genValue() (string, error) {
	b := make([]byte, 16)
	_, err := rand.Read(b)
	if err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(b), nil
}

func (m *Mutex) acquire(ctx context.Context, pool redis.Pool, value string) (bool, error) {
	conn, err := pool.Get(ctx)
	if err != nil {
		return false, err
	}
	defer conn.Close()
	reply, err := conn.SetNX(m.name, value, m.expiry)
	if err != nil {
		return false, err
	}
	return reply, nil
}

func (m *Mutex) touch(ctx context.Context, pool redis.Pool, value string, expiry time.Duration) (bool, error) {
	conn, err := pool.Get(ctx)
	if err != nil {
		return false, err
	}
	defer conn.Close()
	return conn.Eval(ctx, touchScript, m.name, value, int(expiry/time.Millisecond))
}

func (m *Mutex) release(ctx context.Context, pool redis.Pool, value string) (bool, error) {
	conn, err := pool.Get(ctx)
	if err != nil {
		return false, err
	}
	defer conn.Close()
	status, err := conn.Eval(ctx, releaseScript, m.name, value)
	if err != nil {
		return false, err
	}
	return status != int64(0), nil
}

func (m *Mutex) actOnPoolsAsync(actFn func(redis.Pool) (bool, error)) (int, error) {
	type result struct {
		node int
		ok   bool
		err  error
	}

	ch := make(chan result, len(m.pools))
	for node, pool := range m.pools {
		go func(node int, pool redis.Pool) {
			r, err := actFn(pool)
			ch <- result{node: node, ok: r, err: err}
		}(node, pool)
	}

	var numSuccess int
	var lastErr error
	for range m.pools {
		r := <-ch
		if r.ok {
			numSuccess++
		} else if r.err != nil {
			lastErr = r.err
		}
	}
	return numSuccess, lastErr
}

var touchScript = &redis.Script{
	KeyCount: 1,
	Src:      "if redis.call(\"get\", KEYS[1]) == ARGV[1] then return redis.call(\"pexpire\", KEYS[1], ARGV[2]) else return 0 end",
}

var releaseScript = &redis.Script{
	KeyCount: 1,
	Src:      "if redis.call(\"get\", KEYS[1]) == ARGV[1] then return redis.call(\"del\", KEYS[1]) else return 0 end",
}
