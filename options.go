package fsd

import (
	"errors"
	"fmt"
	"path/filepath"
	"time"
)

type Option func(*config) error

type config struct {
	base     string
	paths    []string
	include  []string
	exclude  []string
	kinds    kindSet
	filter   func(Event) bool
	debounce time.Duration
	initial  bool
	buffer   int
	onFlush  bool
}

func WithBaseDir(dir string) Option {
	return func(c *config) error {
		abs, err := filepath.Abs(dir)
		if err != nil {
			return fmt.Errorf(errResolveBaseMsg, dir, err)
		}
		c.base = abs
		return nil
	}
}

func WithPaths(patterns ...string) Option {
	return func(c *config) error {
		c.paths = append(c.paths, patterns...)
		return nil
	}
}

func WithInclude(patterns ...string) Option {
	return func(c *config) error {
		c.include = append(c.include, patterns...)
		return nil
	}
}

func WithExclude(patterns ...string) Option {
	return func(c *config) error {
		c.exclude = append(c.exclude, patterns...)
		return nil
	}
}

const (
	errNoKindsMsg       = "fsd: WithKinds requires at least one kind"
	errUnknownKindMsg   = "fsd: unknown event kind"
	errNilFilterMsg     = "fsd: WithFilter requires a non-nil function"
	errNegativeDebounce = "fsd: debounce duration must not be negative"
	errBufferSizeMsg    = "fsd: buffer size must be positive"
	errResolveBaseMsg   = "resolve base directory %q: %w"
)

func WithKinds(kinds ...EventKind) Option {
	return func(c *config) error {
		if len(kinds) == 0 {
			return errors.New(errNoKindsMsg)
		}
		for _, k := range kinds {
			if k < Create || k > lastKind {
				return errors.New(errUnknownKindMsg)
			}
			c.kinds |= 1 << k
		}
		return nil
	}
}

func WithFilter(fn func(Event) bool) Option {
	return func(c *config) error {
		if fn == nil {
			return errors.New(errNilFilterMsg)
		}
		prev := c.filter
		if prev == nil {
			c.filter = fn
		} else {
			c.filter = func(ev Event) bool { return prev(ev) && fn(ev) }
		}
		return nil
	}
}

func WithDebounce(d time.Duration) Option {
	return func(c *config) error {
		if d < 0 {
			return errors.New(errNegativeDebounce)
		}
		c.debounce = d
		return nil
	}
}

func WithInitialEvents() Option {
	return func(c *config) error {
		c.initial = true
		return nil
	}
}

func WithFlushOnly() Option {
	return func(c *config) error {
		c.onFlush = true
		return nil
	}
}

const defaultBufferSize = 16384

func WithBuffer(n int) Option {
	return func(c *config) error {
		if n <= 0 {
			return errors.New(errBufferSizeMsg)
		}
		c.buffer = n
		return nil
	}
}
