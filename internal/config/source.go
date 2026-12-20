package config

import "sync/atomic"

// Source hands out the configuration currently in force. Admin-edited values
// (app_configs) can change while the process runs, so long-lived components
// hold a Source and read through it instead of keeping a *Configurations.
//
// *Configurations is itself a Source that never changes, which keeps tests and
// one-off callers as simple as passing the struct.
type Source interface {
	Get() *Configurations
}

// Get makes a plain *Configurations a static Source.
func (c *Configurations) Get() *Configurations { return c }

// Store is the live Source. Every snapshot it holds is immutable: a reload
// builds a whole new *Configurations and swaps the pointer, so a reader never
// sees a half-applied change.
type Store struct {
	current atomic.Pointer[Configurations]
}

func NewStore(initial *Configurations) *Store {
	s := &Store{}
	s.current.Store(initial)
	return s
}

func (s *Store) Get() *Configurations { return s.current.Load() }

func (s *Store) Set(next *Configurations) { s.current.Store(next) }
