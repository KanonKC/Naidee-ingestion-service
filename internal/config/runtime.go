package config

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
)

// StoredValue is one row of app_configs as the service reads it.
type StoredValue struct {
	Key            string
	Value          *string
	ValueEncrypted *string
	IsSecret       bool
}

// StoredValueLoader reads every row of app_configs.
type StoredValueLoader func(ctx context.Context) ([]StoredValue, error)

// Runtime merges admin overrides (app_configs) over the environment and keeps
// the result in a Store. Precedence per key: admin value, then env, then the
// code default. Removing the admin row falls straight back to env.
type Runtime struct {
	base  *Configurations
	store *Store
	load  StoredValueLoader

	mu         sync.Mutex
	overridden map[string]bool
	problems   []string
}

func NewRuntime(base *Configurations, load StoredValueLoader) *Runtime {
	return &Runtime{base: base, store: NewStore(base), load: load, overridden: map[string]bool{}}
}

// Source is what every component reads configuration through.
func (r *Runtime) Source() *Store { return r.store }

// Reload rebuilds the configuration from env + app_configs. The new snapshot
// replaces the current one only if it passes the full boot validation; a bad
// admin edit is reported and the previous configuration stays in force.
//
// Individual rows that cannot be used (unknown key, unparseable value, secret
// that will not decrypt) are skipped with a problem recorded, so one broken
// row never blocks the rest.
func (r *Runtime) Reload(ctx context.Context) (*Configurations, error) {
	rows, err := r.load(ctx)
	if err != nil {
		return nil, fmt.Errorf("read app_configs: %w", err)
	}

	next := *r.base
	overridden := map[string]bool{}
	var problems []string

	for _, row := range rows {
		if foreignKeys[row.Key] {
			continue
		}
		key, ok := LookupKey(row.Key)
		if !ok {
			problems = append(problems, fmt.Sprintf("%s: not an editable key, ignored", row.Key))
			continue
		}

		value, err := r.plainValue(key, row)
		if err != nil {
			problems = append(problems, fmt.Sprintf("%s: %v, using env", row.Key, err))
			continue
		}
		if value == nil {
			continue
		}
		if err := key.Apply(&next, *value); err != nil {
			problems = append(problems, fmt.Sprintf("%s: %v, using env", row.Key, err))
			continue
		}
		overridden[key.Name] = true
	}

	if err := next.Validate(); err != nil {
		r.setProblems(append(problems, err.Error()), nil)
		return nil, err
	}

	r.store.Set(&next)
	r.setProblems(problems, overridden)
	return &next, nil
}

func (r *Runtime) plainValue(key Key, row StoredValue) (*string, error) {
	if key.Secret || row.IsSecret {
		if row.ValueEncrypted == nil {
			return nil, nil
		}
		if r.base.Admin.ConfigEncryptionKey == "" {
			return nil, fmt.Errorf("CONFIG_ENCRYPTION_KEY is not set, cannot read secret")
		}
		plain, err := DecryptValue(r.base.Admin.ConfigEncryptionKey, *row.ValueEncrypted)
		if err != nil {
			return nil, err
		}
		return &plain, nil
	}
	return row.Value, nil
}

func (r *Runtime) setProblems(problems []string, overridden map[string]bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.problems = problems
	if overridden != nil {
		r.overridden = overridden
	}
}

// KeyStatus is what the admin page shows for one key, as this process sees it.
type KeyStatus struct {
	Key    string `json:"key"`
	Group  string `json:"group"`
	Secret bool   `json:"secret"`
	// Source is admin, env or default: where the value in force came from.
	Source string `json:"source"`
	// EnvSource is env or default: what the value falls back to without the
	// admin row. Lets the page say what "reset to env" would give.
	EnvSource string `json:"env_source"`
	// Value is the effective value, masked for secrets.
	Value string `json:"value"`
	// EnvValue is the env (or default) value, masked for secrets.
	EnvValue string `json:"env_value"`
}

type Status struct {
	Keys     []KeyStatus `json:"keys"`
	Problems []string    `json:"problems"`
}

// ErrNotSecret is returned by SealedEnvValue for a key that is not a secret in
// the catalog.
var ErrNotSecret = errors.New("not a secret setting")

// SealedEnvValue is the environment's own value of a secret, encrypted with
// CONFIG_ENCRYPTION_KEY. It lets core-api show an admin the default behind an
// override without the plaintext ever crossing the network or a log. ok is
// false when the environment has no value.
func (r *Runtime) SealedEnvValue(name string) (sealed string, ok bool, err error) {
	key, found := LookupKey(name)
	if !found || !key.Secret {
		return "", false, ErrNotSecret
	}
	value := key.Value(r.base)
	if value == "" {
		return "", false, nil
	}
	if r.base.Admin.ConfigEncryptionKey == "" {
		return "", false, errors.New("CONFIG_ENCRYPTION_KEY is not set on Ingestion-Service")
	}
	sealed, err = EncryptValue(r.base.Admin.ConfigEncryptionKey, value)
	return sealed, err == nil, err
}

// Status reports every editable key without ever exposing a secret.
func (r *Runtime) Status() Status {
	r.mu.Lock()
	overridden := r.overridden
	problems := append([]string{}, r.problems...) // never nil: nil encodes as null
	r.mu.Unlock()

	current := r.store.Get()
	keys := make([]KeyStatus, 0, len(Keys))
	for _, key := range Keys {
		status := KeyStatus{Key: key.Name, Group: key.Group, Secret: key.Secret, EnvSource: "default"}
		if key.EnvSet() {
			status.EnvSource = "env"
		}
		status.Source = status.EnvSource
		if overridden[key.Name] {
			status.Source = "admin"
		}

		value, envValue := key.Value(current), key.Value(r.base)
		if key.Secret {
			value, envValue = Mask(value), Mask(envValue)
		}
		if status.EnvSource == "default" && envValue == "" {
			status.EnvSource = "unset"
			if status.Source == "default" {
				status.Source = "unset"
			}
		}
		status.Value, status.EnvValue = value, envValue
		keys = append(keys, status)
	}
	sort.SliceStable(problems, func(i, j int) bool { return strings.Compare(problems[i], problems[j]) < 0 })
	return Status{Keys: keys, Problems: problems}
}
