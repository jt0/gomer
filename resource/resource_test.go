package resource_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jt0/gomer/auth"
	"github.com/jt0/gomer/data"
	"github.com/jt0/gomer/gomerr"
	"github.com/jt0/gomer/resource"
)

// widget is an updatable resource whose RetryUpdate accepts every retry when retry is set, and declines it otherwise.
type widget struct {
	resource.BaseInstance[*widget] `structs:"ignore"`

	retry    bool
	updateGe gomerr.Gomerr // the error UpdateError received
}

func (w *widget) RetryUpdate(_ context.Context, _ *widget, ge gomerr.Gomerr) gomerr.Gomerr {
	if w.retry {
		return nil
	}
	return ge
}

func (w *widget) UpdateError(_ context.Context, ge gomerr.Gomerr) gomerr.Gomerr {
	w.updateGe = ge
	return ge
}

// failingStore fails its first fails updates with conflict, and counts every update.
type failingStore struct {
	data.Store
	fails   int
	updates int
}

var conflict = gomerr.Conflict("widget", "", "CHANGED")

func (s *failingStore) Update(context.Context, data.Persistable, data.Persistable) gomerr.Gomerr {
	s.updates++
	if s.updates <= s.fails {
		return conflict
	}
	return nil
}

func TestBaseResource_DoAction_retries(t *testing.T) {
	tests := []struct {
		name        string
		retry       bool
		fails       int
		wantUpdates int
		wantGe      gomerr.Gomerr
	}{
		{"no failure", true, 0, 1, nil},
		{"retry declined", false, 1, 1, conflict},
		{"retried until it succeeds", true, 2, 3, nil},
		{"retries exhausted", true, 10, 1 + resource.DefaultMaxActionRetries, conflict},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := &failingStore{fails: tt.fails}
			_, ctx := resource.NewRegistry()
			resource.Register[*widget](ctx, resource.WithStore(store))
			w := resource.NewInstance[*widget](ctx, auth.NewSubject(auth.ReadWriteAllFields))
			w.retry = tt.retry

			_, ge := w.DoAction(context.Background(), resource.UpdateAction[*widget](nil))
			if !errors.Is(ge, tt.wantGe) || (ge == nil) != (tt.wantGe == nil) {
				t.Errorf("DoAction() error = %v, want %v", ge, tt.wantGe)
			}
			if store.updates != tt.wantUpdates {
				t.Errorf("DoAction() made %d updates, want %d", store.updates, tt.wantUpdates)
			}
			if !errors.Is(w.updateGe, tt.wantGe) {
				t.Errorf("DoAction() called UpdateError(%v), want UpdateError(%v)", w.updateGe, tt.wantGe)
			}
		})
	}
}
