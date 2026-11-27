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

// gadget is a listable resource whose RetryList returns retryGe, or declines the retry when retryGe is nil.
type gadget struct {
	resource.BaseInstance[*gadget] `structs:"ignore"`

	retryGe gomerr.Gomerr
	listGe  gomerr.Gomerr // the error ListError received
}

func (g *gadget) RetryList(_ context.Context, _ *resource.Collection[*gadget], ge gomerr.Gomerr) gomerr.Gomerr {
	if g.retryGe != nil {
		return g.retryGe
	}
	return ge
}

func (g *gadget) ListError(_ context.Context, ge gomerr.Gomerr) gomerr.Gomerr {
	g.listGe = ge
	return ge
}

// emptyStore answers every query with an empty page, and resolves page sizes as a store with a default of 20 and a
// maximum of 100 does.
type emptyStore struct{ data.Store }

func (emptyStore) Query(_ context.Context, q data.Queryable) gomerr.Gomerr {
	q.SetResults(nil)
	return nil
}

func (emptyStore) PageSize(requested int) int {
	if requested <= 0 {
		return 20
	}
	return min(requested, 100)
}

func newGadgets(t *testing.T) *resource.Collection[*gadget] {
	t.Helper()
	_, ctx := resource.NewRegistry()
	resource.Register[*gadget](ctx, resource.WithStore(emptyStore{}))
	return resource.NewCollection(resource.NewInstance[*gadget](ctx, auth.NewSubject(auth.ReadWriteAllFields)))
}

func TestCollection_DoAction_emptyPage(t *testing.T) {
	retryFailed := gomerr.Internal("retry failed")
	tests := []struct {
		name    string
		retryGe gomerr.Gomerr
		wantGe  gomerr.Gomerr
	}{
		{"retry declined", nil, nil},
		{"retry failed", retryFailed, retryFailed},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := newGadgets(t)
			proto := c.Proto().(*gadget)
			proto.retryGe = tt.retryGe

			got, ge := c.DoAction(context.Background(), resource.ListAction[*gadget]())
			if !errors.Is(ge, tt.wantGe) || (ge == nil) != (tt.wantGe == nil) {
				t.Fatalf("DoAction() error = %v, want %v", ge, tt.wantGe)
			} else if tt.wantGe == nil && (got != c || len(got.Items) != 0) {
				t.Errorf("DoAction() = %v, want the collection with no items", got)
			} else if tt.wantGe == nil && proto.listGe != nil {
				t.Errorf("DoAction() called ListError(%v), want no call", proto.listGe)
			}
		})
	}
}

func TestCollection_MaximumPageSize(t *testing.T) {
	tests := []struct {
		name      string
		requested int
		want      int
	}{
		{"unset takes the store default", 0, 20},
		{"requested", 5, 5},
		{"above the store maximum", 500, 100},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := newGadgets(t)
			c.SetMaximumPageSize(tt.requested)
			if got := c.MaximumPageSize(); got != tt.want {
				t.Errorf("MaximumPageSize() with %d = %d, want %d", tt.requested, got, tt.want)
			}
		})
	}
}
