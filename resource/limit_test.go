package resource_test

import (
	"context"
	"testing"

	"github.com/jt0/gomer/auth"
	"github.com/jt0/gomer/data"
	"github.com/jt0/gomer/data/dataerr"
	"github.com/jt0/gomer/gomerr"
	"github.com/jt0/gomer/limit"
	"github.com/jt0/gomer/resource"
)

// shelf is a limiter that counts the books on it.
type shelf struct {
	resource.BaseInstance[*shelf] `structs:"ignore"`
	limit.TrackingLimiter
	Id_ string `id:""`
}

// book is counted by its shelf.
type book struct {
	resource.BaseInstance[*book] `structs:"ignore"`
	shelf                        *shelf
}

func (b *book) Limiter() (limit.Limiter, gomerr.Gomerr) { return b.shelf, nil }
func (*book) DefaultLimit() limit.Amount                { return limit.Count(10) }
func (*book) LimitAmount() limit.Amount                 { return limit.Count(1) }

// changingShelves is a store whose first conflicts updates of a shelf fail as another writer's change would, each
// leaving a stored shelf one book fuller, or none when gone is set, and which records the shelf it saves.
type changingShelves struct {
	data.Store
	conflicts int
	gone      bool
	stored    int64 // the count of books the stored shelf holds
	updates   int
	saved     *shelf
}

func (s *changingShelves) Create(context.Context, data.Persistable) gomerr.Gomerr { return nil }
func (s *changingShelves) Delete(context.Context, data.Persistable) gomerr.Gomerr { return nil }

func (s *changingShelves) Update(_ context.Context, p, _ data.Persistable) gomerr.Gomerr {
	_ = p.TypeName() // as the store names p's type, which only an instance the registry made can
	if s.updates++; s.updates > s.conflicts {
		s.saved = p.(*shelf)
		return nil
	} else if s.gone {
		return dataerr.Store("Update", dataerr.ConditionFailed(p, nil))
	}
	s.stored++
	current := p.New().(*shelf) // as the store makes the stored item it returns
	current.SetCurrent((*book)(nil), limit.Count(s.stored))
	return dataerr.Store("Update", dataerr.ConditionFailed(p, current))
}

// A limiter that another writer changed since it was read is saved as stored, with the action's change made to it
// again, so neither change is lost.
func TestLimiter_SaveAfterConflict(t *testing.T) {
	tests := []struct {
		name        string
		action      func() resource.Action[*book]
		conflicts   int
		gone        bool
		wantUpdates int
		wantSaved   int64 // the saved shelf's count; -1 for no save
	}{
		{"create without a conflict", resource.CreateAction[*book], 0, false, 1, 3},
		{"create after a conflict", resource.CreateAction[*book], 1, false, 2, 6},
		{"delete after a conflict", func() resource.Action[*book] { return resource.DeleteAction[*book]() }, 1, false, 2, 4},
		{"create after two conflicts", resource.CreateAction[*book], 2, false, 3, 7},
		{"limiter keeps changing", resource.CreateAction[*book], 3, false, 3, -1},
		{"limiter gone", resource.CreateAction[*book], 1, true, 1, -1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := &changingShelves{conflicts: tt.conflicts, gone: tt.gone, stored: 4}
			_, ctx := resource.NewRegistry()
			resource.Register[*shelf](ctx, resource.WithStore(store))
			resource.Register[*book](ctx, resource.WithStore(store))
			sub := auth.NewSubject(auth.ReadWriteAllFields)
			s := resource.NewInstance[*shelf](ctx, sub)
			s.SetCurrent((*book)(nil), limit.Count(2))
			s.ClearDirty()
			b := resource.NewInstance[*book](ctx, sub)
			b.shelf = s

			if _, ge := b.DoAction(context.Background(), tt.action()); ge != nil {
				t.Fatalf("DoAction() = %v, want nil", ge)
			}
			saved := int64(-1)
			if store.saved != nil {
				saved = int64(store.saved.Current((*book)(nil)).(limit.Count))
			}
			if store.updates != tt.wantUpdates || saved != tt.wantSaved {
				t.Errorf("DoAction() made %d updates, saving %d books; want %d, saving %d", store.updates, saved, tt.wantUpdates, tt.wantSaved)
			}
			if s.IsDirty() { // a dirty limiter is saved again, as a subject's Release does, which could only conflict
				t.Errorf("DoAction() left the shelf dirty")
			}
		})
	}
}
