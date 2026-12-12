package data

import (
	"context"

	"github.com/jt0/gomer/gomerr"
)

// Store persists values of the types added to it, and reads them back by their keys or
// by a query.
type Store interface {
	// AddPersistables registers the types of the given persistables, so the store can
	// work out how each is stored before any is written or read.
	AddPersistables(...Persistable) gomerr.Gomerr

	// Create, Read, Update, and Delete act on the one stored item p's keys name
	Create(ctx context.Context, p Persistable) gomerr.Gomerr
	Read(ctx context.Context, p Persistable) gomerr.Gomerr
	Update(ctx context.Context, p Persistable, update Persistable) gomerr.Gomerr
	Delete(ctx context.Context, p Persistable) gomerr.Gomerr

	// Query lists the items q selects into q's results.
	Query(ctx context.Context, q Queryable) gomerr.Gomerr
}

// Persistable is a value a Store writes and reads by its keys.
type Persistable interface {
	// TypeName names the type, which the store uses to find how the type is stored.
	TypeName() string

	// New returns an empty value of the same type, for the store to decode a stored item
	// into, such as the one a failed condition returns.
	New() Persistable

	// NewQueryable returns a Queryable that lists values of this Persistable's type.
	NewQueryable() Queryable
}

// Queryable selects stored values of one type, and holds a page of them.
type Queryable interface {
	// TypeName names the type of the values the query selects.
	TypeName() string

	// New returns an empty value of the type the query selects, for the store to decode
	// each selected item into.
	New() Persistable

	// ItemTemplate returns the value whose set fields select the stored items, such as
	// the keys or particular field values they should share.
	ItemTemplate() any

	// Results and SetResults hold the page of values the store's last query selected.
	Results() []any
	SetResults([]any)

	// NextPageToken and SetNextPageToken hold the opaque token that resumes the query
	// after the current page, nil when there are no more pages.
	NextPageToken() *string
	SetNextPageToken(*string)

	// MaximumPageSize returns the most values a page may hold, zero for the store's
	// default.
	MaximumPageSize() int
}

type BaseQueryable struct {
	results    []any
	nextToken  *string
	maxResults int
}

func (b *BaseQueryable) Results() []any {
	return b.results
}

func (b *BaseQueryable) SetResults(items []any) {
	b.results = items
}

func (b *BaseQueryable) NextPageToken() *string {
	return b.nextToken
}

func (b *BaseQueryable) SetNextPageToken(nextToken *string) {
	b.nextToken = nextToken
}

func (b *BaseQueryable) MaximumPageSize() int {
	return b.maxResults
}

func (b *BaseQueryable) SetMaximumPageSize(size int) {
	b.maxResults = size
}

//type QueryTypes uint16
//
//const (
//	EQ QueryTypes = iota + 1
//	// NEQ
//	// GTE
//	// GT
//	// LTE
//	// LT
//	// BETWEEN
//	// CONTAINS
//)

// OptimisticLock, embedded by value, makes a persistable versioned. Each write stores
// the next version, and an update is made only while the stored version is still the one
// the instance holds, where 0 means the item has none. A delete checks the version only
// when the instance holds one, since an instance deleted by its keys alone wasn't read.
// A write whose version moved fails with a *dataerr.ConditionFailedError.
//
// The version belongs to the item an instance was last read from or written to. An
// instance written in another item's place, such as a copy kept under a "latest" key,
// needs that item's version first.
//
// A store keeps the version in an attribute of its choosing. A persistable names another
// with an OptimisticLockAttribute() string method, which the store calls on a zero
// instance when the type registers.
type OptimisticLock struct {
	version int64
}

// OptimisticLockVersion is the version the instance's next write is conditioned on.
func (l *OptimisticLock) OptimisticLockVersion() int64 {
	return l.version
}

// SetOptimisticLockVersion sets the version the instance's next write is conditioned on.
func (l *OptimisticLock) SetOptimisticLockVersion(version int64) {
	l.version = version
}

// ConsistencyType says whether a read must reflect every write that completed before it.
// A store that can serve a read from sources with different read-after-write guarantees,
// such as those with asynchronously-populated indexes, uses this value to select how
// best to retrieve the data.
type ConsistencyType int

const (
	// ConsistencyIndifferent allows reads to return data that does not yet include every
	// written value. For data stores that support it, these often cost less than their
	// consistent counterparts in either/both latency or monetary units.
	ConsistencyIndifferent ConsistencyType = iota

	// ConsistencyRequired limits reads to only those options that can fulfill the read-
	// after-write guarantee.
	ConsistencyRequired

	// ConsistencyPreferred reads consistently when a request has both consistent and
	// inconsistent options available.
	ConsistencyPreferred
)
