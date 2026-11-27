package data

type Queryable interface {
	TypeName() string
	ItemTemplate() any
	Results() []any
	SetResults([]any)
	NextPageToken() *string
	SetNextPageToken(*string)
	MaximumPageSize() int
}

type QueryTypes uint16

const (
	EQ QueryTypes = iota + 1
	// NEQ
	// GTE
	// GT
	// LTE
	// LT
	// BETWEEN
	// CONTAINS
)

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

// MaximumPageSize returns the requested page size, or zero for the store's default.
func (b *BaseQueryable) MaximumPageSize() int {
	return b.maxResults
}

func (b *BaseQueryable) SetMaximumPageSize(size int) {
	b.maxResults = size
}
