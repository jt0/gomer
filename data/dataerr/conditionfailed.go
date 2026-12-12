package dataerr

import (
	"github.com/jt0/gomer/data"
	"github.com/jt0/gomer/gomerr"
)

// ConditionFailedError is a write the store didn't make because the stored item didn't
// meet the write's condition, such as a version that moved since Persistable was read.
// Current is the stored item, or nil when there is none.
type ConditionFailedError struct {
	gomerr.Gomerr
	Persistable data.Persistable
	Current     data.Persistable
}

func ConditionFailed(p, current data.Persistable) *ConditionFailedError {
	return gomerr.Build(new(ConditionFailedError), p, current).(*ConditionFailedError)
}
