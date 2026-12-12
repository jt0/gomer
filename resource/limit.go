package resource

import (
	"context"
	"errors"

	"github.com/jt0/gomer/data"
	"github.com/jt0/gomer/data/dataerr"
	"github.com/jt0/gomer/gomerr"
	"github.com/jt0/gomer/limit"
	"github.com/jt0/gomer/log"
)

type limitAction func(limit.Limiter, limit.Limited) gomerr.Gomerr

func checkAndIncrement(limiter limit.Limiter, limited limit.Limited) gomerr.Gomerr {
	current := limiter.Current(limited)
	maximum := limiter.Maximum(limited)
	newAmount := current.Increment(limited.LimitAmount())

	if newAmount.Equals(current) {
		return nil
	}

	if newAmount.Exceeds(maximum) {
		return limit.Exceeded(limiter, limited, maximum, current, newAmount)
	}

	limiter.SetCurrent(limited, newAmount)

	return nil
}

// increment is checkAndIncrement without its check, for a count whose limited instance
// already exists.
func increment(limiter limit.Limiter, limited limit.Limited) gomerr.Gomerr {
	limiter.SetCurrent(limited, limiter.Current(limited).Increment(limited.LimitAmount()))
	return nil
}

func decrement(limiter limit.Limiter, limited limit.Limited) gomerr.Gomerr {
	current := limiter.Current(limited)
	newAmount := current.Decrement(limited.LimitAmount())

	if newAmount.Equals(current) {
		return nil
	}

	// This could go below zero, though there may be valid application cases to support
	// this. For now, no extra checks to verify.
	limiter.SetCurrent(limited, newAmount)

	return nil
}

func applyLimitAction[I Instance[I]](_ context.Context, limitAction limitAction, i I) (limit.Limiter, gomerr.Gomerr) {
	limited, ok := any(i).(limit.Limited)
	if !ok {
		return nil, nil
	}

	limiter, ge := limited.Limiter()
	if ge != nil {
		return nil, gomerr.Configuration(i.TypeName() + " did not provide a Limiter for itself.").Wrap(ge)
	} else if limiter == nil {
		return nil, nil
	}

	return limiter, limitAction(limiter, limited)
}

// saveLimiterIfDirty saves limiter after limited's action changed its count. A versioned
// limiter that another writer changed since it was read is saved as stored instead, with
// reapply making limited's change to it again, so neither write is lost; limiter itself
// keeps the count and version it was read with.
func saveLimiterIfDirty(ctx context.Context, limiter limit.Limiter, limited limit.Limited, reapply limitAction) {
	if limiter == nil || !limiter.IsDirty() {
		return
	}

	li := limiter.(AnyInstance) // Should always be true
	var lp data.Persistable = li
	for range maxLimiterSaves {
		ge := li.RegisteredType().Store().Update(ctx, lp, lp)
		if ge == nil {
			limiter.ClearDirty()
			return
		} else if cfe, changed := errors.AsType[*dataerr.ConditionFailedError](ge); !changed {
			log.Logger().Error("failed to save limiter", "type", li.TypeName(), "id", li.Id(), "error", ge)
			return
		} else if lp = cfe.Current; lp == nil {
			break // the limiter no longer exists
		}
		_ = reapply(lp.(limit.Limiter), limited) // increment and decrement, without a check, never fail
	}
	log.Logger().Error("failed to save limiter; another writer changed it", "type", li.TypeName(), "id", li.Id())
	limiter.ClearDirty() // saving it again, as a subject's Release does, could only conflict
}

// maxLimiterSaves bounds saveLimiterIfDirty's writes; each retry is another writer's
// change to the limiter.
const maxLimiterSaves = 3
