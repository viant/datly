// Package jobctx carries proof of a live SQL claim between the job runner and
// the JWT service. Public handler metadata cannot create this capability.
package jobctx

import (
	"context"

	xexec "github.com/viant/xdatly/handler/exec"
)

type key struct{}
type Claim struct {
	job  xexec.JobContext
	done <-chan struct{}
}

// WithClaim must run only after the store accepts the pending-to-running transition.
func WithClaim(ctx context.Context, job xexec.JobContext) context.Context {
	return context.WithValue(xexec.WithJob(ctx, job), key{}, &Claim{job: job, done: ctx.Done()})
}

func Current(ctx context.Context) (*Claim, bool) {
	c, _ := ctx.Value(key{}).(*Claim)
	job, ok := xexec.JobFromContext(ctx)
	if c == nil || !ok || ctx.Err() != nil || xexec.IsCacheWarmup(ctx) || c.job.JobID != job.JobID || c.job.UserID != job.UserID {
		return nil, false
	}
	select {
	case <-c.done:
		return nil, false
	default:
		return c, true
	}
}
