package store

import (
	"context"
	"time"
)

// StartSessionCleanup periodically removes expired UI sessions. Lookups already
// ignore them, but nothing else deletes the rows, so without this the table
// grows with every login for the life of the deployment.
//
// The first pass runs immediately rather than after one interval, because a
// process restarted more often than the interval would otherwise never prune.
func StartSessionCleanup(ctx context.Context, repo SessionRepository, interval time.Duration) {
	if repo == nil {
		return
	}

	prune := func() {
		deleted, err := repo.DeleteExpired(ctx)
		if err != nil {
			if isConnError(err) {
				queryLogger.Error("session_cleanup", "expired session cleanup failed, database appears unreachable: %v", err)
			} else {
				queryLogger.Warn("session_cleanup", "expired session cleanup failed: %v", err)
			}
			return
		}
		if deleted > 0 {
			queryLogger.Debug("session_cleanup", "cleaned up %d expired sessions", deleted)
		}
	}

	prune()

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			prune()
		}
	}
}
