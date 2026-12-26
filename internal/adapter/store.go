package adapter

import (
	"sync/atomic"

	"github.com/Mag1cFall/Gemini-Web2API/internal/balancer"
	"github.com/Mag1cFall/Gemini-Web2API/internal/requestdb"
)

// sharedStore is the request ledger shared across files, Responses, and videos handlers for resolving file references
var sharedStore atomic.Pointer[requestdb.Store]

// ConfigureStore registers the ledger store and runs startup tasks: restores sessions, pending temporary chat deletions, and cooldowns, marks unfinished background responses and videos from the previous run as failed, removes leftover resumable upload temp files, and seeds first-event samples from the ledger.
// Called once at service startup before registering routes.
func ConfigureStore(pool *balancer.AccountPool, store *requestdb.Store) {
	if store == nil {
		return
	}
	sharedStore.Store(store)
	configureSessionStore(pool, store)
	restorePendingChats(store)
	configureCooldownStore(pool, store)
	failInterruptedResponses(store)
	failInterruptedVideos(store)
	removeStaleUploads(store)
	go firstEvents.seed(store)
}
