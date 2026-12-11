package main

// Each connection has one watch. Only the store goroutine accesses its fields.
type transactionWatch struct {
	keys  map[string]struct{} // Set of keys this connection depends on.
	dirty bool                // A watched key changed or expired since registration.
}

func (s *Store) Watch(watch *transactionWatch, keys []string) {
	s.request(command{kind: cmdWatch, watch: watch, keys: keys})
}

func (s *Store) Unwatch(watch *transactionWatch) {
	s.request(command{kind: cmdUnwatch, watch: watch})
}

func (s *storeState) watchKeys(watch *transactionWatch, keys []string) {
	if watch.keys == nil {
		watch.keys = make(map[string]struct{})
	}
	for _, key := range keys {
		// Remove already-expired data before establishing a new watch.
		s.liveString(key)
		if s.watchers[key] == nil {
			s.watchers[key] = make(map[*transactionWatch]struct{})
		}
		s.watchers[key][watch] = struct{}{}
		watch.keys[key] = struct{}{}
	}
}

func (s *storeState) markKeyModified(key string) {
	for watch := range s.watchers[key] {
		watch.dirty = true
	}
}

func (s *storeState) clearWatch(watch *transactionWatch) {
	for key := range watch.keys {
		delete(s.watchers[key], watch)
		if len(s.watchers[key]) == 0 {
			delete(s.watchers, key)
		}
	}
	*watch = transactionWatch{}
}

func (s *storeState) checkAndClearWatch(watch *transactionWatch) bool {
	// Catch expiry even if the periodic cleanup has not run yet.
	for key := range watch.keys {
		s.liveString(key)
	}
	dirty := watch.dirty
	s.clearWatch(watch)
	return dirty
}
