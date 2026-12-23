package main

import "sync"

// A key exists only while a command is running. Waiters compete again on
// release, so no waiter can acquire an entry that was already removed.
type keyedLocks struct{ held sync.Map }

func (l *keyedLocks) lock(key string) func() {
	done := make(chan struct{})
	for {
		other, busy := l.held.LoadOrStore(key, done)
		if !busy {
			return func() { l.held.Delete(key); close(done) }
		}
		<-other.(chan struct{})
	}
}
