package lock

import (
	"time"

	"6.5840/kvtest1"
	"6.5840/kvsrv1/rpc"
)

type Lock struct {
	// IKVClerk is a go interface for k/v clerks: the interface hides
	// the specific Clerk type of ck but promises that ck supports
	// Put and Get.  The tester passes the clerk in when calling
	// MakeLock().
	ck kvtest.IKVClerk
	// You may add code here
	Name string
}

// The tester calls MakeLock() and passes in a k/v clerk; your code can
// perform a Put or Get by calling lk.ck.Put() or lk.ck.Get().
//
// This interface supports multiple locks by means of the
// lockname argument; locks with different names should be
// independent.
func MakeLock(ck kvtest.IKVClerk, lockname string) *Lock {
	lk := &Lock{ck: ck}
	// You may add code here
	lk.Name = lockname

	if ok := lk.ck.Put(lk.Name, "UL", 0); ok != rpc.OK {
		return nil
	}

	return lk
}

func (lk *Lock) Acquire() {
	// Your code here
	state, version, err := lk.ck.Get(lk.Name)

	if err != rpc.OK {
		return
	}

	for {
		if state == "UL" {
			ok := lk.ck.Put(lk.Name, "L", version)

			if ok != rpc.OK {
				time.Sleep(5 * time.Second)
			} else {
				break
			}
		}
	}
}

func (lk *Lock) Release() {
	// Your code here
	state, version, _ := lk.ck.Get(lk.Name)

	if state == "UL" {
		return
	}

	lk.ck.Put(lk.Name, "UL", version)

	// if ok != rpc.OK {
	// 	time.Sleep(5 * time.Second)
	// }
}
