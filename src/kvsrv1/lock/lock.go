package lock

import (
	"log"
	"time"

	"6.5840/kvsrv1/rpc"
	kvtest "6.5840/kvtest1"
)

type Lock struct {
	// IKVClerk is a go interface for k/v clerks: the interface hides
	// the specific Clerk type of ck but promises that ck supports
	// Put and Get.  The tester passes the clerk in when calling
	// MakeLock().
	ck kvtest.IKVClerk
	// You may add code here
	Name   string
	client string
}

// The tester calls MakeLock() and passes in a k/v clerk; your code can
// perform a Put or Get by calling lk.ck.Put() or lk.ck.Get().
//
// This interface supports multiple locks by means of the
// lockname argument; locks with different names should be
// independent.
func MakeLock(ck kvtest.IKVClerk, lockname string) *Lock {
	lk := &Lock{
		ck:     ck,
		Name:   lockname,
		client: kvtest.RandValue(4),
	}
	// You may add code here

	for {
		switch err := ck.Put(lk.Name, "UL", 0); err {
		case rpc.OK, rpc.ErrVersion:
			return lk

		case rpc.ErrNoKey, rpc.ErrMaybe:
			_, _, status := lk.ck.Get(lk.Name)
			if status == rpc.OK {
				return lk
			} else if status != rpc.ErrNoKey {
				return nil
			}
			time.Sleep(50 * time.Millisecond)

		default:
			return nil
		}
	}
}

func (lk *Lock) Acquire() {
	// Your code here
	for {
		state, version, err := lk.ck.Get(lk.Name)

		if err != rpc.OK {
			log.Fatalf("Unable to acquire lock %v", lk.Name)
			return
		}

		switch state {
		case "UL":
			errPut := lk.ck.Put(lk.Name, "L"+lk.client, version)

			if errPut == rpc.OK {
				// fmt.Printf("Lock %v Acquired by Client %v\n", lk.Name, lk.client)
				return
			}

			time.Sleep(100 * time.Millisecond)

		case "L" + lk.client:
			return

		default:
			// fmt.Printf("Lock %v is already acquired. Waiting\n", lk.Name)
			time.Sleep(100 * time.Millisecond)
		}
	}
}

func (lk *Lock) Release() {
	owner := "L" + lk.client

	for {
		state, version, err := lk.ck.Get(lk.Name)
		if err != rpc.OK {
			log.Fatalf("Unable to release lock %v", lk.Name)
			return
		}

		if state == "UL" || state != owner {
			return
		}

		switch ok := lk.ck.Put(lk.Name, "UL", version); ok {
		case rpc.OK:
			return

		case rpc.ErrVersion, rpc.ErrMaybe:
			continue

		default:
			log.Fatalf("Unable to release lock %v", lk.Name)
		}
	}

	// if ok != rpc.OK {
	// 	time.Sleep(5 * time.Second)
	// }
}
