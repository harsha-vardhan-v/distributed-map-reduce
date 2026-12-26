package kvsrv

import (
	// "fmt"
	"log"
	"sync"

	"6.5840/kvsrv1/rpc"
	"6.5840/labrpc"
	"6.5840/tester1"
)

const Debug = false

func DPrintf(format string, a ...interface{}) (n int, err error) {
	if Debug {
		log.Printf(format, a...)
	}
	return
}

type Record struct {
	value string
	version rpc.Tversion
}

type KVServer struct {
	mu sync.Mutex

	// Your definitions here.
	data map[string]Record
}

func MakeKVServer() *KVServer {
	kv := &KVServer{}
	// Your code here.
	kv.data = make(map[string]Record)


	return kv
}

// Get returns the value and version for args.Key, if args.Key
// exists. Otherwise, Get returns ErrNoKey.
func (kv *KVServer) Get(args *rpc.GetArgs, reply *rpc.GetReply) {
	// Your code here.
	kv.mu.Lock()
	defer kv.mu.Unlock()

	if record, ok := kv.data[args.Key]; ok {
		reply.Value = record.value
		reply.Version = record.version
		reply.Err = rpc.OK
	} else {
		reply.Err = rpc.ErrNoKey
	}
}

// Update the value for a key if args.Version matches the version of
// the key on the server. If versions don't match, return ErrVersion.
// If the key doesn't exist, Put installs the value if the
// args.Version is 0, and returns ErrNoKey otherwise.
func (kv *KVServer) Put(args *rpc.PutArgs, reply *rpc.PutReply) {
	// Your code here.
	// fmt.Printf("Server: Received key=%s value=%s version=%d\n", args.Key, args.Value, args.Version)

	if args.Version == 0 {
		kv.mu.Lock()
		defer kv.mu.Unlock()

		if _, ok := kv.data[args.Key]; ok {
			reply.Err = rpc.ErrVersion
			return
		}

		kv.data[args.Key] = Record{
			value: args.Value,
			version: args.Version + 1,
		}

		reply.Err = rpc.OK

	} else {
		kv.mu.Lock()
		defer kv.mu.Unlock()

		if record, ok := kv.data[args.Key]; ok {
			// fmt.Printf("Server: Existing key=%s value=%s version=%d\n", args.Key, record.value, record.version)
			if record.version == args.Version {
				kv.data[args.Key] = Record{
					value: args.Value,
					version: args.Version + 1,
				}

				reply.Err = rpc.OK
				return

			} else {
				reply.Err = rpc.ErrVersion
				return
			}
		} else {
			reply.Err = rpc.ErrNoKey
			return
		}
	}

	// fmt.Printf("Server\n")
	// for key, record := range kv.data {
	// 	fmt.Printf("Key: %s, Value: %s, Version: %d\n", key, record.value, record.version)
	// }
}



// You can ignore all arguments; they are for replicated KVservers
func StartKVServer(tc *tester.TesterClnt, ends []*labrpc.ClientEnd, gid tester.Tgid, srv int, persister *tester.Persister) []any {
	kv := MakeKVServer()
	return []any{kv}
}
