package kvsrv

import (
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


// versionedValue is the value stored for one key: the most recently
// written value and the number of writes applied to the key.
type versionedValue struct {
	value   string
	version rpc.Tversion
}

type KVServer struct {
	mu sync.Mutex

	// The only state the server needs: one (value, version) pair per
	// key.  No per-client state is kept, so a Clerk that retransmits a
	// Put cannot cause it to be applied twice: a re-sent Put carries the
	// same version number and is rejected with ErrVersion.
	kv map[string]versionedValue
}

func MakeKVServer() *KVServer {
	kv := &KVServer{
		kv: make(map[string]versionedValue),
	}
	return kv
}

// Get returns the value and version for args.Key, if args.Key
// exists. Otherwise, Get returns ErrNoKey.
func (kv *KVServer) Get(args *rpc.GetArgs, reply *rpc.GetReply) {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	v, ok := kv.kv[args.Key]
	if !ok {
		reply.Err = rpc.ErrNoKey
		return
	}
	reply.Value = v.value
	reply.Version = v.version
	reply.Err = rpc.OK
}

// Update the value for a key if args.Version matches the version of
// the key on the server. If versions don't match, return ErrVersion.
// If the key doesn't exist, Put installs the value if the
// args.Version is 0, and returns ErrNoKey otherwise.
func (kv *KVServer) Put(args *rpc.PutArgs, reply *rpc.PutReply) {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	v, ok := kv.kv[args.Key]
	if !ok {
		// The key does not exist.  Only a Put with version 0 may create
		// it; any other version means the Put is based on a stale view.
		if args.Version != 0 {
			reply.Err = rpc.ErrNoKey
			return
		}
		kv.kv[args.Key] = versionedValue{value: args.Value, version: 1}
		reply.Err = rpc.OK
		return
	}

	if v.version != args.Version {
		reply.Err = rpc.ErrVersion
		return
	}
	kv.kv[args.Key] = versionedValue{value: args.Value, version: v.version + 1}
	reply.Err = rpc.OK
}



// You can ignore all arguments; they are for replicated KVservers
func StartKVServer(tc *tester.TesterClnt, ends []*labrpc.ClientEnd, gid tester.Tgid, srv int, persister *tester.Persister) []any {
	kv := MakeKVServer()
	return []any{kv}
}
