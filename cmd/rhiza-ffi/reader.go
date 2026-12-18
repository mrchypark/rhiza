//go:build cgo

package main

/*
#include <stdint.h>
#include <stddef.h>
*/
import "C"

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/json/jsontext"
	"math"
	"sync"
	"unsafe"

	"github.com/mrchypark/rhiza"
)

// RhizaReader has its own allowlist. Its result uses the same ownership as
// RhizaBuffer: the caller returns the allocation with RhizaFree.
//
//export RhizaReader
func RhizaReader(handle C.uint64_t, data unsafe.Pointer, length C.size_t, size *C.size_t) unsafe.Pointer {
	if size == nil {
		return nil
	}
	b := cBuffer(goReader(uint64(handle), copiedInput(data, length)))
	*size = b.len
	return b.data
}

type readerEntry struct {
	reader *rhiza.ReadReplica
	ctx    context.Context
	cancel context.CancelFunc
	active sync.WaitGroup
}

// Protected by ffiRegistry. Share allocation, never dispatch: a reader handle
// cannot identify a writable Db, even when both are open in one process.
var readerHandles = make(map[uint64]*readerEntry)

func goReader(handle uint64, input []byte) []byte {
	var call callEnvelope
	if validInput(input) != nil || !jsontext.Value(input).IsValid() || decodeStrict(input, &call) != nil {
		return marshalError("invalid_request", "invalid reader call")
	}
	trimmedReq := bytes.TrimSpace(call.Request)
	if len(trimmedReq) == 0 || trimmedReq[0] != '{' {
		return marshalError("invalid_request", "invalid reader call")
	}
	if handle == 0 && call.Operation == "open" {
		return openReader(call.Request)
	}
	ffiRegistry.Lock()
	entry := readerHandles[handle]
	if entry != nil {
		if call.Operation == "close" {
			delete(readerHandles, handle)
		} else {
			entry.active.Add(1)
		}
	}
	ffiRegistry.Unlock()
	if entry == nil {
		return marshalError("invalid_handle", "unknown or closed reader")
	}
	if call.Operation == "close" {
		entry.cancel()
		entry.active.Wait()
		if err := entry.reader.Close(); err != nil {
			return marshalError(errorCode(err), "reader close failed")
		}
		return dataJSON(nil)
	}
	defer entry.active.Done()
	ctx, cancel := context.WithTimeout(entry.ctx, defaultTimeout)
	defer cancel()
	switch call.Operation {
	case "ready":
		return dataJSON(entry.reader.Ready())
	case "status":
		status := entry.reader.Status()
		if status.LastError != "" {
			status.LastError = "reader sync failed"
		}
		return dataJSON(status)
	case "sync":
		if err := entry.reader.Sync(ctx); err != nil {
			return marshalError(errorCode(err), "reader sync failed")
		}
		return dataJSON(nil)
	case "kv_get":
		var wire struct {
			Key *string `json:"key_b64"`
		}
		if decodeStrict(call.Request, &wire) != nil {
			return marshalError("invalid_request", "invalid local key")
		}
		key, err := managedRawBytes(wire.Key, 1024)
		if err != nil {
			return marshalError("invalid_request", "invalid local key")
		}
		result, err := entry.reader.KVGet(ctx, rhiza.KVGetRequest{Key: string(key), Consistency: "local"})
		if err != nil {
			return marshalError(errorCode(err), "reader KV lookup failed")
		}
		return dataJSON(managedKVGetWire(result))
	case "request_status":
		selector, err := decodeManagedRequestSelector(call.Request, false)
		if err != nil || selector == nil || (selector.Kind != "sql" && selector.Kind != "kv") {
			return marshalError("invalid_request", "expected SQL or KV request selector")
		}
		result, err := entry.reader.RequestStatus(ctx, *selector)
		if err != nil {
			return marshalError(errorCode(err), "reader request status failed")
		}
		return dataJSON(managedStatusWire(selector.Kind, result))
	case "query":
		var req rhiza.QueryRequest
		if decodeStrict(call.Request, &req) != nil || req.Consistency != "" && req.Consistency != "local" {
			return marshalError("invalid_request", "reader requires a local query")
		}
		result, err := entry.reader.Query(ctx, req)
		if err != nil {
			return marshalError(errorCode(err), "reader query failed")
		}
		return dataJSON(result)
	default:
		return marshalError("invalid_request", "unsupported reader operation")
	}
}

func openReader(raw json.RawMessage) []byte {
	var cfg rhiza.ManagedReplicaConfig
	if decodeStrict(raw, &cfg) != nil {
		return marshalError("invalid_request", "invalid managed reader config")
	}
	ctx, cancel := context.WithCancel(context.Background())
	reader, err := rhiza.OpenManagedReadReplica(ctx, cfg)
	if err != nil {
		cancel()
		return marshalError(errorCode(err), "managed reader open failed")
	}
	ffiRegistry.Lock()
	handle := ffiRegistry.next
	if handle == 0 || handle == math.MaxUint64 {
		ffiRegistry.Unlock()
		cancel()
		_ = reader.Close()
		return marshalError("handle_exhausted", "Rhiza handle space exhausted")
	}
	ffiRegistry.next++
	readerHandles[handle] = &readerEntry{reader: reader, ctx: ctx, cancel: cancel}
	ffiRegistry.Unlock()
	return dataJSON(handle)
}
