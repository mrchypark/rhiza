//go:build cgo

package main

/*
#include <stdlib.h>
#include <stdint.h>
typedef struct { void *data; size_t len; } RhizaBuffer;
*/
import "C"

import (
	"bytes"
	"context"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"sync"
	"time"
	"unsafe"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/managedruntime"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
)

const (
	maxInputBytes    = 16 << 20
	defaultTimeout   = 30 * time.Second
	operatorShutdown = 30 * time.Second
	maxSubscriptions = 64
)

type ffiEntry struct {
	local         bool
	db            *rhiza.DB
	managed       *managedsql.Host
	runtime       *managedruntime.Runtime
	guarded       bool
	cleanup       func() error
	repairDone    <-chan struct{}
	ctx           context.Context
	cancel        context.CancelFunc
	mu            sync.Mutex
	active        int
	closed        bool
	drained       chan struct{}
	nextSub       uint64
	pendingSubs   int
	subscriptions map[uint64]*ffiSubscription
	operator      *http.Server
}

type ffiSubscription struct {
	ch     <-chan []byte
	tipCh  <-chan uint64
	cancel func()
	ctx    context.Context
	stop   context.CancelFunc
}

var ffiRegistry = struct {
	sync.RWMutex
	next uint64
	m    map[uint64]*ffiEntry
}{next: 1, m: make(map[uint64]*ffiEntry)}

type ffiDataEnvelope struct {
	Data any `json:"data"`
}

type ffiEnvelope struct {
	Data  any       `json:"data,omitempty"`
	Error *ffiError `json:"error,omitempty"`
}

type ffiError struct {
	Code            string              `json:"code"`
	Message         string              `json:"message"`
	MutationContext *ffiMutationContext `json:"mutation_context,omitempty"`
}

type ffiMutationContext struct {
	Kind             string `json:"kind"`
	RequestID        []byte `json:"request_id_b64"`
	Slot             uint64 `json:"slot"`
	RetryThroughSlot uint64 `json:"retry_through_slot"`
}

func (e *ffiError) Error() string { return e.Message }

type callEnvelope struct {
	Operation  string          `json:"operation"`
	Request    json.RawMessage `json:"request"`
	Durability string          `json:"durability,omitempty"`
}

func main() {}

// RhizaOpen accepts a JSON rhiza.Config or {"app_from_env":true}.
// Only the app request returns a mode alongside the handle.
//
//export RhizaOpen
func RhizaOpen(data unsafe.Pointer, length C.size_t) C.RhizaBuffer {
	return cBuffer(goOpen(copiedInput(data, length)))
}

// RhizaOpenManaged opens only the verified in-cluster managed SQL profile.
// It does not start an application or legacy operator HTTP listener.
//
//export RhizaOpenManaged
func RhizaOpenManaged(data unsafe.Pointer, length C.size_t) C.RhizaBuffer {
	return cBuffer(goOpenManaged(copiedInput(data, length)))
}

// RhizaOpenFromEnv opens an embedded DB from the process RHIZA_* configuration.
//
//export RhizaOpenFromEnv
func RhizaOpenFromEnv() C.RhizaBuffer { return cBuffer(goOpenFromEnv()) }

// RhizaCall invokes one public embedded DB operation.
//
//export RhizaCall
func RhizaCall(handle C.uint64_t, data unsafe.Pointer, length C.size_t, timeoutMS C.uint64_t) C.RhizaBuffer {
	return cBuffer(goCall(uint64(handle), copiedInput(data, length), uint64(timeoutMS)))
}

// RhizaClose cancels active calls, waits for them, and closes the DB.
//
//export RhizaClose
func RhizaClose(handle C.uint64_t) C.RhizaBuffer { return cBuffer(goClose(uint64(handle))) }

// RhizaStartOperator starts the private recovery-only HTTP listener and returns
// its bound address. It may be called once for each DB handle.
//
//export RhizaStartOperator
func RhizaStartOperator(handle C.uint64_t, address unsafe.Pointer, length C.size_t) C.RhizaBuffer {
	return cBuffer(goStartOperator(uint64(handle), copiedInput(address, length)))
}

// RhizaFree frees a buffer returned by RhizaOpen, RhizaCall, or RhizaClose.
//
//export RhizaFree
func RhizaFree(buffer C.RhizaBuffer) { C.free(buffer.data) }

func copiedInput(data unsafe.Pointer, length C.size_t) []byte {
	if uint64(length) > maxInputBytes {
		return nil
	}
	if data == nil && length != 0 {
		return nil
	}
	if length == 0 {
		return []byte{}
	}
	return C.GoBytes(data, C.int(length))
}

func cBuffer(data []byte) C.RhizaBuffer {
	if len(data) == 0 {
		return C.RhizaBuffer{}
	}
	return C.RhizaBuffer{data: C.CBytes(data), len: C.size_t(len(data))}
}

func goOpen(input []byte) []byte {
	return goOpenContext(context.Background(), input)
}

func goOpenContext(parent context.Context, input []byte) []byte {
	if err := validInput(input); err != nil {
		return errorJSON(err)
	}
	if bytes.Equal(bytes.TrimSpace(input), []byte("null")) {
		return errorJSON(&ffiError{Code: "invalid_request", Message: "open config must be an object"})
	}
	var config rhiza.Config
	if err := decodeStrict(input, &config); err != nil {
		var app struct {
			FromEnv bool `json:"app_from_env"`
		}
		if jsonv2.Unmarshal(input, &app, jsonv2.RejectUnknownMembers(true)) != nil || !app.FromEnv {
			return errorJSON(&ffiError{Code: "invalid_request", Message: "invalid open request: " + err.Error()})
		}
		cfg, err := managedruntime.AppConfigFromEnvironment()
		if err != nil {
			return marshalError("invalid_request", "invalid application environment")
		}
		if cfg == nil {
			return openManaged(parent, []byte("{}"), true)
		}
		return openDirect(parent, *cfg, true)
	}
	return openDirect(parent, config, false)
}

func openDirect(parent context.Context, config rhiza.Config, app bool) []byte {
	if rejection := rejectGuardedDirect(); rejection != nil {
		return rejection
	}
	db, err := rhiza.Open(parent, config)
	if err != nil {
		if db != nil {
			_ = db.Close()
		}
		return errorJSON(err)
	}
	ctx, cancel := context.WithCancel(parent)
	entry := &ffiEntry{db: db, ctx: ctx, cancel: cancel, drained: make(chan struct{}), nextSub: 1, subscriptions: make(map[uint64]*ffiSubscription)}
	entry.local = config.Local
	return registerOpenedEntry(entry, app)
}

func goOpenFromEnv() []byte {
	if rejection := rejectGuardedDirect(); rejection != nil {
		return rejection
	}
	config, err := rhiza.ConfigFromEnv()
	if err != nil {
		return errorJSON(err)
	}
	input, err := json.Marshal(config)
	if err != nil {
		return errorJSON(err)
	}
	return goOpen(input)
}

func goStartOperator(handle uint64, input []byte) []byte {
	if err := validInput(input); err != nil {
		return errorJSON(err)
	}
	address := string(bytes.TrimSpace(input))
	if address == "" {
		return errorJSON(&ffiError{Code: "invalid_request", Message: "operator address is required"})
	}
	entry, release, err := acquire(handle)
	if err != nil {
		return errorJSON(err)
	}
	defer release()
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if entry.closed {
		return errorJSON(&ffiError{Code: "closed", Message: "Rhiza handle is closing"})
	}
	if entry.operator != nil {
		return errorJSON(&ffiError{Code: "invalid_request", Message: "operator listener is already running"})
	}
	if entry.local {
		return errorJSON(&ffiError{Code: "invalid_request", Message: "local mode does not support an operator listener"})
	}
	if entry.managed != nil {
		return marshalError("invalid_request", "managed SQL handle has no legacy operator listener")
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return errorJSON(err)
	}
	handler := entry.db.OperatorHandler()
	server := &http.Server{ReadHeaderTimeout: 5 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		entry.mu.Lock()
		if entry.closed {
			entry.mu.Unlock()
			http.Error(w, "Rhiza is closing", http.StatusServiceUnavailable)
			return
		}
		entry.active++
		entry.mu.Unlock()
		defer entry.releaseActivity()
		handler.ServeHTTP(w, r)
	})}
	entry.operator = server
	go func() { _ = server.Serve(listener) }()
	return dataJSON(map[string]string{"address": listener.Addr().String()})
}

func goCall(handle uint64, input []byte, timeoutMS uint64) []byte {
	if err := validInput(input); err != nil {
		return errorJSON(err)
	}
	var err error
	entry, release, err := acquire(handle)
	if err != nil {
		return errorJSON(err)
	}
	defer release()
	timeout, err := timeoutDuration(timeoutMS)
	if err != nil {
		return errorJSON(&ffiError{Code: "invalid_request", Message: err.Error()})
	}
	ctx, cancel := context.WithTimeout(entry.ctx, timeout)
	defer cancel()
	var call callEnvelope
	if err := decodeStrict(input, &call); err != nil {
		return errorJSON(&ffiError{Code: "invalid_request", Message: "invalid call request: " + err.Error()})
	}
	if call.Operation == "" || len(call.Request) == 0 || bytes.Equal(bytes.TrimSpace(call.Request), []byte("null")) {
		return errorJSON(&ffiError{Code: "invalid_request", Message: "operation and request are required"})
	}
	switch call.Durability {
	case "":
	case "async":
		ctx = rhiza.WithAsyncWrite(ctx)
	case "before-ack":
		ctx = rhiza.WithBeforeAckWrite(ctx)
	default:
		return errorJSON(&ffiError{Code: "invalid_request", Message: "durability must be \"async\" or \"before-ack\""})
	}
	result, err := dispatch(ctx, entry, call)
	if err != nil {
		if entry.managed != nil {
			return marshalFFIError(entry.operationError(call.Operation, err))
		}
		var syntax *json.SyntaxError
		var typeError *json.UnmarshalTypeError
		if errors.As(err, &syntax) || errors.As(err, &typeError) {
			return errorJSON(&ffiError{Code: "invalid_request", Message: err.Error()})
		}
		return errorJSON(err)
	}
	return dataJSON(result)
}

func goClose(handle uint64) []byte {
	ffiRegistry.Lock()
	entry, ok := ffiRegistry.m[handle]
	if ok {
		delete(ffiRegistry.m, handle)
	}
	ffiRegistry.Unlock()
	if !ok {
		return errorJSON(&ffiError{Code: "invalid_handle", Message: "unknown or closed Rhiza handle"})
	}
	entry.mu.Lock()
	entry.closed = true
	entry.cancel()
	operator := entry.operator
	entry.operator = nil
	subscriptions := make([]*ffiSubscription, 0, len(entry.subscriptions))
	for _, sub := range entry.subscriptions {
		subscriptions = append(subscriptions, sub)
	}
	entry.subscriptions = nil
	if entry.active == 0 {
		close(entry.drained)
	}
	entry.mu.Unlock()
	if operator != nil {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), operatorShutdown)
		err := operator.Shutdown(shutdownCtx)
		cancel()
		if err != nil {
			_ = operator.Close()
		}
	}
	for _, sub := range subscriptions {
		sub.stop()
		sub.cancel()
	}
	<-entry.drained
	if err := entry.closeOwned(); err != nil {
		if entry.managed != nil {
			return marshalError(errorCode(err), "managed close failed")
		}
		return errorJSON(err)
	}
	return dataJSON(nil)
}

func acquire(handle uint64) (*ffiEntry, func(), error) {
	ffiRegistry.RLock()
	entry := ffiRegistry.m[handle]
	ffiRegistry.RUnlock()
	if entry == nil {
		return nil, nil, &ffiError{Code: "invalid_handle", Message: "unknown or closed Rhiza handle"}
	}
	entry.mu.Lock()
	if entry.closed {
		entry.mu.Unlock()
		return nil, nil, &ffiError{Code: "closed", Message: "Rhiza handle is closing"}
	}
	entry.active++
	entry.mu.Unlock()
	return entry, entry.releaseActivity, nil
}

func (entry *ffiEntry) releaseActivity() {
	entry.mu.Lock()
	entry.active--
	if entry.closed && entry.active == 0 {
		close(entry.drained)
	}
	entry.mu.Unlock()
}

func timeoutDuration(ms uint64) (time.Duration, error) {
	if ms == 0 {
		return defaultTimeout, nil
	}
	if ms > uint64(math.MaxInt64/int64(time.Millisecond)) {
		return 0, fmt.Errorf("timeout_ms overflows duration")
	}
	return time.Duration(ms) * time.Millisecond, nil
}

func validInput(input []byte) error {
	if input == nil {
		return &ffiError{Code: "invalid_request", Message: "input is nil or exceeds 16 MiB"}
	}
	if len(input) > maxInputBytes {
		return &ffiError{Code: "invalid_request", Message: "input exceeds 16 MiB"}
	}
	return nil
}

func decodeStrict(input []byte, value any) error {
	decoder := json.NewDecoder(bytes.NewReader(input))
	decoder.UseNumber()
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return err
	}
	if decoder.Decode(&struct{}{}) != io.EOF {
		return fmt.Errorf("trailing JSON data")
	}
	return nil
}

func dispatch(ctx context.Context, entry *ffiEntry, call callEnvelope) (any, error) {
	if entry.managed != nil {
		return dispatchManaged(ctx, entry, call)
	}
	db := entry.db
	decode := func(target any) error {
		if err := decodeStrict(call.Request, target); err != nil {
			return &ffiError{Code: "invalid_request", Message: err.Error()}
		}
		return nil
	}
	switch call.Operation {
	case "notify_publish":
		var r rhiza.NotifyCommand
		if err := decode(&r); err != nil {
			return nil, err
		}
		return db.NotifyPublish(ctx, r)
	case "notify_subscribe":
		var r struct {
			Topic string `json:"topic"`
		}
		if err := decode(&r); err != nil {
			return nil, err
		}
		return entry.subscribe(r.Topic)
	case "notify_recv":
		var r struct {
			SubscriptionID uint64 `json:"subscription_id"`
		}
		if err := decode(&r); err != nil {
			return nil, err
		}
		return entry.recv(ctx, r.SubscriptionID)
	case "notify_unsubscribe":
		var r struct {
			SubscriptionID uint64 `json:"subscription_id"`
		}
		if err := decode(&r); err != nil {
			return nil, err
		}
		return nil, entry.unsubscribe(r.SubscriptionID)
	case "notification_drops":
		if err := decode(&struct{}{}); err != nil {
			return nil, err
		}
		return db.NotificationDrops(), nil
	case "watch_tip":
		if err := decode(&struct{}{}); err != nil {
			return nil, err
		}
		return entry.subscribeTip(false, nil)
	case "watch_tables":
		var r struct {
			Tables []string `json:"tables"`
		}
		if err := decode(&r); err != nil {
			return nil, err
		}
		return entry.subscribeTip(true, r.Tables)
	case "tip_recv":
		var r struct {
			SubscriptionID uint64 `json:"subscription_id"`
		}
		if err := decode(&r); err != nil {
			return nil, err
		}
		return entry.recvTip(ctx, r.SubscriptionID)
	case "tip_unsubscribe":
		var r struct {
			SubscriptionID uint64 `json:"subscription_id"`
		}
		if err := decode(&r); err != nil {
			return nil, err
		}
		return nil, entry.unsubscribe(r.SubscriptionID)
	case "ephemeral_publish":
		var r struct {
			Topic   string `json:"topic"`
			Payload []byte `json:"payload"`
		}
		if err := decode(&r); err != nil {
			return nil, err
		}
		return nil, db.EphemeralPublish(ctx, r.Topic, r.Payload)
	case "ephemeral_subscribe":
		var r struct {
			Topic string `json:"topic"`
		}
		if err := decode(&r); err != nil {
			return nil, err
		}
		return entry.subscribeEphemeral(r.Topic)
	case "ephemeral_recv":
		var r struct {
			SubscriptionID uint64 `json:"subscription_id"`
		}
		if err := decode(&r); err != nil {
			return nil, err
		}
		return entry.recv(ctx, r.SubscriptionID)
	case "ephemeral_unsubscribe":
		var r struct {
			SubscriptionID uint64 `json:"subscription_id"`
		}
		if err := decode(&r); err != nil {
			return nil, err
		}
		return nil, entry.unsubscribe(r.SubscriptionID)
	case "ephemeral_drops":
		if err := decode(&struct{}{}); err != nil {
			return nil, err
		}
		return db.EphemeralDrops(), nil
	case "execute", "execute_returning":
		var r rhiza.ExecuteRequest
		if err := decode(&r); err != nil {
			return nil, err
		}
		if call.Operation == "execute" {
			return db.Execute(ctx, r)
		}
		return db.ExecuteReturning(ctx, r)
	case "query":
		var r rhiza.QueryRequest
		if err := decode(&r); err != nil {
			return nil, err
		}
		return db.Query(ctx, r)
	case "kv_get":
		var r rhiza.KVGetRequest
		if err := decode(&r); err != nil {
			return nil, err
		}
		return db.KVGet(ctx, r)
	case "kv_put":
		var r rhiza.KVMutationRequest
		if err := decode(&r); err != nil {
			return nil, err
		}
		return db.KVPut(ctx, r)
	case "kv_delete":
		var r rhiza.KVMutationRequest
		if err := decode(&r); err != nil {
			return nil, err
		}
		return db.KVDelete(ctx, r)
	case "kv_cas":
		var r rhiza.KVMutationRequest
		if err := decode(&r); err != nil {
			return nil, err
		}
		return db.KVCAS(ctx, r)
	case "graph_execute":
		var r rhiza.GraphCommand
		if err := decode(&r); err != nil {
			return nil, err
		}
		return db.GraphExecute(ctx, r)
	case "graph_query":
		var r rhiza.GraphQueryRequest
		if err := decode(&r); err != nil {
			return nil, err
		}
		return db.GraphQuery(ctx, r)
	case "graph_reachable":
		var r rhiza.GraphReachableRequest
		if err := decode(&r); err != nil {
			return nil, err
		}
		return db.GraphReachable(ctx, r)
	case "graph_stream_read":
		var r rhiza.GraphStreamReadRequest
		if err := decode(&r); err != nil {
			return nil, err
		}
		return db.GraphStreamRead(ctx, r)
	case "graph_stream_offset":
		var r rhiza.GraphStreamOffsetRequest
		if err := decode(&r); err != nil {
			return nil, err
		}
		return db.GraphStreamOffset(ctx, r)
	case "set_graph_stream_offset":
		var r rhiza.GraphStreamOffsetRequest
		if err := decode(&r); err != nil {
			return nil, err
		}
		return nil, db.SetGraphStreamOffset(ctx, r)
	case "trim_graph_stream":
		var r rhiza.GraphStreamTrimRequest
		if err := decode(&r); err != nil {
			return nil, err
		}
		return nil, db.TrimGraphStream(ctx, r)
	case "request_status":
		var r rhiza.RequestStatusRequest
		if err := decode(&r); err != nil {
			return nil, err
		}
		return db.RequestStatus(ctx, r)
	case "membership_change":
		var r rhiza.MembershipChange
		if err := decode(&r); err != nil {
			return nil, err
		}
		return nil, db.ChangeMembership(ctx, r)
	case "membership_status":
		if err := decode(&struct{}{}); err != nil {
			return nil, err
		}
		return db.MembershipStatus()
	case "membership_abort":
		var r rhiza.MembershipChange
		if err := decode(&r); err != nil {
			return nil, err
		}
		return nil, db.AbortMembership(ctx, r)
	case "ready":
		return db.Ready(), nil
	case "object_store_stats":
		stats, ok := db.ObjectStoreStats()
		return map[string]any{"stats": stats, "available": ok}, nil
	default:
		return nil, &ffiError{Code: "invalid_request", Message: "unknown operation: " + call.Operation}
	}
}

func (entry *ffiEntry) subscribe(topic string) (map[string]uint64, error) {
	entry.mu.Lock()
	if entry.closed {
		entry.mu.Unlock()
		return nil, &ffiError{Code: "closed", Message: "Rhiza handle is closing"}
	}
	if len(entry.subscriptions)+entry.pendingSubs >= maxSubscriptions {
		entry.mu.Unlock()
		return nil, &ffiError{Code: "overloaded", Message: "notification subscription limit reached"}
	}
	entry.pendingSubs++
	entry.mu.Unlock()

	ch, cancel, err := entry.db.NotifySubscribe(topic)
	if err != nil {
		entry.mu.Lock()
		entry.pendingSubs--
		entry.mu.Unlock()
		return nil, err
	}
	ctx, stop := context.WithCancel(entry.ctx)
	entry.mu.Lock()
	entry.pendingSubs--
	if entry.closed {
		entry.mu.Unlock()
		stop()
		cancel()
		return nil, &ffiError{Code: "closed", Message: "Rhiza handle is closing"}
	}
	id := entry.nextSub
	if id == 0 || id == math.MaxUint64 {
		entry.mu.Unlock()
		stop()
		cancel()
		return nil, &ffiError{Code: "handle_exhausted", Message: "notification subscription space exhausted"}
	}
	entry.nextSub++
	entry.subscriptions[id] = &ffiSubscription{ch: ch, cancel: cancel, ctx: ctx, stop: stop}
	entry.mu.Unlock()
	return map[string]uint64{"subscription_id": id}, nil
}

func (entry *ffiEntry) recv(ctx context.Context, id uint64) (map[string][]byte, error) {
	entry.mu.Lock()
	sub := entry.subscriptions[id]
	entry.mu.Unlock()
	if sub == nil || sub.ch == nil {
		return nil, &ffiError{Code: "invalid_subscription", Message: "unknown or closed notification subscription"}
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-sub.ctx.Done():
		return nil, context.Canceled
	case payload, ok := <-sub.ch:
		if !ok {
			return nil, context.Canceled
		}
		return map[string][]byte{"payload": payload}, nil
	}
}

func (entry *ffiEntry) subscribeTip(byTables bool, tables []string) (map[string]uint64, error) {
	entry.mu.Lock()
	if entry.closed {
		entry.mu.Unlock()
		return nil, &ffiError{Code: "closed", Message: "Rhiza handle is closing"}
	}
	if len(entry.subscriptions)+entry.pendingSubs >= maxSubscriptions {
		entry.mu.Unlock()
		return nil, &ffiError{Code: "overloaded", Message: "subscription limit reached"}
	}
	entry.pendingSubs++
	entry.mu.Unlock()

	var (
		ch     <-chan uint64
		cancel func()
		err    error
	)
	if entry.managed != nil {
		if !byTables {
			ch, cancel, err = entry.managed.WatchTip()
		} else {
			ch, cancel, err = entry.managed.WatchTables(tables...)
		}
	} else {
		if !byTables {
			ch, cancel, err = entry.db.WatchTip()
		} else {
			ch, cancel, err = entry.db.WatchTables(tables...)
		}
	}
	if err != nil {
		entry.mu.Lock()
		entry.pendingSubs--
		entry.mu.Unlock()
		return nil, err
	}
	return entry.registerSubscription(nil, ch, cancel)
}

func (entry *ffiEntry) subscribeEphemeral(topic string) (map[string]uint64, error) {
	entry.mu.Lock()
	if entry.closed {
		entry.mu.Unlock()
		return nil, &ffiError{Code: "closed", Message: "Rhiza handle is closing"}
	}
	if len(entry.subscriptions)+entry.pendingSubs >= maxSubscriptions {
		entry.mu.Unlock()
		return nil, &ffiError{Code: "overloaded", Message: "subscription limit reached"}
	}
	entry.pendingSubs++
	entry.mu.Unlock()

	var (
		ch     <-chan []byte
		cancel func()
		err    error
	)
	if entry.managed != nil {
		ch, cancel, err = entry.managed.EphemeralSubscribe(topic)
	} else {
		ch, cancel, err = entry.db.EphemeralSubscribe(topic)
	}
	if err != nil {
		entry.mu.Lock()
		entry.pendingSubs--
		entry.mu.Unlock()
		return nil, err
	}
	return entry.registerSubscription(ch, nil, cancel)
}

func (entry *ffiEntry) registerSubscription(ch <-chan []byte, tipCh <-chan uint64, cancel func()) (map[string]uint64, error) {
	ctx, stop := context.WithCancel(entry.ctx)
	entry.mu.Lock()
	entry.pendingSubs--
	if entry.closed {
		entry.mu.Unlock()
		stop()
		cancel()
		return nil, &ffiError{Code: "closed", Message: "Rhiza handle is closing"}
	}
	id := entry.nextSub
	if id == 0 || id == math.MaxUint64 {
		entry.mu.Unlock()
		stop()
		cancel()
		return nil, &ffiError{Code: "handle_exhausted", Message: "subscription space exhausted"}
	}
	entry.nextSub++
	entry.subscriptions[id] = &ffiSubscription{ch: ch, tipCh: tipCh, cancel: cancel, ctx: ctx, stop: stop}
	entry.mu.Unlock()
	return map[string]uint64{"subscription_id": id}, nil
}

func (entry *ffiEntry) recvTip(ctx context.Context, id uint64) (map[string]uint64, error) {
	entry.mu.Lock()
	sub := entry.subscriptions[id]
	entry.mu.Unlock()
	if sub == nil || sub.tipCh == nil {
		return nil, &ffiError{Code: "invalid_subscription", Message: "unknown or closed tip subscription"}
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-sub.ctx.Done():
		return nil, context.Canceled
	case tip, ok := <-sub.tipCh:
		if !ok {
			return nil, context.Canceled
		}
		return map[string]uint64{"tip": tip}, nil
	}
}

func (entry *ffiEntry) unsubscribe(id uint64) error {
	entry.mu.Lock()
	sub := entry.subscriptions[id]
	if sub != nil {
		delete(entry.subscriptions, id)
	}
	entry.mu.Unlock()
	if sub == nil {
		return &ffiError{Code: "invalid_subscription", Message: "unknown or closed notification subscription"}
	}
	sub.stop()
	sub.cancel()
	return nil
}

func dataJSON(value any) []byte {
	b, err := json.Marshal(ffiDataEnvelope{Data: value})
	if err != nil {
		return marshalError("internal", "encode response: "+err.Error())
	}
	return b
}
func errorJSON(err error) []byte {
	var typed *ffiError
	if errors.As(err, &typed) {
		return marshalFFIError(typed)
	}
	return marshalError(errorCode(err), err.Error())
}
func marshalError(code, message string) []byte {
	return marshalFFIError(&ffiError{Code: code, Message: message})
}
func managedError(err error) *ffiError {
	result := &ffiError{Code: errorCode(err), Message: "managed operation rejected"}
	if captured, ok := managedsql.MutationErrorContext(err); ok {
		result.MutationContext = &ffiMutationContext{Kind: captured.Kind, RequestID: bytes.Clone(captured.RequestID), Slot: captured.Slot, RetryThroughSlot: captured.RetryThroughSlot}
	}
	return result
}

func managedCallError(operation string, err error) *ffiError {
	var result *ffiError
	if !errors.As(err, &result) {
		result = managedError(err)
	}
	switch operation {
	case "execute", "query", "ready", "request_status", "recover_pending", "recover_pending_detailed",
		"kv_put", "kv_delete", "kv_cas", "kv_get", "graph_execute", "graph_query", "graph_reachable", "graph_changes", "graph_stream_read", "graph_stream_offset",
		"watch_tip", "watch_tables", "tip_recv", "tip_unsubscribe",
		"ephemeral_publish", "ephemeral_subscribe", "ephemeral_recv", "ephemeral_unsubscribe", "ephemeral_drops":
	default:
		operation = "unsupported"
	}
	code := result.Code
	switch code {
	case "internal", "commit_unknown", "kv_recovery_required", "kv_not_submitted", "sql_recovery_required", "sql_not_submitted", "timeout", "canceled", "invalid_request", "invalid_subscription", "closed", "handle_exhausted", "not_ready", "quorum_unavailable", "request_conflict", "durability_unavailable", "overloaded", "graph_resource_limit", "read_version_mismatch":
	default:
		code = "unclassified"
	}
	cause := "unclassified"
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		cause = "deadline"
	case errors.Is(err, context.Canceled):
		cause = "canceled"
	case errors.Is(err, rhiza.ErrQuorumUnavailable):
		cause = "quorum_unavailable"
	case errors.Is(err, rhiza.ErrDurabilityUnavailable):
		cause = "durability_unavailable"
	case errors.Is(err, rhiza.ErrNotReady):
		cause = "not_ready"
	case errors.Is(err, network.ErrOverloaded):
		cause = "overloaded"
	case errors.Is(err, rhiza.ErrRequestConflict):
		cause = "request_conflict"
	}
	known, slot, retry := false, uint64(0), uint64(0)
	if result.MutationContext != nil {
		known, slot, retry = true, result.MutationContext.Slot, result.MutationContext.RetryThroughSlot
	}
	// Only fixed labels and already captured numeric context. Never log the
	// original error/message, request ID, input, SQL or provider/profile data.
	log.Printf("managed operation unavailable operation=%s code=%s cause=%s context_known=%t slot=%d retry=%d", operation, code, cause, known, slot, retry)
	return result
}
func marshalFFIError(value *ffiError) []byte {
	b, err := json.Marshal(ffiEnvelope{Error: value})
	if err != nil {
		return []byte(`{"error":{"code":"internal","message":"encode error"}}`)
	}
	return b
}
func errorCode(err error) string {
	switch {
	case errors.Is(err, rhiza.ErrCommitUnknown):
		return "commit_unknown"
	case errors.Is(err, managedsql.ErrKVNotSubmitted):
		var pre *managedsql.KVNotSubmittedError
		if errors.As(err, &pre) && pre.RecoveryRequired {
			return "kv_recovery_required"
		}
		return "kv_not_submitted"
	case errors.Is(err, managedsql.ErrSQLNotSubmitted):
		var pre *managedsql.SQLNotSubmittedError
		if errors.As(err, &pre) && pre.RecoveryRequired {
			return "sql_recovery_required"
		}
		return "sql_not_submitted"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, rhiza.ErrInvalidRequest):
		return "invalid_request"
	case errors.Is(err, rhiza.ErrGraphResourceLimit):
		return "graph_resource_limit"
	case errors.Is(err, rhiza.ErrReadVersionMismatch):
		return "read_version_mismatch"
	case errors.Is(err, rhiza.ErrNotReady):
		return "not_ready"
	case errors.Is(err, rhiza.ErrQuorumUnavailable):
		return "quorum_unavailable"
	case errors.Is(err, rhiza.ErrRequestConflict):
		return "request_conflict"
	case errors.Is(err, rhiza.ErrDurabilityUnavailable):
		return "durability_unavailable"
	case errors.Is(err, network.ErrOverloaded):
		return "overloaded"
	default:
		return "internal"
	}
}
