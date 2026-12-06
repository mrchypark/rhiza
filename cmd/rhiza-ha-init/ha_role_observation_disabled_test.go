//go:build !rhiza_local_testhooks

package main

import (
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/node"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestHARoleEndpointAbsentInDefaultBuild(t *testing.T) {
	t.Setenv("RHIZA_TEST_HA_ROLE", "1")
	handler, err := managedHandler(&managedsql.Host{}, "private-admin")
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodGet, "/debug/ha-role", nil)
	request.Header.Set("Authorization", "Bearer private-admin")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusNotFound {
		t.Fatalf("default build exposed role route: %d", response.Code)
	}
	for _, typ := range []reflect.Type{reflect.TypeOf((*quepaxa.Core)(nil)), reflect.TypeOf((*node.Node)(nil)), reflect.TypeOf((*managedsql.Host)(nil))} {
		if _, ok := typ.MethodByName("ObserveHARole"); ok {
			t.Fatal("default build exposed role observation method", typ)
		}
	}
}
