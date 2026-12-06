//go:build !rhiza_local_testhooks

package main

import (
	"net/http"

	"github.com/mrchypark/rhiza/pkg/managedsql"
)

func registerHARoleObservation(*http.ServeMux, *managedsql.Host) {}
