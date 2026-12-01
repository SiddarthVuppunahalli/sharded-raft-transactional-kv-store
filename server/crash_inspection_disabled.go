//go:build !txncrashtest

package server

import "net/http"

func registerCrashInspection(*http.ServeMux, *Node) {}
