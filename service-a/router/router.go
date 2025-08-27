package router

import (
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"net/http"
	"service-a/handler"
)

func NewRouter(h *handler.APIHandler) http.Handler {
	mux := http.NewServeMux()

	processHandler := http.HandlerFunc(h.ProcessHandler)
	otelHandler := otelhttp.NewHandler(processHandler, "ProcessHandler")

	mux.Handle("/process", otelHandler)

	return mux
}
