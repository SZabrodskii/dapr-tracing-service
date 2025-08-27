package logger

import (
	"github.com/uptrace/opentelemetry-go-extra/otelzap"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"os"
)

func NewLogger(service string) *otelzap.Logger {
	os.MkdirAll("app/logs", os.ModePerm)
	logPath := "app/logs/" + service + ".log"

	cfg := zap.NewProductionConfig()
	cfg.OutputPaths = []string{logPath, "stdout"}
	cfg.EncoderConfig.TimeKey = "ts"
	cfg.EncoderConfig.EncodeTime = zapcore.RFC3339TimeEncoder

	zl, err := cfg.Build()
	if err != nil {
		panic(err)
	}
	zl = zl.With(zap.String("service", service))

	return otelzap.New(zl)
}
