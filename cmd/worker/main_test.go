package main

import (
	"io"
	"strings"
	"testing"
)

func TestRunNaoSobeSemAsVariaveis(t *testing.T) {
	for _, tt := range []struct {
		env  map[string]string
		want string
	}{
		{env: map[string]string{"LLMUX_RABBITMQ_URL": "amqp://x"}, want: "LLMUX_DATABASE_URL"},
		{env: map[string]string{"LLMUX_DATABASE_URL": "postgres://x"}, want: "LLMUX_RABBITMQ_URL"},
	} {
		err := run(t.Context(), func(k string) string { return tt.env[k] }, io.Discard)
		if err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("erro = %v, want um erro citando %s", err, tt.want)
		}
	}
}
