package main

import (
	"bytes"
	"context"
	"io"
	"strings"
	"testing"

	"mycelium/internal/myce"
)

func TestProjectDoctorHelpDoesNotProbe(t *testing.T) {
	var out bytes.Buffer
	err := projectDoctorWithAuthority(context.Background(), []string{"--project", "--help"}, io.Discard, &out, func(clientFlags) (myce.Client, error) { t.Fatal("help loaded authority"); return myce.Client{}, nil })
	if err != nil || !strings.Contains(out.String(), "-adapter") {
		t.Fatalf("%v %s", err, &out)
	}
}
