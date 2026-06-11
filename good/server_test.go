package main

import (
	"context"
	"testing"
)

func TestRaceDetectorDemo(t *testing.T) {
	intentionallyRacyCounter(context.Background())
}
