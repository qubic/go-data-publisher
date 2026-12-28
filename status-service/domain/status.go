package domain

import "errors"

type Status struct {
	Epoch         uint32
	Tick          uint32
	InitialTick   uint32
	TickIntervals []*TickInterval
}

// HighestTick is the highest tick with tick data that was ingested into elastic.
type HighestTick struct {
	Epoch      uint32
	TickNumber uint32
}

// ErrTickNotReady signals that the data of a tick is not completely available yet.
var ErrTickNotReady = errors.New("tick not ready")
