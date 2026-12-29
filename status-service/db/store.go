package db

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"log"
	"path/filepath"
	"sort"
	"strconv"
	"sync"

	"github.com/cockroachdb/pebble"
	"github.com/qubic/go-data-publisher/status-service/domain"
	"github.com/qubic/go-data-publisher/status-service/util"
)

var ErrNotFound = errors.New("store resource not found")

const lastProcessedTickKey = "lpt"
const lastProcessedEpochKey = "lpe"
const skippedTicksKey = "skipped"
const processingStatusKey = "status"
const initialTickOfCurrentTickRangeKey = "itoctrk"
const lastProcessedLogTickKey = "lplt"

type PebbleStore struct {
	db           *pebble.DB
	skippedMutex sync.Mutex // skipped ticks are read, modified and written by parallel workers
}

func NewPebbleStore(storeDir string) (*PebbleStore, error) {
	db, err := pebble.Open(filepath.Join(storeDir, "status-service-internal-store"), &pebble.Options{})
	if err != nil {
		return nil, fmt.Errorf("opening pebble db: %v", err)
	}

	return &PebbleStore{db: db}, nil
}

func (ps *PebbleStore) GetLastProcessedTick() (uint32, error) {
	return ps.getUint32(lastProcessedTickKey)
}

func (ps *PebbleStore) SetLastProcessedTick(tick uint32) error {
	return ps.setUint32(lastProcessedTickKey, tick)
}

func (ps *PebbleStore) GetProcessingEpoch() (uint32, error) {
	return ps.getUint32(lastProcessedEpochKey)
}

func (ps *PebbleStore) SetProcessingEpoch(epoch uint32) error {
	return ps.setUint32(lastProcessedEpochKey, epoch)
}

func (ps *PebbleStore) SetCurrentIntervalInitialTick(tickNumber uint32) error {
	return ps.setUint32(initialTickOfCurrentTickRangeKey, tickNumber)
}

func (ps *PebbleStore) GetCurrentIntervalInitialTick() (uint32, error) {
	return ps.getUint32(initialTickOfCurrentTickRangeKey)
}

func (ps *PebbleStore) SetSourceStatus(status *domain.Status) error {
	return ps.save(processingStatusKey, status)
}

func (ps *PebbleStore) GetSourceStatus() (*domain.Status, error) {
	var target *domain.Status
	err := ps.load(processingStatusKey, &target)
	if err != nil {
		return nil, fmt.Errorf("loading source status: %w", err)
	}
	return target, nil
}

func (ps *PebbleStore) AddSkippedErroneousTick(tick uint32) error {
	ps.skippedMutex.Lock()
	defer ps.skippedMutex.Unlock()

	skippedTicks, err := ps.loadSkippedTicksSet()
	if err != nil {
		return fmt.Errorf("getting skipped ticks: %w", err)
	}
	util.AddToSet(skippedTicks, fmt.Sprint(tick))
	err = ps.save(skippedTicksKey, skippedTicks)
	if err != nil {
		return fmt.Errorf("saving skipped ticks: %w", err)
	}
	return nil
}

func (ps *PebbleStore) GetSkippedTicks() ([]uint32, error) {
	skippedTicks, err := ps.loadSkippedTicksSet()
	if err != nil {
		return nil, fmt.Errorf("getting skipped ticks: %w", err)
	}
	tickList := make([]uint32, 0, len(skippedTicks)) // empty array is default return value
	// Iterate over all keys
	for key, val := range skippedTicks {
		if val {
			tickNumber, err := strconv.ParseUint(key, 10, 32)
			if err != nil {
				return nil, fmt.Errorf("error converting [%s] to number: %w", key, err)
			}
			tickList = append(tickList, uint32(tickNumber))
		}
	}
	// sort tick numbers
	sort.Slice(tickList, func(i, j int) bool { return tickList[i] < tickList[j] })
	return tickList, nil
}

func (ps *PebbleStore) SetLogLastProcessedTick(tick uint32) error {
	return ps.setUint32(lastProcessedLogTickKey, tick)
}
func (ps *PebbleStore) GetLogLastProcessedTick() (tick uint32, err error) {
	return ps.getUint32(lastProcessedLogTickKey)
}

func (ps *PebbleStore) loadSkippedTicksSet() (map[string]bool, error) {
	var result map[string]bool
	err := ps.load(skippedTicksKey, &result)
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			log.Println("[WARN] Skipped ticks not found.")
			return util.NewSet(), nil
		} else {
			return nil, err
		}
	}
	return result, nil
}

func (ps *PebbleStore) save(keyStr string, source any) error {
	buffer := new(bytes.Buffer)
	encoder := gob.NewEncoder(buffer)
	err := encoder.Encode(source)
	if err != nil {
		return fmt.Errorf("encoding object: %w", err)
	}

	// store
	key := []byte(keyStr)
	err = ps.db.Set(key, buffer.Bytes(), pebble.Sync) // sync to prevent data loss. lower performance.
	if err != nil {
		return fmt.Errorf("saving object: %w", err)
	}
	return nil
}

func (ps *PebbleStore) load(keyStr string, target any) error {
	key := []byte(keyStr)
	value, closer, err := ps.db.Get(key)
	if err != nil {
		return fmt.Errorf("getting value for key [%s]: %w", keyStr, err)
	}
	defer func(closer io.Closer) {
		err = closer.Close()
		if err != nil {
			log.Printf("[WARN] closing db get in load: %v", err)
		}
	}(closer)

	// decode
	buffer := bytes.NewBuffer(value)
	decoder := gob.NewDecoder(buffer)
	err = decoder.Decode(target)
	if err != nil {
		return fmt.Errorf("deserializing value for key [%s]: %w", keyStr, err)
	}
	return nil
}

func (ps *PebbleStore) setUint32(keyStr string, value uint32) error {
	key := []byte(keyStr)
	var val []byte
	val = binary.BigEndian.AppendUint32(val, value)

	err := ps.db.Set(key, val, pebble.Sync)
	if err != nil {
		return fmt.Errorf("setting key [%s] to [%d]: %w", keyStr, value, err)
	}

	return nil
}

func (ps *PebbleStore) getUint32(keyStr string) (value uint32, err error) {
	key := []byte(keyStr)

	binVal, closer, err := ps.db.Get(key)
	if errors.Is(err, pebble.ErrNotFound) {
		log.Printf("[WARN] key [%s] not found.", keyStr)
		return 0, ErrNotFound
	}
	if err != nil {
		return 0, fmt.Errorf("getting value for key [%s]: %w", keyStr, err)
	}
	defer func(closer io.Closer) {
		err = closer.Close()
		if err != nil {
			log.Printf("[WARN] closing db get in getUint32: %v", err)
		}
	}(closer)

	value = binary.BigEndian.Uint32(binVal)
	return value, nil
}

func (ps *PebbleStore) Close() error {
	return ps.db.Close()
}
