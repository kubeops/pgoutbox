package transaction

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"time"

	"kubeops.dev/pgoutbox/apis"

	"github.com/google/uuid"
	"github.com/jackc/pglogrepl"
)

type monitor interface {
	IncFilterSkippedEvents(ctx context.Context, table string)
}

// WAL transaction specified WAL message.
type WAL struct {
	log           *slog.Logger
	monitor       monitor
	LSN           pglogrepl.LSN
	BeginTime     *time.Time
	CommitTime    *time.Time
	RelationStore map[uint32]RelationData
	Actions       []ActionData
	pool          *sync.Pool
}

var errRelationNotFound = errors.New("relation not found")

// NewWAL create and initialize new WAL transaction.
func NewWAL(log *slog.Logger, pool *sync.Pool, monitor monitor) *WAL {
	const aproxData = 300

	return &WAL{
		pool:          pool,
		log:           log,
		monitor:       monitor,
		RelationStore: make(map[uint32]RelationData),
		Actions:       make([]ActionData, 0, aproxData),
	}
}

// Clear transaction data.
func (w *WAL) Clear() {
	w.CommitTime = nil
	w.BeginTime = nil
	w.Actions = nil
}

func (w *WAL) RetrieveEvent(event *apis.Event) {
	w.pool.Put(event)
}

func (w *WAL) getPoolEvent() *apis.Event {
	return w.pool.Get().(*apis.Event)
}

// CreateActionData create action from WAL message data.
func (w *WAL) CreateActionData(
	relationID uint32,
	oldTuple *pglogrepl.TupleData,
	newTuple *pglogrepl.TupleData,
	kind ActionKind,
) (a ActionData, err error) {
	rel, ok := w.RelationStore[relationID]
	if !ok {
		return a, errRelationNotFound
	}

	a = ActionData{
		Schema: rel.Schema,
		Table:  rel.Table,
		Kind:   kind,
	}

	if oldTuple != nil {
		oldColumns := make([]Column, 0, len(oldTuple.Columns))

		for num, col := range oldTuple.Columns {
			column := InitColumn(
				w.log,
				rel.Columns[num].name,
				nil,
				rel.Columns[num].valueType,
				rel.Columns[num].isKey,
			)

			column.AssertValue(col.Data)
			oldColumns = append(oldColumns, column)
		}

		a.OldColumns = oldColumns
	}

	if newTuple != nil {
		newColumns := make([]Column, 0, len(newTuple.Columns))

		for num, col := range newTuple.Columns {
			column := InitColumn(
				w.log,
				rel.Columns[num].name,
				nil,
				rel.Columns[num].valueType,
				rel.Columns[num].isKey,
			)
			column.AssertValue(col.Data)
			newColumns = append(newColumns, column)
		}

		a.NewColumns = newColumns
	}

	return a, nil
}

// CreateEventsWithFilter filter WAL message by table,
// action and create events for each value.
func (w *WAL) CreateEventsWithFilter(ctx context.Context, tableMap map[string][]string) <-chan *apis.Event {
	output := make(chan *apis.Event)

	go func(ctx context.Context) {
		for _, item := range w.Actions {
			if err := ctx.Err(); err != nil {
				w.log.Debug("create events with filter: context canceled")
				break
			}

			dataOld := make(map[string]any, len(item.OldColumns))

			for _, val := range item.OldColumns {
				dataOld[val.name] = val.value
			}

			data := make(map[string]any, len(item.NewColumns))

			for _, val := range item.NewColumns {
				data[val.name] = val.value
			}

			event := w.getPoolEvent()

			event.ID = uuid.New()
			event.Schema = item.Schema
			event.Table = item.Table
			event.Action = item.Kind.string()
			event.Data = data
			event.DataOld = dataOld
			event.EventTime = *w.CommitTime

			actions, validTable := apis.FilterStruct{Tables: tableMap}.Actions(item.Schema, item.Table)

			validAction := inArray(actions, item.Kind.string())
			if validTable && validAction {
				output <- event
				continue
			}

			w.monitor.IncFilterSkippedEvents(ctx, item.Table)

			w.log.Debug(
				"wal-message was skipped by filter",
				slog.String("schema", item.Schema),
				slog.String("table", item.Table),
				slog.String("action", string(item.Kind)),
			)
		}

		close(output)
	}(ctx)

	return output
}

// inArray checks whether the value is in an array.
func inArray(arr []string, value string) bool {
	for _, v := range arr {
		if strings.EqualFold(v, value) {
			return true
		}
	}

	return false
}
