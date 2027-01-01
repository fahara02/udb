package conformance

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	storagev1 "github.com/fahara02/udb/sdk/go/gen/udb/core/storage/entity/v1"
	entityv1 "github.com/fahara02/udb/sdk/go/gen/udb/entity/v1"
	"github.com/fahara02/udb/sdk/go/udbclient"
	"google.golang.org/protobuf/types/known/structpb"
)

// A write "if changed" that finds the row as it should be leaves no trace: the same
// revision, and an answer that says so. Any difference is written as usual.
func runUnchanged(t *testing.T, connect Connect, tenant func() string) {
	t.Run("a write if changed leaves an identical row alone", func(t *testing.T) {
		u := connect(t, tenant())
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		files := udbclient.TableOf[*storagev1.File](u)
		row := file("", NewID(), "same.pdf")
		key := udbclient.RowKey{"file_id": row.GetFileId()}
		filter, _ := structpb.NewStruct(map[string]any{"file_id": row.GetFileId()})
		revision := func() string {
			t.Helper()
			result, err := u.Data.Broker.Select(ctx, &entityv1.SelectRequest{
				MessageType: udbclient.MessageType(row), Filter: filter, Fields: []string{"filename"}, IncludeRevision: true,
			})
			if err != nil || len(result.GetRecordRevisions()) != 1 {
				t.Fatalf("no revision: %v, %v", result, err)
			}
			return result.GetRecordRevisions()[0]
		}
		expect := func(what string, want bool, write func() (bool, error)) {
			t.Helper()
			if wrote, err := write(); err != nil || wrote != want {
				t.Fatalf("%s: wrote %v, want %v (%v)", what, wrote, want, err)
			}
		}
		upsert := func() (bool, error) { return files.UpsertIfChanged(ctx, row) }
		patch := func(name string) func() (bool, error) {
			return func() (bool, error) { return files.PatchIfChanged(ctx, key, udbclient.Record{"filename": name}) }
		}
		expect("a new row", true, upsert)
		first := revision()
		expect("the same row", false, upsert)
		expect("the same column", false, patch("same.pdf"))
		if got := revision(); got != first {
			t.Fatalf("an unchanged write moved the revision from %s to %s", first, got)
		}
		expect("another value", true, patch("other.pdf"))
		if got := revision(); got == first {
			t.Fatal("a changed write kept the revision")
		}
		expect("back again", true, upsert)

		same := revision()
		if err := u.Tx(ctx, func(tx *udbclient.TxScope) error {
			if err := tx.UpsertIfChanged(row); err != nil {
				return err
			}
			return tx.PatchIfChanged(row, key, udbclient.Record{"filename": "same.pdf"})
		}); err != nil {
			t.Fatalf("a transaction with nothing to change: %v", err)
		}
		if got := revision(); got != same {
			t.Fatalf("an unchanged transaction moved the revision from %s to %s", same, got)
		}
		if err := u.Tx(ctx, func(tx *udbclient.TxScope) error {
			return tx.PatchIfChanged(row, key, udbclient.Record{"filename": "in-tx.pdf"})
		}); err != nil || revision() == same {
			t.Fatalf("a transaction with a change wrote nothing: %v", err)
		}

		if err := files.Delete(ctx, key); err != nil {
			t.Fatal(err)
		}
		if _, err := patch("in-tx.pdf")(); udbclient.CodeOf(err) != udbclient.CodeNotFound {
			t.Fatalf("a deleted row counts as unchanged: %v", err)
		}
		expect("a deleted row", true, upsert)
		if got, err := files.Get(ctx, key); err != nil || got.GetFilename() != "same.pdf" {
			t.Fatalf("the deleted row was not written again: %v, %v", got, err)
		}

		// Asking on the wire where it has no meaning is refused, never ignored.
		record, err := udbclient.EncodeRecord(file("", NewID(), "new.pdf"), udbclient.WriteInsert)
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := json.Marshal(record)
		if _, err := u.Data.Broker.Insert(ctx, &entityv1.UpsertRequest{MessageType: udbclient.MessageType(row), RecordJson: raw, SkipUnchanged: true}); udbclient.CodeOf(err) != udbclient.CodeInvalid {
			t.Fatalf("Insert accepted skip_unchanged: %v", err)
		}
		loose, _ := structpb.NewStruct(map[string]any{"file_id": row.GetFileId(), "filename": "same.pdf"})
		changes, _ := structpb.NewStruct(map[string]any{"filename": "same.pdf"})
		if _, err := u.Data.Broker.Update(ctx, &entityv1.UpdateRequest{MessageType: udbclient.MessageType(row), Filter: loose, Changes: changes, SkipUnchanged: true}); udbclient.CodeOf(err) != udbclient.CodeInvalid {
			t.Fatalf("a filter beyond the key was accepted: %v", err)
		}
	})
}
