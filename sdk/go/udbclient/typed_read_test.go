package udbclient

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	authnv1 "github.com/fahara02/udb/sdk/go/gen/udb/core/authn/entity/v1"
	entityv1 "github.com/fahara02/udb/sdk/go/gen/udb/entity/v1"
	servicesv1 "github.com/fahara02/udb/sdk/go/gen/udb/services/v1"
	"google.golang.org/grpc"
)

type readBroker struct {
	servicesv1.DataBrokerClient
	requests []*entityv1.SelectRequest
	pages    []*entityv1.RecordSet
}

func (b *readBroker) Select(_ context.Context, req *entityv1.SelectRequest, _ ...grpc.CallOption) (*entityv1.RecordSet, error) {
	b.requests = append(b.requests, req)
	page := b.pages[min(len(b.requests), len(b.pages))-1]
	return page, nil
}

func userTable(b *readBroker, strict bool) *Table[*authnv1.User] {
	return TableOf[*authnv1.User](&Udb{Data: &Client{Broker: b}, dialConfig: Config{StrictOmittedFields: strict}})
}

func TestTypedReadReportsLeftOutColumnsAndKeepsTheStoredRow(t *testing.T) {
	page := &entityv1.RecordSet{
		RecordsJson:   [][]byte{[]byte(`{"user_id":"u1","username":null}`)},
		OmittedFields: []string{"email"},
	}
	got, err := userTable(&readBroker{pages: []*entityv1.RecordSet{page}}, false).Select(context.Background(), nil, SelectOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got.Omitted, []string{"email"}) {
		t.Fatalf("omitted: %v", got.Omitted)
	}
	if value, held := got.Records[0]["username"]; !held || value != nil {
		t.Fatalf("a stored NULL must survive in Records, got %v (held %v)", value, held)
	}
	_, err = userTable(&readBroker{pages: []*entityv1.RecordSet{page}}, true).Get(context.Background(), RowKey{"user_id": "u1"})
	if !errors.Is(err, ErrFieldsOmitted) || !strings.Contains(err.Error(), "email") {
		t.Fatalf("a strict read must fail and name the column: %v", err)
	}
}

func TestAllFieldsNamesEveryColumn(t *testing.T) {
	broker := &readBroker{pages: []*entityv1.RecordSet{{}}}
	table := userTable(broker, true)
	if _, err := table.Select(context.Background(), nil, SelectOptions{AllFields: true}); err != nil {
		t.Fatal(err)
	}
	if fields := broker.requests[0].GetFields(); !slices.Contains(fields, "email") || !slices.Contains(fields, "user_id") {
		t.Fatalf("fields: %v", fields)
	}
	if _, err := table.Select(context.Background(), nil, SelectOptions{AllFields: true, Fields: []string{"email"}}); err == nil {
		t.Fatal("Fields with AllFields must be refused")
	}
}

func TestSelectAllTakesOptionsAndRefusesARepeatedPageToken(t *testing.T) {
	row := []byte(`{"user_id":"u1"}`)
	broker := &readBroker{pages: []*entityv1.RecordSet{
		{RecordsJson: [][]byte{row}, HasMore: true, NextPageToken: "p1"},
		{RecordsJson: [][]byte{row}, HasMore: true, NextPageToken: "p2"},
		{RecordsJson: [][]byte{row}, HasMore: true, NextPageToken: "p1"},
	}}
	rows := 0
	err := userTable(broker, false).SelectAll(context.Background(), nil,
		func(*authnv1.User) error { rows++; return nil },
		SelectOptions{Limit: 1, OrderBy: []string{"-username"}, Fields: []string{"user_id"}})
	if err == nil || !strings.Contains(err.Error(), "repeated a page token") {
		t.Fatalf("a token cycle must end the walk: %v", err)
	}
	if rows != 3 || len(broker.requests) != 3 {
		t.Fatalf("rows %d requests %d", rows, len(broker.requests))
	}
	for i, req := range broker.requests {
		if req.GetLimit() != 1 || !req.GetSort()[0].GetDescending() || !slices.Equal(req.GetFields(), []string{"user_id"}) {
			t.Fatalf("page %d lost the options: %v", i, req)
		}
	}
}

func TestDeleteIfCarriesItsGuard(t *testing.T) {
	tx := &TxScope{}
	if err := tx.DeleteIf(&authnv1.User{}, RowKey{"user_id": "u1"}, nil); !errors.Is(err, errEmptyCAS) {
		t.Fatalf("an empty guard must be refused: %v", err)
	}
	tx = &TxScope{}
	if err := tx.DeleteIf(&authnv1.User{}, RowKey{"user_id": "u1"}, Record{"username": "ada"}); err != nil {
		t.Fatal(err)
	}
	m := tx.muts[0]
	if m.GetOperation() != "delete" || m.GetRequireAffected() != 1 || m.GetExpected().AsMap()["username"] != "ada" {
		t.Fatalf("mutation: %v", m)
	}
}
