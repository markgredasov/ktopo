package ktopo_test

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/markgredasov/ktopo"

	"github.com/markgredasov/ktopo/kafka"
	"github.com/markgredasov/ktopo/serde"
)

func TestFrom_Validation(t *testing.T) {
	str := serde.String()

	tests := []struct {
		name    string
		build   func(t *ktopo.Topology)
		wantErr string
	}{
		{
			name:  "one topic",
			build: func(t *ktopo.Topology) { ktopo.From(t, str, str, "a") },
		},
		{
			name:  "several distinct topics",
			build: func(t *ktopo.Topology) { ktopo.From(t, str, str, "a", "b") },
		},
		{
			name: "two sources with different topics",
			build: func(t *ktopo.Topology) {
				ktopo.From(t, str, str, "a")
				ktopo.From(t, str, str, "b")
			},
		},
		{
			name:    "empty topology",
			build:   func(t *ktopo.Topology) {},
			wantErr: "no sources",
		},
		{
			name:    "only source without topics",
			build:   func(t *ktopo.Topology) { ktopo.From(t, str, str) },
			wantErr: "at least 1 topic",
		},
		{
			name: "no topics next to a valid source",
			build: func(t *ktopo.Topology) {
				ktopo.From(t, str, str, "a")
				ktopo.From(t, str, str)
			},
			wantErr: "at least 1 topic",
		},
		{
			name: "same topic in two From calls",
			build: func(t *ktopo.Topology) {
				ktopo.From(t, str, str, "a")
				ktopo.From(t, str, str, "a")
			},
			wantErr: "topic a is already used as a source",
		},
		{
			name:    "same topic twice in one From call",
			build:   func(t *ktopo.Topology) { ktopo.From(t, str, str, "a", "a") },
			wantErr: "topic a is already used as a source",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			topo := ktopo.NewTopology()
			tt.build(topo)

			err := topo.Validate()
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("Validate() = %v, want nil", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("Validate() = %v, want error containing %q", err, tt.wantErr)
			}
		})
	}
}

func TestFrom_AllErrorsAreReported(t *testing.T) {
	str := serde.String()
	topo := ktopo.NewTopology()
	ktopo.From(topo, str, str, "a")
	ktopo.From(topo, str, str, "a")
	ktopo.From(topo, str, str, "b")
	ktopo.From(topo, str, str, "b")

	err := topo.Validate()
	if err == nil {
		t.Fatal("Validate() = nil, want error")
	}
	for _, want := range []string{"topic a", "topic b"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %q", err, want)
		}
	}
}

func TestNew_RejectsInvalidTopology(t *testing.T) {
	str := serde.String()
	topo := ktopo.NewTopology()
	ktopo.From(topo, str, str, "a", "a")

	app, err := ktopo.New(topo)
	if err == nil {
		t.Fatal("New() error = nil, want error")
	}
	if app != nil {
		t.Errorf("New() app = %v, want nil", app)
	}
}

func TestFrom_DecodersReceiveRecordTopic(t *testing.T) {
	kr, vr := &topicRecorder{}, &topicRecorder{}

	topo := ktopo.NewTopology()
	ktopo.From(topo, kr.codec(), vr.codec(), "a", "b").
		To("out", serde.String(), serde.String())

	p, _, _ := runRecords(t, topo,
		rec("a", 0, 0, "k", "1"),
		rec("b", 0, 0, "k", "2"),
	)

	// Оба входных топика приходят в один и тот же конвейер.
	if got, want := values(p.produced), []string{"1", "2"}; !slices.Equal(got, want) {
		t.Errorf("produced = %v, want %v", got, want)
	}
	want := []string{"a", "b"}
	if !slices.Equal(kr.deserialized, want) {
		t.Errorf("key decoder topics = %v, want %v", kr.deserialized, want)
	}
	if !slices.Equal(vr.deserialized, want) {
		t.Errorf("value decoder topics = %v, want %v", vr.deserialized, want)
	}
}

func TestFrom_DecodeErrorSkipsRecord(t *testing.T) {
	boom := errors.New("boom")

	tests := []struct {
		name     string
		first    kafka.Record // сообщение, на котором падает декодер
		wantText string
	}{
		{"key", rec("in", 2, 7, "bad", "v"), "decode key"},
		{"value", rec("in", 2, 7, "k", "bad"), "decode value"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			topo := ktopo.NewTopology()
			ktopo.From(topo, failDecodeOn("bad", boom), failDecodeOn("bad", boom), "in").
				To("out", serde.String(), serde.String())

			p, c, logs := runRecords(t, topo, tt.first, rec("in", 2, 8, "k", "ok"))

			// Битое сообщение пропущено, следующее обработано.
			if got, want := values(p.produced), []string{"ok"}; !slices.Equal(got, want) {
				t.Errorf("produced = %v, want %v", got, want)
			}

			// В лог попадают вершина, причина и координаты сообщения.
			for _, s := range []string{
				tt.wantText, "boom", "operator=source-1",
				"topic=in", "partition=2", "offset=7",
			} {
				if !strings.Contains(logs, s) {
					t.Errorf("logs do not contain %q:\n%s", s, logs)
				}
			}

			// Смещение двигается дальше битого сообщения.
			if got := c.committed()[kafka.TopicPartition{Topic: "in", Partition: 2}]; got != 9 {
				t.Errorf("committed offset = %d, want 9", got)
			}
		})
	}
}
