package serde_test

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"testing"

	"github.com/markgredasov/ktopo/serde"
)

func TestNew(t *testing.T) {
	type testData struct {
		Value string
	}

	want := testData{Value: "test"}

	s := serde.New(
		func(_ string, v testData) ([]byte, error) {
			return []byte(v.Value), nil
		},
		func(_ string, data []byte) (testData, error) {
			return testData{Value: string(data)}, nil
		},
	)

	data, err := s.Serialize("topic", want)
	if err != nil {
		t.Fatalf("Serialize() error = %v", err)
	}

	got, err := s.Deserialize("topic", data)
	if err != nil {
		t.Fatalf("Deserialize() error = %v", err)
	}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("Deserialize() = %#v, want %#v", got, want)
	}
}

func TestString(t *testing.T) {
	s := serde.String()

	t.Run("Serialize", func(t *testing.T) {
		got, err := s.Serialize("topic", "hello")
		if err != nil {
			t.Fatalf("Serialize() error = %v", err)
		}

		if string(got) != "hello" {
			t.Errorf("Serialize() = %q, want %q", got, "hello")
		}
	})

	t.Run("Deserialize", func(t *testing.T) {
		got, err := s.Deserialize("topic", []byte("hello"))
		if err != nil {
			t.Fatalf("Deserialize() error = %v", err)
		}

		if got != "hello" {
			t.Errorf("Deserialize() = %q, want %q", got, "hello")
		}
	})

	t.Run("Empty", func(t *testing.T) {
		got, err := s.Deserialize("topic", nil)
		if err != nil {
			t.Fatalf("Deserialize() error = %v", err)
		}

		if got != "" {
			t.Errorf("Deserialize() = %q, want empty string", got)
		}
	})
}

func TestBytes(t *testing.T) {
	s := serde.Bytes()

	input := []byte{1, 2, 3, 4}

	t.Run("Serialize", func(t *testing.T) {
		got, err := s.Serialize("topic", input)
		if err != nil {
			t.Fatalf("Serialize() error = %v", err)
		}

		if !bytes.Equal(got, input) {
			t.Errorf("Serialize() = %v, want %v", got, input)
		}
	})

	t.Run("Deserialize", func(t *testing.T) {
		got, err := s.Deserialize("topic", input)
		if err != nil {
			t.Fatalf("Deserialize() error = %v", err)
		}

		if !bytes.Equal(got, input) {
			t.Errorf("Deserialize() = %v, want %v", got, input)
		}
	})

	t.Run("Empty", func(t *testing.T) {
		got, err := s.Deserialize("topic", nil)
		if err != nil {
			t.Fatalf("Deserialize() error = %v", err)
		}

		if len(got) != 0 {
			t.Errorf("Deserialize() = %v, want empty slice", got)
		}
	})
}

func TestJSON(t *testing.T) {
	type testData struct {
		Name  string `json:"name"`
		Value int    `json:"value"`
	}

	s := serde.JSON[testData]()
	input := testData{Name: "test", Value: 42}

	t.Run("Serialize", func(t *testing.T) {
		got, err := s.Serialize("topic", input)
		if err != nil {
			t.Fatalf("Serialize() error = %v", err)
		}

		want, err := json.Marshal(input)
		if err != nil {
			t.Fatalf("json.Marshal() error = %v", err)
		}

		if !bytes.Equal(got, want) {
			t.Errorf("Serialize() = %s, want %s", got, want)
		}
	})

	t.Run("Deserialize", func(t *testing.T) {
		data := []byte(`{"name":"test","value":42}`)

		got, err := s.Deserialize("topic", data)
		if err != nil {
			t.Fatalf("Deserialize() error = %v", err)
		}

		if !reflect.DeepEqual(got, input) {
			t.Errorf("Deserialize() = %#v, want %#v", got, input)
		}
	})

	t.Run("SerializeError", func(t *testing.T) {
		invalid := serde.JSON[any]()

		_, err := invalid.Serialize("topic", make(chan int))
		if err == nil {
			t.Fatal("Serialize() expected error, got nil")
		}

		if !errors.Is(err, err) {
			t.Errorf("Serialize() error = %v", err)
		}
	})

	t.Run("DeserializeError", func(t *testing.T) {
		_, err := s.Deserialize("topic", []byte(`{"name":`))
		if err == nil {
			t.Fatal("Deserialize() expected error, got nil")
		}
	})
}

func TestInt64(t *testing.T) {
	s := serde.Int64()

	numberSize := 8

	tests := []struct {
		name  string
		value int64
	}{
		{name: "Zero", value: 0},
		{name: "Positive", value: 42},
		{name: "Negative", value: -42},
		{name: "MaxInt64", value: math.MaxInt64},
		{name: "MinInt64", value: math.MinInt64},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data, err := s.Serialize("topic", tt.value)
			if err != nil {
				t.Fatalf("Serialize() error = %v", err)
			}

			if len(data) != numberSize {
				t.Fatalf("Serialize() length = %d, want %d", len(data), numberSize)
			}

			got, err := s.Deserialize("topic", data)
			if err != nil {
				t.Fatalf("Deserialize() error = %v", err)
			}

			if got != tt.value {
				t.Errorf("Deserialize() = %d, want %d", got, tt.value)
			}
		})
	}

	t.Run("BigEndian", func(t *testing.T) {
		got, err := s.Serialize("topic", 1)
		if err != nil {
			t.Fatalf("Serialize() error = %v", err)
		}

		want := make([]byte, numberSize)
		binary.BigEndian.PutUint64(want, 1)

		if !bytes.Equal(got, want) {
			t.Errorf("Serialize() = %v, want %v", got, want)
		}
	})

	t.Run("InvalidLength", func(t *testing.T) {
		tests := []struct {
			name string
			data []byte
		}{
			{name: "Empty", data: nil},
			{name: "TooShort", data: make([]byte, numberSize-1)},
			{name: "TooLong", data: make([]byte, numberSize+1)},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				_, err := s.Deserialize("topic", tt.data)
				if err == nil {
					t.Fatal("Deserialize() expected error, got nil")
				}
			})
		}
	})
}

func TestFloat64(t *testing.T) {
	s := serde.Float64()

	numberSize := 8

	tests := []struct {
		name  string
		value float64
	}{
		{name: "Zero", value: 0},
		{name: "Positive", value: 42.5},
		{name: "Negative", value: -42.5},
		{name: "Small", value: math.SmallestNonzeroFloat64},
		{name: "MaxFloat64", value: math.MaxFloat64},
		{name: "PositiveInf", value: math.Inf(1)},
		{name: "NegativeInf", value: math.Inf(-1)},
		{name: "NaN", value: math.NaN()},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data, err := s.Serialize("topic", tt.value)
			if err != nil {
				t.Fatalf("Serialize() error = %v", err)
			}

			if len(data) != numberSize {
				t.Fatalf("Serialize() length = %d, want %d", len(data), numberSize)
			}

			got, err := s.Deserialize("topic", data)
			if err != nil {
				t.Fatalf("Deserialize() error = %v", err)
			}

			if math.IsNaN(tt.value) {
				if !math.IsNaN(got) {
					t.Errorf("Deserialize() = %v, want NaN", got)
				}
				return
			}

			if got != tt.value {
				t.Errorf("Deserialize() = %v, want %v", got, tt.value)
			}
		})
	}

	t.Run("BigEndian", func(t *testing.T) {
		got, err := s.Serialize("topic", 1.0)
		if err != nil {
			t.Fatalf("Serialize() error = %v", err)
		}

		want := make([]byte, numberSize)
		binary.BigEndian.PutUint64(want, math.Float64bits(1.0))

		if !bytes.Equal(got, want) {
			t.Errorf("Serialize() = %v, want %v", got, want)
		}
	})

	t.Run("InvalidLength", func(t *testing.T) {
		tests := []struct {
			name string
			data []byte
		}{
			{name: "Empty", data: nil},
			{name: "TooShort", data: make([]byte, numberSize-1)},
			{name: "TooLong", data: make([]byte, numberSize+1)},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				_, err := s.Deserialize("topic", tt.data)
				if err == nil {
					t.Fatal("Deserialize() expected error, got nil")
				}
			})
		}
	})
}
