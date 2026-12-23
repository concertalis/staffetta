package staffetta

import (
	"bytes"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"
	"uuid"
)

type createUserMessage struct {
	Name string
}

type createUserResult struct {
	ID uuid.UUID
}

type nestedPayload map[string]any

func validEnvelope() Envelope {
	return Envelope{
		ID:            uuid.New(),
		Name:          "users.create",
		Version:       1,
		CorrelationID: uuid.New(),
		CausationID:   uuid.New(),
		CreatedAt:     time.Unix(1_700_000_000, 0).UTC(),
		Attempt:       1,
		ContentType:   "application/json",
		TraceContext:  map[string]string{"traceparent": "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"},
		Headers:       map[string]string{"tenant": "acme"},
		Payload:       []byte(`{"Name":"Alice"}`),
	}
}

func TestEnvelopeRoundTripAndDefaults(t *testing.T) {
	t.Parallel()

	command := Command[createUserMessage, createUserResult]("users.create", 1)
	event := Event[createUserMessage]("users.changed", 1)
	id := uuid.MustParse("01020304-0506-0708-090a-0b0c0d0e0f10")
	fixedTime := time.Unix(1_700_000_000, 123).UTC()
	options := DefaultEnvelopeOptions()
	options.NewID = func() uuid.UUID { return id }
	options.Now = func() time.Time { return fixedTime }
	message := createUserMessage{Name: "Alice"}

	envelope, err := NewEnvelope(command, message, options)
	if err != nil {
		t.Fatalf("NewEnvelope: %v", err)
	}
	if envelope.ID != id || envelope.CorrelationID != id || !envelope.CreatedAt.Equal(fixedTime) {
		t.Errorf("envelope defaults = %+v", envelope)
	}
	if envelope.Name != "users.create" || envelope.Version != 1 || envelope.ContentType != "application/json" || envelope.Attempt != 0 {
		t.Errorf("envelope metadata = %+v", envelope)
	}
	if validateErr := envelope.Validate(); validateErr != nil {
		t.Fatalf("Validate: %v", validateErr)
	}
	decoded, err := Decode(envelope, command, nil)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if decoded != message {
		t.Errorf("decoded = %+v, want %+v", decoded, message)
	}

	eventEnvelope, err := NewEventEnvelope(event, message, options)
	if err != nil {
		t.Fatalf("NewEventEnvelope: %v", err)
	}
	eventDecoded, err := DecodeEvent(eventEnvelope, event, nil)
	if err != nil {
		t.Fatalf("DecodeEvent: %v", err)
	}
	if eventDecoded != message {
		t.Errorf("event decoded = %+v, want %+v", eventDecoded, message)
	}
	if _, err := Decode(eventEnvelope, command, nil); err == nil {
		t.Error("Decode accepted an event envelope for a command contract")
	}
}

func TestEnvelopeValidateChecksEveryField(t *testing.T) {
	t.Parallel()

	cases := []struct {
		mutate func(*Envelope)
		name   string
	}{
		{func(e *Envelope) { e.ID = uuid.Nil() }, "nil id"},
		{func(e *Envelope) { e.Name = "" }, "empty name"},
		{func(e *Envelope) { e.Name = "Users.Create" }, "bad name"},
		{func(e *Envelope) { e.Version = 0 }, "zero version"},
		{func(e *Envelope) { e.Version = -1 }, "negative version"},
		{func(e *Envelope) { e.CreatedAt = time.Time{} }, "zero created"},
		{func(e *Envelope) { e.Attempt = -1 }, "negative attempt"},
		{func(e *Envelope) { e.ContentType = "" }, "empty content type"},
		{func(e *Envelope) { e.ContentType = "  " }, "blank content type"},
		{func(e *Envelope) { e.Headers = map[string]string{"": "x"} }, "empty header key"},
		{func(e *Envelope) { e.Headers = map[string]string{" ": "x"} }, "blank header key"},
		{func(e *Envelope) { e.TraceContext = map[string]string{"": "x"} }, "empty trace key"},
		{func(e *Envelope) { e.TraceContext = map[string]string{"traceparent": ""} }, "empty trace value"},
		{func(e *Envelope) { e.Payload = nil }, "nil payload"},
		{func(e *Envelope) { e.Payload = []byte{} }, "empty payload"},
	}
	for _, tc := range cases {
		envelope := validEnvelope()
		tc.mutate(&envelope)
		if err := envelope.Validate(); err == nil {
			t.Errorf("%s: got nil error", tc.name)
		}
	}
	if err := validEnvelope().Validate(); err != nil {
		t.Fatalf("valid envelope: %v", err)
	}
}

func TestEnvelopeRedactionHidesPayloadAndHeaders(t *testing.T) {
	t.Parallel()

	const marker = "envelope-secret-marker-7f3a"
	envelope := validEnvelope()
	envelope.Payload = []byte(marker)
	envelope.Headers = map[string]string{"authorization": marker}
	envelope.TraceContext = map[string]string{"traceparent": marker}

	renderings := map[string]string{
		"String":   envelope.String(),
		"GoString": envelope.GoString(),
		"v":        fmt.Sprintf("%v", envelope),
		"plusv":    fmt.Sprintf("%+v", envelope),
		"sharpv":   fmt.Sprintf("%#v", envelope),
		"LogValue": envelope.LogValue().String(),
	}
	var buffer bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buffer, nil))
	logger.Info("envelope", "value", envelope)
	renderings["slog"] = buffer.String()
	for name, text := range renderings {
		if strings.Contains(text, marker) {
			t.Errorf("%s leaked the marker: %q", name, text)
		}
	}
}

func TestDecodeChecksContractAndIgnoresUnknownFields(t *testing.T) {
	t.Parallel()

	command := Command[createUserMessage, createUserResult]("users.create", 1)
	otherVersion := Command[createUserMessage, createUserResult]("users.create", 2)
	otherName := Command[createUserMessage, createUserResult]("users.get", 1)

	envelope := validEnvelope()
	envelope.Payload = []byte(`{"Name":"Alice","Extra":true}`)
	decoded, err := Decode(envelope, command, nil)
	if err != nil {
		t.Fatalf("Decode with unknown field: %v", err)
	}
	if decoded.Name != "Alice" {
		t.Errorf("decoded Name = %q, want Alice", decoded.Name)
	}
	if _, err := Decode(envelope, otherVersion, nil); err == nil {
		t.Error("Decode accepted another version")
	}
	if _, err := Decode(envelope, otherName, nil); err == nil {
		t.Error("Decode accepted another name")
	}
	wrongType := envelope
	wrongType.ContentType = "application/x-protobuf"
	if _, err := Decode(wrongType, command, nil); err == nil {
		t.Error("Decode accepted another content type")
	}
}

func TestDecodeErrorsDoNotQuotePayload(t *testing.T) {
	t.Parallel()

	const marker = "decode-secret-marker-54ce"
	command := Command[createUserMessage, createUserResult]("users.create", 1)
	envelope := validEnvelope()
	envelope.Payload = []byte(`{"Name":` + marker + `}`)
	_, err := Decode(envelope, command, nil)
	if err == nil {
		t.Fatal("Decode malformed payload: got nil error")
	}
	if strings.Contains(err.Error(), marker) {
		t.Errorf("decode error leaked payload: %q", err.Error())
	}

	invalid := validEnvelope()
	invalid.Name = "Wrong.Name"
	invalid.Payload = []byte(marker)
	if _, err := Decode(invalid, command, nil); err == nil {
		t.Fatal("Decode invalid envelope: got nil error")
	} else if strings.Contains(err.Error(), marker) {
		t.Errorf("validation error leaked payload: %q", err.Error())
	}
}

func TestCodecSizeAndDepthLimits(t *testing.T) {
	t.Parallel()

	codec := NewJSONCodec(Limits{MaxPayloadBytes: 24, MaxDepth: 3})
	command := Command[createUserMessage, createUserResult]("users.create", 1)

	envelope := validEnvelope()
	envelope.Payload = []byte(strings.Repeat("x", 25))
	if _, err := Decode(envelope, command, codec); err == nil {
		t.Error("Decode accepted a payload over the size limit")
	}

	payload := `{"a":{"b":{"c":{"d":1}}}}`
	deep := Command[nestedPayload, createUserResult]("messages.nested", 1)
	envelope = validEnvelope()
	envelope.Name = "messages.nested"
	envelope.Payload = []byte(payload)
	if _, err := Decode(envelope, deep, NewJSONCodec(Limits{MaxPayloadBytes: 1 << 20, MaxDepth: 3})); err == nil {
		t.Error("Decode accepted a payload over the depth limit")
	}
	if _, err := Decode(envelope, deep, NewJSONCodec(Limits{MaxPayloadBytes: 1 << 20, MaxDepth: 4})); err != nil {
		t.Errorf("Decode at the depth limit: %v", err)
	}

	var buffer bytes.Buffer
	if err := NewJSONCodec(Limits{MaxPayloadBytes: 8, MaxDepth: 64}).Decode([]byte(payload), &buffer); err == nil {
		t.Error("JSONCodec.Decode accepted an oversized payload")
	}
	if _, err := NewJSONCodec(Limits{MaxPayloadBytes: 8, MaxDepth: 64}).Encode("longer than eight bytes"); err == nil {
		t.Error("JSONCodec.Encode accepted an oversized payload")
	}
}

func TestJSONCodecLimitsFallBackToDefaults(t *testing.T) {
	t.Parallel()

	limits := DefaultLimits()
	if limits.MaxPayloadBytes != 1<<20 || limits.MaxDepth != 64 {
		t.Fatalf("DefaultLimits = %+v", limits)
	}
	codec := NewJSONCodec(Limits{})
	if codec.ContentType() != "application/json" {
		t.Errorf("ContentType = %q", codec.ContentType())
	}
	if _, err := codec.Encode(strings.Repeat("x", 1<<20)); err == nil {
		t.Error("default codec accepted a payload over 1 MiB")
	}
}

func FuzzEnvelopeValidate(f *testing.F) {
	f.Add("users.create", 1, "application/json", []byte("{}"))
	f.Add("", 0, "", []byte{})
	f.Fuzz(func(t *testing.T, name string, version int, contentType string, payload []byte) {
		envelope := Envelope{
			ID:          uuid.New(),
			Name:        name,
			Version:     version,
			CreatedAt:   time.Unix(0, 0).UTC(),
			ContentType: contentType,
			Headers:     map[string]string{"k": "v"},
			Payload:     payload,
		}
		_ = envelope.Validate()
		_ = envelope.String()
		_ = envelope.GoString()
		_ = envelope.LogValue()
	})
}

func FuzzDecode(f *testing.F) {
	f.Add("users.create", 1, []byte(`{"Name":"Alice"}`))
	f.Add("users.create", 1, []byte("not json"))
	command := Command[createUserMessage, createUserResult]("users.create", 1)
	f.Fuzz(func(t *testing.T, name string, version int, payload []byte) {
		envelope := Envelope{
			ID:          uuid.New(),
			Name:        name,
			Version:     version,
			CreatedAt:   time.Unix(0, 0).UTC(),
			ContentType: "application/json",
			Payload:     payload,
		}
		_, _ = Decode(envelope, command, nil)
	})
}
