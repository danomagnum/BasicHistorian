package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/danomagnum/gologix"
	"github.com/parquet-go/parquet-go"
)

const (
	modeConsume = "consume"
	modePoll    = "poll"

	plcTimeout = 5 * time.Second
	// maxTagFields keeps someone from recording a huge tag by accident.
	maxTagFields = 1000
)

// connectPLC connects and gets the list of tags.  The client doesn't reconnect on its own: after a
// new program is downloaded the types can be different, so everything has to be looked up again.
func connectPLC(ctx context.Context, plc, path string) (*gologix.Client, error) {
	address := plc
	if _, _, err := net.SplitHostPort(plc); err != nil {
		address = net.JoinHostPort(plc, "44818")
	}
	c := gologix.NewClient(address)
	c.Logger = slog.New(slog.NewTextHandler(io.Discard, nil)) // everything that matters is in the errors
	c.AutoConnect = false
	c.SocketTimeout = plcTimeout
	if path == "" {
		c.Controller.Path = &bytes.Buffer{}
	} else {
		route, err := gologix.ParsePath(path)
		if err != nil {
			return nil, fmt.Errorf("bad path %q: %w", path, err)
		}
		c.Controller.Path = route
	}
	if err := c.Connect(); err != nil {
		return nil, fmt.Errorf("could not connect to %s: %w", plc, err)
	}
	if err := c.ListAllTagsWithContext(ctx, 0); err != nil {
		c.Disconnect()
		return nil, fmt.Errorf("could not get the tag list from %s: %w", plc, err)
	}
	return c, nil
}

func lookupTag(c *gologix.Client, name string) (gologix.KnownTag, error) {
	tag, ok := c.KnownTags[strings.ToLower(name)]
	if !ok {
		return tag, fmt.Errorf("there is no tag %s in the controller", name)
	}
	return tag, nil
}

// typeName describes a tag's type the way Logix does, like "DINT[10]".
func typeName(tag gologix.KnownTag) string {
	dims := slices.Clone(tag.Array_Order)
	name := ""
	switch {
	case tag.UDT != nil:
		name = tag.UDT.Name
	case tag.Info.Template_ID() != 0:
		name = "unknown structure"
	case tag.Info.Type == gologix.CIPTypeDWORD && len(dims) > 0:
		name = "BOOL"
		dims[len(dims)-1] *= 32
	default:
		name = tag.Info.Type.String()
		if _, short, ok := strings.Cut(name, " - "); ok {
			name = short
		}
	}
	if len(dims) == 0 {
		return name
	}
	parts := make([]string, len(dims))
	for i, d := range dims {
		parts[i] = fmt.Sprint(d)
	}
	return name + "[" + strings.Join(parts, ",") + "]"
}

// tagValue is one value out of a tag, which can be a structure with many of them.
type tagValue struct {
	name  string
	value any
}

// decodeTag gets every value out of a tag's raw data.  Their names start with prefix.
func decodeTag(tag gologix.KnownTag, prefix string, data []byte) ([]tagValue, error) {
	m, err := tag.ToMap(data)
	if err != nil {
		return nil, err
	}
	if v, ok := m[tag.Name]; ok && len(m) == 1 {
		return flatten(nil, prefix, v), nil // not a structure
	}
	return flatten(nil, prefix, m), nil
}

func flatten(out []tagValue, name string, v any) []tagValue {
	if m, ok := v.(map[string]any); ok {
		for _, k := range slices.Sorted(maps.Keys(m)) {
			out = flatten(out, name+"."+k, m[k])
		}
		return out
	}
	if s := reflect.ValueOf(v); s.Kind() == reflect.Slice {
		for i := range s.Len() {
			out = flatten(out, fmt.Sprintf("%s[%d]", name, i), s.Index(i).Interface())
		}
		return out
	}
	return append(out, tagValue{name, v})
}

// tagFields works out what values a tag has from its type.
func tagFields(tag gologix.KnownTag, prefix string) ([]TagField, error) {
	size := tag.DataSize()
	if size == 0 {
		return nil, fmt.Errorf("%s has a type that can't be recorded", tag.Name)
	}
	values, err := decodeTag(tag, prefix, make([]byte, size))
	if err != nil {
		return nil, err
	}
	if len(values) == 0 {
		return nil, fmt.Errorf("%s has no values to record", tag.Name)
	}
	if len(values) > maxTagFields {
		return nil, fmt.Errorf("%s has %d values, more than the %d that can be recorded", tag.Name, len(values), maxTagFields)
	}
	fields := make([]TagField, len(values))
	seen := map[string]bool{"prevTimestamp": true}
	for i, v := range values {
		fields[i] = TagField{v.name, tagValueType(v.value)}
		if seen[v.name] {
			return nil, fmt.Errorf("%s can't be used as the name of a value", v.name)
		}
		seen[v.name] = true
	}
	return fields, nil
}

func tagValueType(v any) string {
	switch v.(type) {
	case bool:
		return "bool"
	case int8:
		return "sint"
	case int16:
		return "int"
	case int32:
		return "dint"
	case int64:
		return "lint"
	case uint8:
		return "usint"
	case uint16:
		return "uint"
	case uint32:
		return "udint"
	case uint64:
		return "ulint"
	case float32:
		return "real"
	case float64:
		return "lreal"
	}
	return "string"
}

// parquetValue has to match nodeForType(tagValueType(v)).
func parquetValue(v any) parquet.Value {
	switch v := v.(type) {
	case bool:
		return parquet.BooleanValue(v)
	case int8:
		return parquet.Int32Value(int32(v))
	case int16:
		return parquet.Int32Value(int32(v))
	case int32:
		return parquet.Int32Value(v)
	case int64:
		return parquet.Int64Value(v)
	case uint8:
		return parquet.Int32Value(int32(v))
	case uint16:
		return parquet.Int32Value(int32(v))
	case uint32:
		return parquet.Int64Value(int64(v))
	case uint64:
		return parquet.Int64Value(int64(v))
	case float32:
		return parquet.FloatValue(v)
	case float64:
		return parquet.DoubleValue(v)
	case string:
		return parquet.ByteArrayValue([]byte(v))
	}
	return parquet.NullValue()
}

// readTag reads a whole tag and returns its raw data.
func readTag(ctx context.Context, c *gologix.Client, tag gologix.KnownTag) ([]byte, error) {
	elements := 1
	for _, d := range tag.Array_Order {
		elements *= d
	}
	if elements > 0xFFFF {
		return nil, fmt.Errorf("%s is too big to read", tag.Name)
	}
	v, err := c.ReadSingleWithContext(ctx, tag.Name, gologix.CIPTypeUnknown, uint16(elements))
	if err != nil {
		var status gologix.CIPStatusError
		if errors.As(err, &status) && status.Status == gologix.CIPStatus_PrivilegeViolation {
			return nil, fmt.Errorf("the controller doesn't allow reading %s as a whole", tag.Name)
		}
		return nil, err
	}
	if data, ok := v.([]byte); ok {
		return data, nil // a structure
	}
	var data bytes.Buffer
	values, ok := v.([]any)
	if !ok {
		values = []any{v}
	}
	for _, v := range values {
		if err := binary.Write(&data, binary.LittleEndian, v); err != nil {
			return nil, fmt.Errorf("%s: %w", tag.Name, err)
		}
	}
	return data.Bytes(), nil
}

// openConsume asks the controller to start sending a produced tag.  There is no way to know which
// tags are produced other than trying.
func openConsume(ctx context.Context, c *gologix.Client, srv *gologix.Server, tag gologix.KnownTag, rate time.Duration) (*gologix.Subscription[gologix.ConsumedData], error) {
	if tag.Parent != nil {
		return nil, fmt.Errorf("%s could not be consumed: only controller tags can be produced, not program tags", tag.Name)
	}
	sub, err := gologix.ConsumeRaw(ctx, c, srv, tag.Name, tag.DataSize(), gologix.ConsumeOptions{
		RPI:              rate,
		ConnectionStatus: hasConnectionStatus(tag),
	})
	if err != nil {
		var refused *gologix.CIPError
		if errors.As(err, &refused) {
			return nil, fmt.Errorf("%s could not be consumed. The controller refused it, so it is probably not a produced tag (%w)", tag.Name, refused)
		}
		return nil, fmt.Errorf("%s could not be consumed: %w", tag.Name, err)
	}
	return sub, nil
}

// hasConnectionStatus is whether the tag starts with a CONNECTION_STATUS, which has to be known to
// consume it.  On older firmware that type is called CONNECTION_STATUS_STRUCT.
func hasConnectionStatus(tag gologix.KnownTag) bool {
	if tag.UDT == nil || len(tag.Array_Order) > 0 || len(tag.UDT.Members) == 0 {
		return false
	}
	first := tag.UDT.Members[0]
	return first.UDT != nil && strings.HasPrefix(first.UDT.Name, "CONNECTION_STATUS")
}

// tryTag makes sure a tag can be recorded the way def says, and returns the values it has.
func tryTag(ctx context.Context, srv *gologix.Server, def TagDef) ([]TagField, error) {
	c, err := connectPLC(ctx, def.PLC, def.Path)
	if err != nil {
		return nil, err
	}
	defer c.Disconnect()
	tag, err := lookupTag(c, def.Tag)
	if err != nil {
		return nil, err
	}
	fields, err := tagFields(tag, def.Name)
	if err != nil {
		return nil, err
	}

	if def.Mode == modePoll {
		data, err := readTag(ctx, c, tag)
		if err != nil {
			return nil, err
		}
		_, err = decodeTag(tag, def.Name, data)
		return fields, err
	}

	ctx, cancel := context.WithCancel(ctx)
	sub, err := openConsume(ctx, c, srv, tag, def.Rate())
	if err != nil {
		cancel()
		return nil, err
	}
	defer func() {
		cancel()
		<-sub.Done() // so the connection is closed before the client is
	}()
	select {
	case v, ok := <-sub.C:
		if !ok {
			return nil, noDataError(tag.Name, sub.Err())
		}
		_, err = decodeTag(tag, def.Name, v.Data)
		return fields, err
	case <-time.After(10 * time.Second):
		// The controller agreed to it.  At a slow rate there may just not be anything yet.
		if def.Rate() < 5*time.Second {
			return nil, noDataError(tag.Name, gologix.ErrConsumeTimeout)
		}
		return fields, nil
	}
}

func noDataError(tag string, err error) error {
	if errors.Is(err, gologix.ErrConsumeTimeout) {
		return fmt.Errorf("the controller accepted the connection for %s but no data arrives, check that UDP port 2222 isn't blocked", tag)
	}
	return fmt.Errorf("%s could not be consumed: %w", tag, err)
}
