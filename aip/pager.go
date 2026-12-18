package aip

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"reflect"
	"slices"
	"time"

	"github.com/go-kratos/kratos/v3/errors"
	"github.com/lwbio/kit/aip/filtering"
	"github.com/lwbio/kit/aip/internal/token"
	"go.einride.tech/aip/ordering"
	expr "google.golang.org/genproto/googleapis/api/expr/v1alpha1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const DefaultPageSize = 20
const MaxPageSize = 100

type pageRule struct {
	size, token protoreflect.FieldDescriptor
}

func compilePage(md protoreflect.MessageDescriptor) (*pageRule, error) {
	size, token := activeField(md, "page_size"), activeField(md, "page_token")
	if size == nil && token == nil {
		return nil, nil
	}
	if size == nil || token == nil || size.IsList() || token.IsList() || size.Kind() != protoreflect.Int32Kind || token.Kind() != protoreflect.StringKind {
		return nil, fmt.Errorf("%s: pagination requires singular int32 page_size and string page_token", md.FullName())
	}
	return &pageRule{size: size, token: token}, nil
}

// Pager prepares a keyset query. Callers may AND additional constraints into
// Filter. Pass OrderBy and Limit unchanged to the repository.
type Pager[T any] struct {
	Filter  *expr.Expr
	OrderBy ordering.OrderBy
	Limit   int

	size    int
	columns []sortColumn
	hash    [32]byte
	codec   token.Codec
}

type pagerOptions struct{ token.Codec }

// PagerOption configures page token issuance and validation.
type PagerOption func(*pagerOptions) error

// WithSigningKey requires HMAC-SHA256 authentication for both incoming and outgoing tokens.
func WithSigningKey(key []byte) PagerOption {
	key = slices.Clone(key)
	return func(c *pagerOptions) error {
		if len(key) == 0 {
			return fmt.Errorf("empty page token signing key")
		}
		c.Key = key
		return nil
	}
}

// WithTokenTTL sets the lifetime of each issued token. Zero disables expiration.
func WithTokenTTL(ttl time.Duration) PagerOption {
	return func(c *pagerOptions) error {
		if ttl < 0 {
			return fmt.Errorf("negative page token TTL")
		}
		c.TTL = ttl
		return nil
	}
}

func invalidToken(err error) error {
	return errors.BadRequest("INVALID_PAGE_TOKEN", "invalid page token").WithCause(err)
}

func invalidRules(err error) error {
	return errors.InternalServer("INVALID_LIST_RULES", err.Error())
}

func encodingError(err error) error {
	return errors.InternalServer("PAGE_TOKEN_ENCODING_FAILED", "cannot encode page token").WithCause(err)
}

// NewPager validates the request and merges its page boundary with the client filter.
func NewPager[T any](req proto.Message, opts ...PagerOption) (*Pager[T], error) {
	ref, rules, err := listRequest(req)
	if err != nil {
		return nil, err
	}
	if rules.page == nil {
		return nil, missingRule(ref, "pagination")
	}
	size := int(ref.Get(rules.page.size).Int())
	if size < 0 {
		return nil, invalid("page_size", "must be nonnegative")
	}
	if size == 0 {
		size = DefaultPageSize
	}
	size = min(size, MaxPageSize)
	p := &Pager[T]{size: size, Limit: size + 1}
	var options pagerOptions
	for _, opt := range opts {
		if opt == nil {
			return nil, invalidRules(fmt.Errorf("nil pager option"))
		}
		if err := opt(&options); err != nil {
			return nil, invalidRules(err)
		}
	}
	p.codec = options.Codec
	meta, err := metadataFor(reflect.TypeFor[T]())
	if err != nil {
		return nil, invalidRules(err)
	}
	if rules.filter != nil {
		p.Filter, err = rules.filter.parse(ref)
		if err != nil {
			return nil, err
		}
	}
	if rules.order != nil {
		p.OrderBy, err = rules.order.parse(ref)
		if err != nil {
			return nil, err
		}
	}
	if err = p.prepareOrder(meta); err != nil {
		return nil, err
	}
	p.hash, err = rules.page.fingerprint(ref, p.OrderBy.Fields, p.columns, meta.unique)
	if err != nil {
		return nil, invalid("page_token", "cannot fingerprint request")
	}
	if raw := ref.Get(rules.page.token).String(); raw != "" {
		values, err := p.codec.Decode(raw, p.hash, len(p.columns), time.Now())
		if err != nil {
			return nil, invalidToken(err)
		}
		boundary, err := seek(p.OrderBy.Fields, p.columns, values)
		if err != nil {
			return nil, invalidToken(err)
		}
		p.Filter = filtering.And(p.Filter, boundary)
	}
	return p, nil
}

func (p *Pager[T]) prepareOrder(meta *pagerMetadata) error {
	seen := make(map[string]bool)
	desc := false
	for _, f := range p.OrderBy.Fields {
		if seen[f.Path] {
			return invalid("order_by", "duplicate field "+f.Path)
		}
		seen[f.Path] = true
		desc = f.Desc
	}
	for _, name := range meta.unique {
		if !seen[name] {
			p.OrderBy.Fields = append(p.OrderBy.Fields, ordering.Field{Path: name, Desc: desc})
		}
	}
	if len(p.OrderBy.Fields) > token.MaxValues {
		return invalid("order_by", "too many sort fields")
	}
	for _, f := range p.OrderBy.Fields {
		col, ok := meta.fields[f.Path]
		if !ok || !col.supported() {
			return invalidRules(fmt.Errorf("missing or unsupported sort field %q", f.Path))
		}
		p.columns = append(p.columns, col)
	}
	return nil
}

// Frame each component so request bytes cannot overlap the ordering metadata.
func (r *pageRule) fingerprint(ref protoreflect.Message, order []ordering.Field, columns []sortColumn, unique []string) ([32]byte, error) {
	cloned := proto.Clone(ref.Interface())
	msg := cloned.ProtoReflect()
	msg.Clear(r.size)
	msg.Clear(r.token)
	wire, err := (proto.MarshalOptions{Deterministic: true}).Marshal(cloned)
	if err != nil {
		return [32]byte{}, err
	}
	data := binary.AppendUvarint(nil, uint64(len(wire)))
	data = append(data, wire...)
	part := func(s string) { data = binary.AppendUvarint(data, uint64(len(s))); data = append(data, s...) }
	part(string(ref.Descriptor().FullName()))
	data = binary.AppendUvarint(data, uint64(len(order)))
	for i, f := range order {
		part(f.Path)
		part(columns[i].typ.String())
		if f.Desc {
			data = append(data, 1)
		} else {
			data = append(data, 0)
		}
	}
	for _, name := range unique {
		part(name)
	}
	return sha256.Sum256(data), nil
}

// Result trims the lookahead row and encodes the final visible row, before any DTO conversion.
func (p *Pager[T]) Result(rows []T) ([]T, string, error) {
	if len(rows) <= p.size {
		return rows, "", nil
	}
	rows = rows[:p.size:p.size]
	last := reflect.ValueOf(&rows[p.size-1]).Elem()
	values := make([][]byte, len(p.columns))
	for i, col := range p.columns {
		value, err := col.encode(last)
		if err != nil {
			return nil, "", encodingError(err)
		}
		values[i] = value
	}
	next, err := p.codec.Encode(p.hash, values, time.Now())
	if err != nil {
		return nil, "", encodingError(err)
	}
	return rows, next, nil
}
