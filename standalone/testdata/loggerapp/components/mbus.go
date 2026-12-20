package components

import (
	"context"
	"github.com/viant/datly/runtime/handler"
	"github.com/viant/datly/runtime/handler/custom"
	"github.com/viant/xdatly"
	h "github.com/viant/xdatly/handler"
)

type MbusComponent struct {
	Publish xdatly.Component[PublishInput, PublishOutput] `component:"Publish,path=/publish,method=POST,handler=NewPublish"`
}

type NamedMbusComponent struct {
	Publish xdatly.Component[NamedPublishInput, PublishOutput] `component:"NamedPublish,path=/publish-named,method=POST,handler=NewNamedPublish"`
}

type NamedPublishInput struct {
	Bus  h.MessageBus `parameter:"Bus,kind=mbus,in=records.queue,required=true" json:"-"`
	Body string       `parameter:"Body,kind=body,in=body" json:"body"`
}

func (NamedMbusComponent) DatlyHandler(name string) func() (handler.TypedHandler, error) {
	if name == "NewNamedPublish" || name == Package+".NewNamedPublish" {
		return custom.Factory(NewNamedPublish)
	}
	return nil
}

type namedPublisher struct{}

func NewNamedPublish() h.Contract[NamedPublishInput, PublishOutput] { return &namedPublisher{} }

func (*namedPublisher) Exec(ctx context.Context, _ h.Session, in *NamedPublishInput, out *PublishOutput) error {
	ack, err := in.Bus.Push(ctx, in.Bus.Message("", in.Body))
	if err != nil {
		return err
	}
	out.ID = ack.MessageID
	return nil
}

func (MbusComponent) DatlyHandler(name string) func() (handler.TypedHandler, error) {
	if name == "NewPublish" || name == Package+".NewPublish" {
		return custom.Factory(NewPublish)
	}
	return nil
}

type PublishInput struct {
	Bus  h.MessageBus `parameter:"Bus,kind=mbus,required=true" json:"-"`
	Body string       `parameter:"Body,kind=body,in=body" json:"body"`
}
type PublishOutput struct {
	ID string `json:"id"`
}
type publishHandler struct{}

func NewPublish() h.Contract[PublishInput, PublishOutput] { return &publishHandler{} }
func (*publishHandler) Exec(ctx context.Context, _ h.Session, in *PublishInput, out *PublishOutput) error {
	ack, err := in.Bus.Push(ctx, in.Bus.Message("records", in.Body))
	if err != nil {
		return err
	}
	out.ID = ack.MessageID
	return nil
}
