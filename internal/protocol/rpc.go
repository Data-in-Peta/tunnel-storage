// Organization: Data in Peta
// Author: Arpana Shrivastva

package protocol

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync/atomic"
)

// Opener and Accepter are satisfied by *yamux.Session.
type Opener interface {
	Open() (net.Conn, error)
}

type Accepter interface {
	Accept() (net.Conn, error)
}

var reqCounter atomic.Uint32

// Call sends req on a fresh stream and waits for the response. A peer
// *Error response is returned as a *RemoteError.
func Call(ctx context.Context, o Opener, req Message) (Message, error) {
	st, err := openContext(ctx, o)
	if err != nil {
		return nil, err
	}
	defer st.Close()
	if dl, ok := ctx.Deadline(); ok {
		_ = st.SetDeadline(dl)
	}
	stop := context.AfterFunc(ctx, func() { st.Close() })
	defer stop()

	c := NewConn(st)
	id := reqCounter.Add(1)
	if err := c.WriteMsg(id, req); err != nil {
		return nil, ctxErr(ctx, err)
	}
	rid, resp, err := c.ReadMsg()
	if err != nil {
		return nil, ctxErr(ctx, err)
	}
	if rid != id {
		return nil, fmt.Errorf("protocol: response id %d for request %d", rid, id)
	}
	if e, ok := resp.(*Error); ok {
		return nil, e.Err()
	}
	return resp, nil
}

// openContext opens a stream but gives up when ctx ends; stream setup can
// otherwise wait much longer on a dead connection.
func openContext(ctx context.Context, o Opener) (net.Conn, error) {
	type opened struct {
		st  net.Conn
		err error
	}
	ch := make(chan opened, 1)
	go func() {
		st, err := o.Open()
		ch <- opened{st, err}
	}()
	select {
	case r := <-ch:
		if r.err != nil {
			return nil, fmt.Errorf("open stream: %w", r.err)
		}
		return r.st, nil
	case <-ctx.Done():
		go func() {
			if r := <-ch; r.st != nil {
				r.st.Close()
			}
		}()
		return nil, ctx.Err()
	}
}

func ctxErr(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}

// Handler answers one request. Returning an error sends an *Error reply.
type Handler func(ctx context.Context, req Message) (Message, error)

// Serve accepts streams until the accepter fails and answers every request
// on them with h. Each stream may carry several sequential requests.
func Serve(ctx context.Context, a Accepter, h Handler, log *slog.Logger) error {
	for {
		st, err := a.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		go ServeStream(ctx, st, h, log)
	}
}

// ServeStream answers sequential requests on one stream until it closes.
func ServeStream(ctx context.Context, st net.Conn, h Handler, log *slog.Logger) {
	defer st.Close()
	c := NewConn(st)
	for {
		id, req, err := c.ReadMsg()
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				log.Debug("stream read failed", "err", err)
				_ = c.WriteMsg(id, &Error{Code: CodeProtocol, Message: err.Error()})
			}
			return
		}
		resp, err := h(ctx, req)
		if err != nil {
			resp = ToError(err)
		}
		c.SetCompress(c.LastCompressed())
		if err := c.WriteMsg(id, resp); err != nil {
			log.Debug("stream write failed", "err", err)
			return
		}
	}
}
