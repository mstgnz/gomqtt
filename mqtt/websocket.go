package mqtt

import (
	"errors"
	"io"
	"net"
	"os"
	"time"

	"github.com/gorilla/websocket"
)

const (
	packetHeaderSize    = 5         // largest fixed header
	minWebSocketMessage = 64 * 1024 // clients may put many small packets into one message
)

var errNotBinary = errors.New("websocket message is not binary")

// webSocketConn is a net.Conn over a WebSocket. An MQTT packet may span messages and a message
// may hold several packets (MQTT-6.0.0-2). One goroutine reads and one writes, as gorilla asks.
type webSocketConn struct {
	*websocket.Conn
	reader io.Reader // rest of the current message
}

func (w *webSocketConn) Read(b []byte) (int, error) {
	for {
		if w.reader == nil {
			kind, reader, err := w.NextReader()
			if err != nil {
				if websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
					return 0, io.EOF
				}
				return 0, readError(err)
			}
			if kind != websocket.BinaryMessage { // MQTT-6.0.0-1
				return 0, errNotBinary
			}
			w.reader = reader
		}
		n, err := w.reader.Read(b)
		if errors.Is(err, io.EOF) {
			w.reader, err = nil, nil
			if n == 0 {
				continue
			}
		}
		return n, readError(err)
	}
}

// readError gives a timeout the error that any net.Conn returns. gorilla hides it in a type of its own.
func readError(err error) error {
	if e, ok := errors.AsType[net.Error](err); ok && e.Timeout() {
		return os.ErrDeadlineExceeded
	}
	return err
}

func (w *webSocketConn) Write(b []byte) (int, error) {
	if err := w.WriteMessage(websocket.BinaryMessage, b); err != nil {
		return 0, err
	}
	return len(b), nil
}

func (w *webSocketConn) SetDeadline(t time.Time) error {
	return errors.Join(w.SetReadDeadline(t), w.SetWriteDeadline(t))
}
