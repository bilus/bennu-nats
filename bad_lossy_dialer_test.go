package bennunats_test

import (
	"bufio"
	"bytes"
	"io"
	"net"
	"strconv"
)

// badLossyDialer dials connections that lose the first message on a subject.
type badLossyDialer struct{ subject string }

func (d badLossyDialer) Dial(network, address string) (net.Conn, error) {
	conn, err := net.Dial(network, address)
	if err != nil {
		return nil, err //nolint:wrapcheck // as from a plain connection
	}
	return &badLossyConn{Conn: conn, reader: bufio.NewReader(conn), subject: d.subject, hasLost: false, unread: nil}, nil
}

type badLossyConn struct {
	net.Conn
	reader  *bufio.Reader
	subject string
	hasLost bool
	unread  []byte
}

func (c *badLossyConn) Read(p []byte) (int, error) {
	for len(c.unread) == 0 {
		frame, subject, err := c.readFrame()
		if err != nil {
			return 0, err
		}
		if subject == c.subject && !c.hasLost {
			c.hasLost = true
			continue
		}
		c.unread = frame
	}
	n := copy(p, c.unread)
	c.unread = c.unread[n:]
	return n, nil
}

// readFrame returns the next line of the NATS protocol, with the payload and the subject if it is a message.
func (c *badLossyConn) readFrame() (frame []byte, subject string, err error) {
	line, err := c.reader.ReadBytes('\n')
	if err != nil {
		return nil, "", err //nolint:wrapcheck // as from a plain connection
	}
	fields := bytes.Fields(line)
	if len(fields) == 0 || !bytes.HasSuffix(fields[0], []byte("MSG")) {
		return line, "", nil
	}
	size, err := strconv.Atoi(string(fields[len(fields)-1]))
	if err != nil {
		return nil, "", err //nolint:wrapcheck // as from a plain connection
	}
	payload := make([]byte, size+len("\r\n"))
	if _, err := io.ReadFull(c.reader, payload); err != nil {
		return nil, "", err //nolint:wrapcheck // as from a plain connection
	}
	return append(line, payload...), string(fields[1]), nil
}
