package cronet

import (
	"bytes"
	"io"
	"net"
	"os"
	"testing"

	"github.com/sagernet/sing/common/bufio"
)

type paddingTestConn struct {
	net.Conn
	wire   bytes.Buffer
	writes int
}

func (c *paddingTestConn) Read(p []byte) (int, error) { return c.wire.Read(p) }
func (c *paddingTestConn) Write(p []byte) (int, error) {
	c.writes++
	return c.wire.Write(p)
}

func TestCopyAcrossLastPaddingFrame(t *testing.T) {
	for _, pad := range []byte{0, 2} {
		wire := new(paddingTestConn)
		for range paddingCount - 1 {
			wire.wire.Write([]byte{0, 1, 0, 'x'})
		}
		wire.wire.Write([]byte{0, 3, pad, 'a', 'b', 'c'})
		wire.wire.Write(make([]byte, int(pad)))
		wire.wire.WriteString("tail")
		conn := &naiveConn{Conn: wire}
		prefix := make([]byte, paddingCount)
		if _, err := io.ReadFull(conn, prefix); err != nil || string(prefix) != "xxxxxxxa" {
			t.Fatalf("padding %d: read prefix %q, error %v", pad, prefix, err)
		}
		if conn.ReaderReplaceable() {
			t.Fatalf("padding %d: bypassed incomplete final frame", pad)
		}
		var remainder bytes.Buffer
		if _, err := bufio.Copy(&remainder, conn); err != nil || remainder.String() != "bctail" {
			t.Fatalf("padding %d: copied %q, error %v", pad, remainder.String(), err)
		}
	}
}

func TestLargeWriteAcrossLastPaddingFrame(t *testing.T) {
	wire := new(paddingTestConn)
	writer := &naiveConn{Conn: wire}
	reader := &naiveConn{Conn: wire}
	writer.writePadding = paddingCount - 1
	reader.readPadding = paddingCount - 1
	data := bytes.Repeat([]byte("0123456789abcdef"), 1<<16)
	n, err := writer.Write(data)
	if err != nil || n != len(data) || wire.writes != 2 {
		t.Fatalf("wrote %d bytes in %d calls, error %v", n, wire.writes, err)
	}
	got, err := io.ReadAll(reader)
	if err != nil || !bytes.Equal(data, got) {
		t.Fatalf("round trip returned %d bytes, error %v", len(got), err)
	}
	wire.writes = 0
	n, err = writer.Write(data)
	if err != nil || n != len(data) || wire.writes != 1 || !bytes.Equal(wire.wire.Bytes(), data) {
		t.Fatalf("unframed write returned %d bytes in %d calls, error %v", n, wire.writes, err)
	}
}

// oneReadTimeout interrupts the frame at an exact wire offset.
type oneReadTimeout struct{}

func (oneReadTimeout) Read([]byte) (int, error) { return 0, os.ErrDeadlineExceeded }

func TestResumePaddingReadAtEveryBoundary(t *testing.T) {
	wire := []byte{0, 5, 2, 'h', 'e', 'l', 'l', 'o', 0, 0, '!'}
	for split := 0; split < len(wire); split++ {
		p := paddingConn{readPadding: paddingCount - 1}
		before := io.MultiReader(bytes.NewReader(wire[:split]), oneReadTimeout{})
		var got bytes.Buffer
		b := make([]byte, 3)
		for {
			n, err := p.readWithPadding(before, b)
			got.Write(b[:n])
			if err == os.ErrDeadlineExceeded {
				break
			}
			if err != nil {
				t.Fatalf("split %d: %v", split, err)
			}
		}
		after := bytes.NewReader(wire[split:])
		for {
			n, err := p.readWithPadding(after, b)
			got.Write(b[:n])
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatalf("split %d: %v", split, err)
			}
		}
		if got.String() != "hello!" {
			t.Fatalf("split %d: got %q", split, got.String())
		}
	}
}
