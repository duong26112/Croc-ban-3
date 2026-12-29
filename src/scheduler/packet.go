package scheduler

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"errors"
	"io"

	"github.com/schollz/croc/v10/src/compress"
	"github.com/schollz/croc/v10/src/crypt"
)

const header = 17
const (
	Data byte = 1
	Ack  byte = 2
)

var errPacket = errors.New("invalid dual relay packet")

func Pack(key []byte, kind byte, c Chunk, data []byte, compressed bool) ([]byte, error) {
	if c.Size < 1 || c.Size > Max || c.Offset < 0 || c.Offset%Block != 0 ||
		!(kind == Data && len(data) == c.Size || kind == Ack && len(data) == 0) {
		return nil, errPacket
	}
	b := make([]byte, header+len(data))
	b[0] = kind
	binary.LittleEndian.PutUint32(b[1:], c.File)
	binary.LittleEndian.PutUint64(b[5:], uint64(c.Offset))
	binary.LittleEndian.PutUint32(b[13:], uint32(c.Size))
	copy(b[header:], data)
	if compressed && kind == Data {
		b = compress.Compress(b)
	}
	return crypt.Encrypt(b, key)
}

func Unpack(key []byte, kind byte, wire []byte, compressed bool) (Chunk, []byte, error) {
	b, err := crypt.Decrypt(wire, key)
	if err != nil {
		return Chunk{}, nil, err
	}
	if compressed && kind == Data {
		reader := flate.NewReader(bytes.NewReader(b))
		defer reader.Close()
		b, err = io.ReadAll(io.LimitReader(reader, Max+header+1))
		if err != nil {
			return Chunk{}, nil, err
		}
	}
	if len(b) < header || b[0] != kind {
		return Chunk{}, nil, errPacket
	}
	c := Chunk{binary.LittleEndian.Uint32(b[1:]), int64(binary.LittleEndian.Uint64(b[5:])), int(binary.LittleEndian.Uint32(b[13:]))}
	data := b[header:]
	if c.Size < 1 || c.Size > Max || c.Offset < 0 || c.Offset%Block != 0 ||
		!(kind == Data && len(data) == c.Size || kind == Ack && len(data) == 0) {
		return Chunk{}, nil, errPacket
	}
	return c, data, nil
}
