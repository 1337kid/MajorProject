// Package transport implements framed TCP communication between ALO-Consensus
// nodes for exchanging Raft protocol messages.
package transport

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

const (
	// DefaultMaxMessageBytes caps the serialized size of a single Raft message
	// frame to guard against malformed length prefixes exhausting memory.
	DefaultMaxMessageBytes = 64 << 20 // 64 MiB

	frameVersion    byte = 1
	frameTypeRaft   byte = 1
	frameHeaderSize      = 8 // [2B magic][1B version][1B type][4B payload length]
	frameCRCSize         = 4 // [4B CRC32C]
)

var (
	frameMagic = [2]byte{'A', 'L'}
	frameCRC   = crc32.MakeTable(crc32.Castagnoli)

	// ErrNilMessage is returned when attempting to serialize a nil Raft message.
	ErrNilMessage = errors.New("transport: nil raft message")
	// ErrInvalidFrame is returned when an inbound TCP frame fails header or CRC checks.
	ErrInvalidFrame = errors.New("transport: invalid frame")
	// ErrMessageTooLarge is returned when a message exceeds MaxMessageBytes.
	ErrMessageTooLarge = errors.New("transport: message exceeds maximum size")
)

// MarshalFrame serializes msg into a length-prefixed, CRC32C-checked wire frame:
// [2B "AL"][1B version][1B type][4B big-endian length][protobuf payload][4B CRC32C].
func MarshalFrame(msg *pb.Message, maxBytes int) ([]byte, error) {
	if msg == nil {
		return nil, ErrNilMessage
	}
	if maxBytes <= 0 {
		maxBytes = DefaultMaxMessageBytes
	}

	payload, err := proto.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("transport: marshal raft message: %w", err)
	}
	if len(payload) > maxBytes {
		return nil, fmt.Errorf("%w: %d > %d bytes", ErrMessageTooLarge, len(payload), maxBytes)
	}

	frame := make([]byte, frameHeaderSize+len(payload)+frameCRCSize)
	frame[0] = frameMagic[0]
	frame[1] = frameMagic[1]
	frame[2] = frameVersion
	frame[3] = frameTypeRaft
	binary.BigEndian.PutUint32(frame[4:frameHeaderSize], uint32(len(payload)))
	copy(frame[frameHeaderSize:], payload)

	crcOffset := frameHeaderSize + len(payload)
	sum := crc32.Checksum(frame[:crcOffset], frameCRC)
	binary.BigEndian.PutUint32(frame[crcOffset:], sum)
	return frame, nil
}

// EncodeMessage serializes msg and writes its complete wire frame to w.
func EncodeMessage(w io.Writer, msg *pb.Message, maxBytes int) error {
	frame, err := MarshalFrame(msg, maxBytes)
	if err != nil {
		return err
	}
	return writeAll(w, frame)
}

// DecodeMessage reads one wire frame from r, verifies its header and CRC32C
// checksum, and unmarshals the Raft message. Returns io.EOF only when r is at
// a clean frame boundary with zero bytes read.
func DecodeMessage(r io.Reader, maxBytes int) (*pb.Message, error) {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxMessageBytes
	}

	var header [frameHeaderSize]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, err
	}

	if header[0] != frameMagic[0] || header[1] != frameMagic[1] {
		return nil, fmt.Errorf("%w: bad magic %x%x", ErrInvalidFrame, header[0], header[1])
	}
	if header[2] != frameVersion {
		return nil, fmt.Errorf("%w: unsupported version %d", ErrInvalidFrame, header[2])
	}
	if header[3] != frameTypeRaft {
		return nil, fmt.Errorf("%w: unknown frame type %d", ErrInvalidFrame, header[3])
	}

	payloadLen := binary.BigEndian.Uint32(header[4:frameHeaderSize])
	if int(payloadLen) > maxBytes || uint64(payloadLen) > uint64(maxBytes) {
		return nil, fmt.Errorf("%w: %d > %d bytes", ErrMessageTooLarge, payloadLen, maxBytes)
	}

	body := make([]byte, int(payloadLen)+frameCRCSize)
	if _, err := io.ReadFull(r, body); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, io.ErrUnexpectedEOF
		}
		return nil, err
	}

	payload := body[:payloadLen]
	wantCRC := binary.BigEndian.Uint32(body[payloadLen:])

	digest := crc32.New(frameCRC)
	_, _ = digest.Write(header[:])
	_, _ = digest.Write(payload)
	if digest.Sum32() != wantCRC {
		return nil, fmt.Errorf("%w: checksum mismatch", ErrInvalidFrame)
	}

	msg := &pb.Message{}
	if err := proto.Unmarshal(payload, msg); err != nil {
		return nil, fmt.Errorf("%w: unmarshal raft message: %v", ErrInvalidFrame, err)
	}
	return msg, nil
}

func writeAll(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}
