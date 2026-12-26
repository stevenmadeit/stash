package store

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"time"
)

const (
	opSet         byte = 1
	opDelete      byte = 2
	maxRecordSize      = 16 * 1024 * 1024
)

func (s *Store) appendRecord(op byte, key, value string, expiresAt time.Time) error {
	if !s.walEnabled {
		return nil
	}
	if s.walErr != nil {
		return fmt.Errorf("WAL is unusable after an earlier write failure: %w", s.walErr)
	}
	if s.wal == nil {
		return fmt.Errorf("WAL is closed")
	}

	record, err := encodeRecord(op, key, value, expiresAt)
	if err != nil {
		return err
	}
	start, err := s.wal.Seek(0, io.SeekCurrent)
	if err != nil {
		return fmt.Errorf("locate WAL end: %w", err)
	}
	if err := writeFull(s.wal, record); err == nil && s.syncWrites {
		err = s.wal.Sync()
	}
	if err != nil {
		rollbackErr := s.wal.Truncate(start)
		_, seekErr := s.wal.Seek(start, io.SeekStart)
		if rollbackErr == nil && seekErr == nil && s.syncWrites {
			rollbackErr = s.wal.Sync()
		}
		s.walErr = errors.Join(err, rollbackErr, seekErr)
		return fmt.Errorf("append WAL record: %w", s.walErr)
	}
	return nil
}

func writeFull(w io.Writer, data []byte) error {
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

func encodeRecord(op byte, key, value string, expiry ...time.Time) ([]byte, error) {
	expiresAt := time.Time{}
	if len(expiry) > 0 {
		expiresAt = expiry[0]
	}
	keyLen, valueLen := len(key), len(value)
	payloadLen := 1 + 4 + keyLen + 4 + valueLen + 8
	if keyLen == 0 || payloadLen > maxRecordSize || uint64(keyLen) > uint64(^uint32(0)) || uint64(valueLen) > uint64(^uint32(0)) {
		return nil, fmt.Errorf("WAL record is invalid or too large")
	}
	if op != opSet && op != opDelete || op == opDelete && valueLen != 0 {
		return nil, fmt.Errorf("invalid WAL operation")
	}

	record := make([]byte, 4+payloadLen+4)
	binary.BigEndian.PutUint32(record[:4], uint32(payloadLen))
	payload := record[4 : 4+payloadLen]
	payload[0] = op
	binary.BigEndian.PutUint32(payload[1:5], uint32(keyLen))
	copy(payload[5:5+keyLen], key)
	valueLenAt := 5 + keyLen
	binary.BigEndian.PutUint32(payload[valueLenAt:valueLenAt+4], uint32(valueLen))
	copy(payload[valueLenAt+4:], value)
	expiryNanos := int64(0)
	if !expiresAt.IsZero() {
		expiryNanos = expiresAt.UnixNano()
	}
	binary.BigEndian.PutUint64(payload[valueLenAt+4+valueLen:], uint64(expiryNanos))
	binary.BigEndian.PutUint32(record[4+payloadLen:], crc32.ChecksumIEEE(payload))
	return record, nil
}

func (s *Store) replay() error {
	if _, err := s.wal.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("seek WAL: %w", err)
	}

	var offset int64
	for {
		var header [4]byte
		_, err := io.ReadFull(s.wal, header[:])
		if errors.Is(err, io.EOF) {
			break
		}
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return s.truncateWAL(offset)
		}
		if err != nil {
			return fmt.Errorf("read WAL header at %d: %w", offset, err)
		}

		payloadLen := binary.BigEndian.Uint32(header[:])
		if payloadLen < 9 || payloadLen > maxRecordSize {
			return fmt.Errorf("invalid WAL record length %d at %d", payloadLen, offset)
		}
		body := make([]byte, int(payloadLen)+4)
		_, err = io.ReadFull(s.wal, body)
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return s.truncateWAL(offset)
		}
		if err != nil {
			return fmt.Errorf("read WAL record at %d: %w", offset, err)
		}
		payload, checksum := body[:payloadLen], binary.BigEndian.Uint32(body[payloadLen:])
		if crc32.ChecksumIEEE(payload) != checksum {
			return fmt.Errorf("WAL checksum mismatch at %d", offset)
		}
		op, key, value, expiresAt, err := decodeRecord(payload)
		if err != nil {
			return fmt.Errorf("invalid WAL record at %d: %w", offset, err)
		}
		s.apply(op, key, value, expiresAt)
		offset += int64(4 + payloadLen + 4)
	}
	_, err := s.wal.Seek(offset, io.SeekStart)
	if err != nil {
		return fmt.Errorf("seek WAL end: %w", err)
	}
	return nil
}

func (s *Store) truncateWAL(offset int64) error {
	if err := s.wal.Truncate(offset); err != nil {
		return fmt.Errorf("truncate incomplete WAL record: %w", err)
	}
	if _, err := s.wal.Seek(offset, io.SeekStart); err != nil {
		return fmt.Errorf("seek truncated WAL: %w", err)
	}
	return nil
}

func decodeRecord(payload []byte) (byte, string, string, time.Time, error) {
	if len(payload) < 9 {
		return 0, "", "", time.Time{}, fmt.Errorf("record is too short")
	}
	op := payload[0]
	keyLen := uint64(binary.BigEndian.Uint32(payload[1:5]))
	if keyLen == 0 || keyLen > uint64(len(payload)-9) {
		return 0, "", "", time.Time{}, fmt.Errorf("invalid key length")
	}
	valueLenAt := 5 + int(keyLen)
	valueLen := uint64(binary.BigEndian.Uint32(payload[valueLenAt : valueLenAt+4]))
	remaining := uint64(len(payload) - valueLenAt - 4)
	if valueLen > remaining || remaining-valueLen != 0 && remaining-valueLen != 8 {
		return 0, "", "", time.Time{}, fmt.Errorf("invalid value length")
	}
	key := string(payload[5:valueLenAt])
	valueEnd := valueLenAt + 4 + int(valueLen)
	value := string(payload[valueLenAt+4 : valueEnd])
	expiresAt := time.Time{}
	if remaining-valueLen == 8 {
		expiryNanos := int64(binary.BigEndian.Uint64(payload[valueEnd:]))
		if expiryNanos != 0 {
			expiresAt = time.Unix(0, expiryNanos)
		}
	}
	if op != opSet && op != opDelete || op == opDelete && valueLen != 0 {
		return 0, "", "", time.Time{}, fmt.Errorf("invalid operation")
	}
	return op, key, value, expiresAt, nil
}

func (s *Store) apply(op byte, key, value string, expiresAt time.Time) {
	if op == opSet {
		s.values[key] = entry{value: value, expiresAt: expiresAt}
	} else {
		delete(s.values, key)
	}
}
