package quepaxa

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"unicode/utf8"
)

// Big endian, fixed-width numbers. IDs carry a uint32 byte length.
// References contain priority, proposer ID and hash, never proposal values.
const (
	certMagic            = "QCT\x01"
	recordMagic          = "QDR\x01"
	decisionRecordHeader = len(recordMagic) + 4 + 4
	certLimit            = 1 << 20
	hasFirst             = 1
	hasPrior             = 2
	hasReconfiguration   = 4
)

var errCertificate = errors.New("invalid binary QuePaxa certificate")
var errDecisionRecord = errors.New("invalid binary decision WAL record")

func encodeCertificate(configID uint, d Decision) ([]byte, error) {
	if d.Slot == 0 || d.Step == 0 || len(d.Summaries) == 0 || len(d.Summaries) > certLimit/14 {
		return nil, errCertificate
	}
	b := make([]byte, 0, 256)
	b = append(b, certMagic...)
	b = binary.BigEndian.AppendUint64(b, uint64(configID))
	b = binary.BigEndian.AppendUint64(b, uint64(d.Slot))
	b = binary.BigEndian.AppendUint64(b, uint64(d.Step))
	b = binary.BigEndian.AppendUint32(b, uint32(len(d.Summaries)))
	id := func(n NodeID) bool {
		if len(n) > certLimit-len(b)-4 || !utf8.ValidString(string(n)) {
			return false
		}
		b = binary.BigEndian.AppendUint32(b, uint32(len(n)))
		b = append(b, n...)
		return true
	}
	ref := func(p *Proposal) bool {
		b = append(b, p.Priority[:]...)
		if !id(p.ProposerID) {
			return false
		}
		b = append(b, p.Hash[:]...)
		return true
	}
	if !ref(&d.Proposal) {
		return nil, errCertificate
	}
	for _, s := range d.Summaries {
		if s.RecorderID == "" || !id(s.RecorderID) || s.Step == 0 {
			return nil, errCertificate
		}
		b = binary.BigEndian.AppendUint64(b, uint64(s.Step))
		var flags byte
		if s.FirstCurrent != nil {
			flags |= hasFirst
		}
		if s.AggregatePrior != nil {
			flags |= hasPrior
		}
		if s.ReconfigurationID != (ValueHash{}) {
			flags |= hasReconfiguration
		}
		b = append(b, flags)
		if s.FirstCurrent != nil && !ref(s.FirstCurrent) || s.AggregatePrior != nil && !ref(s.AggregatePrior) {
			return nil, errCertificate
		}
		if flags&hasReconfiguration != 0 {
			b = append(b, s.ReconfigurationID[:]...)
		}
	}
	if len(b) > certLimit {
		return nil, errCertificate
	}
	return b, nil
}

// DecodeCertificate decodes structural evidence only. It does not verify
// membership, a quorum, the proposal value or authority to apply a decision.
func DecodeCertificate(data []byte) (uint, Decision, error) {
	return decodeCertificate(data)
}

func decodeCertificate(data []byte) (uint, Decision, error) {
	if len(data) < 32 || len(data) > certLimit || string(data[:4]) != certMagic {
		return 0, Decision{}, errCertificate
	}
	config := binary.BigEndian.Uint64(data[4:])
	d := Decision{ConfigID: uint(config), Slot: Slot(binary.BigEndian.Uint64(data[12:])), Step: Step(binary.BigEndian.Uint64(data[20:]))}
	count := binary.BigEndian.Uint32(data[28:])
	data = data[32:]
	// Recorded proposals may have an empty proposer. A malformed ID is
	// never equivalent to a successfully decoded zero-length ID.
	id := func() (NodeID, bool) {
		if len(data) < 4 {
			return "", false
		}
		n := binary.BigEndian.Uint32(data)
		data = data[4:]
		if n > uint32(len(data)) || !utf8.Valid(data[:n]) {
			return "", false
		}
		name := NodeID(data[:n])
		data = data[n:]
		return name, true
	}
	ref := func(p *Proposal) bool {
		if len(data) < 32 {
			return false
		}
		copy(p.Priority[:], data)
		data = data[32:]
		var ok bool
		p.ProposerID, ok = id()
		if !ok || len(data) < 32 {
			return false
		}
		copy(p.Hash[:], data)
		data = data[32:]
		return true
	}
	// Minimum summary: length, one ID byte, step, flags. Bound before allocating.
	if uint64(d.ConfigID) != config || d.Slot == 0 || d.Step == 0 || !ref(&d.Proposal) || count == 0 || count > uint32(len(data)/14) {
		return 0, Decision{}, errCertificate
	}
	d.Summaries = make([]Summary, count)
	for i := range d.Summaries {
		s := &d.Summaries[i]
		var ok bool
		s.RecorderID, ok = id()
		if !ok || s.RecorderID == "" || len(data) < 9 {
			return 0, Decision{}, errCertificate
		}
		s.Step = Step(binary.BigEndian.Uint64(data))
		flags := data[8]
		data = data[9:]
		if s.Step == 0 || flags&^(hasFirst|hasPrior|hasReconfiguration) != 0 {
			return 0, Decision{}, errCertificate
		}
		if flags&hasFirst != 0 {
			s.FirstCurrent = new(Proposal)
			if !ref(s.FirstCurrent) {
				return 0, Decision{}, errCertificate
			}
		}
		if flags&hasPrior != 0 {
			s.AggregatePrior = new(Proposal)
			if !ref(s.AggregatePrior) {
				return 0, Decision{}, errCertificate
			}
		}
		if flags&hasReconfiguration != 0 {
			if len(data) < 32 {
				return 0, Decision{}, errCertificate
			}
			copy(s.ReconfigurationID[:], data)
			if s.ReconfigurationID == (ValueHash{}) {
				return 0, Decision{}, errCertificate
			}
			data = data[32:]
		}
	}
	if len(data) != 0 {
		return 0, Decision{}, errCertificate
	}
	return d.ConfigID, d, nil
}

func encodeDecisionRecord(value, cert []byte) ([]byte, error) {
	if _, _, err := decodeCertificate(cert); err != nil {
		return nil, err
	}
	return frameDecisionRecord(nil, value, cert)
}

// Only for certificates already validated by the caller. Include the
// optional outer qlog marker in the same allocation as the record.
func frameDecisionRecord(prefix, value, cert []byte) ([]byte, error) {
	if len(value) > maxProfileValueBytes || len(cert) > certLimit || !bytes.HasPrefix(cert, []byte(certMagic)) {
		return nil, errDecisionRecord
	}
	b := make([]byte, 0, len(prefix)+decisionRecordHeader+len(value)+len(cert))
	b = append(b, prefix...)
	b = append(b, recordMagic...)
	b = binary.BigEndian.AppendUint32(b, uint32(len(value)))
	b = binary.BigEndian.AppendUint32(b, uint32(len(cert)))
	b = append(b, value...)
	return append(b, cert...), nil
}

func decodeDecisionRecord(data []byte) ([]byte, []byte, error) {
	value, cert, err := splitDecisionRecord(data)
	if err != nil {
		return nil, nil, err
	}
	if _, _, err := decodeCertificate(cert); err != nil {
		return nil, nil, err
	}
	return value, cert, nil
}

// All persisted reads must bind the outer qlog identity to both the
// certificate and the actual bytes, even when a decision is cold.
func decodeStoredDecision(data []byte, slot uint64, hash [32]byte) (Decision, []byte, error) {
	value, cert, err := splitDecisionRecord(data)
	if err != nil {
		return Decision{}, nil, err
	}
	_, d, err := decodeCertificate(cert)
	if err != nil {
		return Decision{}, nil, err
	}
	if uint64(d.Slot) != slot || d.Proposal.Hash != hash || sha256.Sum256(value) != hash {
		return Decision{}, nil, errors.New("recover QuePaxa decision identity mismatch")
	}
	d.Proposal.Value = value
	return d, cert, nil
}

// The caller must decode the certificate before accepting the record.
func splitDecisionRecord(data []byte) ([]byte, []byte, error) {
	if len(data) < decisionRecordHeader || string(data[:4]) != recordMagic {
		return nil, nil, errDecisionRecord
	}
	n, m := binary.BigEndian.Uint32(data[4:]), binary.BigEndian.Uint32(data[8:])
	data = data[decisionRecordHeader:]
	if n > maxProfileValueBytes || m > certLimit || uint64(n)+uint64(m) != uint64(len(data)) {
		return nil, nil, errDecisionRecord
	}
	return bytes.Clone(data[:n]), bytes.Clone(data[n:]), nil
}
