package quepaxa

import (
	"bytes"
	"encoding/binary"
	"reflect"
	"testing"
)

func TestBinaryCertificateEmptyProposerRequiresRecorder(t *testing.T) {
	p := Proposal{Priority: highestPriority, Hash: ValueHash{1}}
	d := Decision{ConfigID: 1, Slot: 9, Step: 6, Proposal: p, Summaries: []Summary{
		{RecorderID: "r", Step: 6, FirstCurrent: &p, AggregatePrior: &p},
	}}
	cert, err := encodeCertificate(1, d)
	if err != nil {
		t.Fatal(err)
	}
	id, got, err := DecodeCertificate(cert)
	if err != nil || id != 1 || !reflect.DeepEqual(got, d) {
		t.Fatalf("empty proposer round trip: %+v, %v", got, err)
	}
	bad := bytes.Clone(cert)
	// The hash and all summaries remain intact. Ignoring a malformed
	// length as if it were zero would otherwise decode a valid decision.
	binary.BigEndian.PutUint32(bad[32+32:], ^uint32(0))
	if _, _, err := DecodeCertificate(bad); err == nil {
		t.Fatal("malformed proposer length treated as empty")
	}
	d.Summaries[0].RecorderID = ""
	if _, err := encodeCertificate(1, d); err == nil {
		t.Fatal("encoded empty recorder")
	}
	const recorder = 32 + 32 + 4 + 32 // header, priority, empty ID, hash
	bad = append(bytes.Clone(cert[:recorder+4]), cert[recorder+5:]...)
	binary.BigEndian.PutUint32(bad[recorder:], 0)
	if _, _, err := DecodeCertificate(bad); err == nil {
		t.Fatal("decoded empty recorder")
	}
}

func TestStoredDecisionBindsRecordAndCertificate(t *testing.T) {
	p := newProposal(highestPriority, "voter", []byte("value"))
	d := Decision{Slot: 9, Step: 4, Proposal: p, Summaries: []Summary{{RecorderID: "voter", Step: 4, FirstCurrent: &p}}}
	cert, err := encodeCertificate(1, d)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := encodeDecisionRecord(p.Value, cert)
	if err != nil {
		t.Fatal(err)
	}
	got, proof, err := decodeStoredDecision(raw, 9, p.Hash)
	if err != nil || got.ConfigID != 1 || !bytes.Equal(got.Proposal.Value, p.Value) || !bytes.Equal(proof, cert) {
		t.Fatalf("stored decision: %v", err)
	}
	if _, _, err := decodeStoredDecision(raw, 10, p.Hash); err == nil {
		t.Fatal("accepted wrong slot")
	}
	if _, _, err := decodeStoredDecision(raw, 9, ValueHash{}); err == nil {
		t.Fatal("accepted wrong outer hash")
	}
	raw[decisionRecordHeader] ^= 1
	if _, _, err := decodeStoredDecision(raw, 9, p.Hash); err == nil {
		t.Fatal("accepted altered value")
	}
}

func TestBinaryCertificateAndRecordStrict(t *testing.T) {
	p := Proposal{ProposerID: "a", Priority: Priority{9}, Hash: ValueHash{5}}
	want := Decision{ConfigID: 7, Slot: 12, Step: 6, Proposal: p, Summaries: []Summary{
		{RecorderID: "b", Step: 6, FirstCurrent: &p, AggregatePrior: &p, ReconfigurationID: ValueHash{8}},
		{RecorderID: "노드", Step: 6},
	}}
	cert, err := EncodeCertificateForBudget(7, want)
	if err != nil {
		t.Fatal(err)
	}
	id, d, err := DecodeCertificate(cert)
	if err != nil || id != 7 || !reflect.DeepEqual(d, want) {
		t.Fatalf("round trip %d %+v: %v", id, d, err)
	}
	value := []byte{0xff, 0, 1}
	record, err := encodeDecisionRecord(value, cert)
	if err != nil {
		t.Fatal(err)
	}
	v, c, err := decodeDecisionRecord(record)
	if err != nil || !bytes.Equal(v, value) || !bytes.Equal(c, cert) {
		t.Fatalf("decision record: %v", err)
	}
	clear(c)
	clear(v)
	if !bytes.Equal(record[12:15], value) || !bytes.Equal(record[15:], cert) {
		t.Fatal("aliased WAL record")
	}
	for i := range cert {
		if _, _, err := DecodeCertificate(cert[:i]); err == nil {
			t.Fatalf("accepted %d-byte prefix", i)
		}
	}
	for i := range record {
		if _, _, err := decodeDecisionRecord(record[:i]); err == nil {
			t.Fatalf("accepted %d-byte WAL prefix", i)
		}
	}
	for name, mutate := range map[string]func([]byte){
		"count":                          func(b []byte) { binary.BigEndian.PutUint32(b[28:], ^uint32(0)) },
		"id-length":                      func(b []byte) { binary.BigEndian.PutUint32(b[64:], ^uint32(0)) },
		"id-utf8":                        func(b []byte) { b[68] = 255 },
		"flags":                          func(b []byte) { b[114] |= 128 },
		"redundant-zero-reconfiguration": func(b []byte) { clear(b[253:285]) },
	} {
		bad := bytes.Clone(cert)
		mutate(bad)
		if _, _, err := DecodeCertificate(bad); err == nil {
			t.Fatalf("accepted %s", name)
		}
		if _, err := encodeDecisionRecord(value, bad); err == nil {
			t.Fatalf("persisted %s", name)
		}
	}
	for _, bad := range [][]byte{[]byte("{}"), append(bytes.Clone(cert), ' ')} {
		if _, _, err := DecodeCertificate(bad); err == nil {
			t.Fatal("accepted JSON or trailing data")
		}
	}
	for _, offset := range []int{0, 3, 4, 8, 15} {
		bad := bytes.Clone(record)
		bad[offset] ^= 255
		if _, _, err := decodeDecisionRecord(bad); err == nil {
			t.Fatalf("accepted modified record at %d", offset)
		}
	}
	for _, bad := range [][]byte{[]byte("{}"), append(record, 0)} {
		if _, _, err := decodeDecisionRecord(bad); err == nil {
			t.Fatal("accepted JSON or trailing WAL data")
		}
	}
}
