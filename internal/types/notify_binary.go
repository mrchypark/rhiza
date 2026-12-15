package types

import (
	"bytes"
	"errors"
	"unicode/utf8"
)

var errNotifyFrame = errors.New("invalid notification frame")

func validateNotifyFrame(c NotifyCommand) error {
	if len(c.RequestID) == 0 || len(c.RequestID) > MaxRequestIDBytes || len(c.Topic) == 0 || len(c.Topic) > 256 || len(c.Payload) > 1<<20 || !utf8.ValidString(c.RequestID) || !utf8.ValidString(c.Topic) {
		return errNotifyFrame
	}
	return nil
}

func EncodeNotifyCommand(command NotifyCommand) ([]byte, error) {
	if err := validateNotifyFrame(command); err != nil {
		return nil, err
	}
	size := len(notifyCommandMagic) + 1 + 3*4 + len(command.RequestID) + len(command.Topic) + len(command.Payload)
	dst := make([]byte, len(notifyCommandMagic), size)
	copy(dst, notifyCommandMagic)
	dst = append(dst, notifyVersion)
	dst = appendKVBlob(dst, []byte(command.RequestID))
	dst = appendKVBlob(dst, []byte(command.Topic))
	return appendKVBlob(dst, command.Payload), nil
}

func DecodeNotifyCommand(value []byte) (NotifyCommand, bool, error) {
	if !bytes.HasPrefix(value, notifyCommandMagic) {
		return NotifyCommand{}, false, nil
	}
	r := kvReader(value[len(notifyCommandMagic):])
	if len(r) == 0 || r[0] != notifyVersion {
		return NotifyCommand{}, true, errNotifyFrame
	}
	r = r[1:]
	id, err := r.required(MaxRequestIDBytes)
	if err != nil {
		return NotifyCommand{}, true, errNotifyFrame
	}
	topic, err := r.required(256)
	if err != nil {
		return NotifyCommand{}, true, errNotifyFrame
	}
	payload, err := r.blob(1 << 20)
	if err != nil || len(r) != 0 {
		return NotifyCommand{}, true, errNotifyFrame
	}
	c := NotifyCommand{RequestID: id, Topic: topic, Payload: payload}
	if err := validateNotifyFrame(c); err != nil {
		return NotifyCommand{}, true, err
	}
	c.Payload = bytes.Clone(payload)
	return c, true, nil
}
