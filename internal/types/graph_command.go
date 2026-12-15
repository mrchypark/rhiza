package types

const graphItemTag = 0x12

func EncodeGraphCommand(c GraphCommand) ([]byte, error) { return EncodeGraphBatch([]GraphCommand{c}) }
func EncodeGraphBatch(commands []GraphCommand) ([]byte, error) {
	return encodeCommandBatch(graphBatchMagic, commands, EncodeGraphBatchItem)
}
func AssembleGraphBatch(items [][]byte) []byte { return assembleCommandBatch(graphBatchMagic, items) }
func DecodeGraphBatch(value []byte) ([]GraphCommand, bool, error) {
	return decodeCommandBatch(graphBatchMagic, value, readGraphItem)
}

func EncodeGraphBatchItem(c GraphCommand) ([]byte, error) {
	var w commandWriter
	w.byte(graphItemTag)
	w.text(c.RequestID)
	w.text(c.Cypher)
	w.object(c.Args, 0)
	if !w.count(len(c.Events), maxCommandNodes-w.nodes) {
		return nil, w.err
	}
	for _, e := range c.Events {
		w.text(e.Stream)
		w.text(e.Kind)
		w.value(e.Payload, 0)
		if w.err != nil {
			return nil, w.err
		}
	}
	w.flag(c.StreamOffset != nil)
	if v := c.StreamOffset; v != nil {
		w.text(v.Stream)
		w.text(v.Consumer)
		w.number(v.Sequence)
	}
	w.flag(c.StreamTrim != nil)
	if v := c.StreamTrim; v != nil {
		w.text(v.Stream)
		w.number(v.ThroughSequence)
	}
	return w.data, nil
}

func readGraphItem(r *commandReader) GraphCommand {
	r.nodes = 0
	if r.byte() != graphItemTag {
		r.err = errCommandWire
		return GraphCommand{}
	}
	c := GraphCommand{RequestID: r.text(), Cypher: r.text(), Args: r.object(0)}
	if len(c.Args) == 0 {
		c.Args = nil
	}
	if n := r.valueCount(maxCommandNodes, 3); n != 0 {
		c.Events = make([]GraphStreamEvent, n)
	}
	for i := range c.Events {
		c.Events[i] = GraphStreamEvent{Stream: r.text(), Kind: r.text(), Payload: r.value(0)}
		if r.err != nil {
			return GraphCommand{}
		}
	}
	if r.flag() {
		c.StreamOffset = &GraphStreamOffsetMutation{Stream: r.text(), Consumer: r.text(), Sequence: r.number()}
	}
	if r.flag() {
		c.StreamTrim = &GraphStreamTrimMutation{Stream: r.text(), ThroughSequence: r.number()}
	}
	return c
}
