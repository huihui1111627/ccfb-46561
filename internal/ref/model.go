// Package ref is the "no space saving" reference implementation: one dense
// byte slice per volume where every write is applied verbatim at its offset.
// It is the oracle used by the self-test to verify block read-back.
package ref

// Model is a dense, fully-allocated logical volume image.
type Model struct {
	data []byte
}

// New creates a zero-filled model of claimed bytes.
func New(claimed int64) *Model {
	if claimed < 0 {
		claimed = 0
	}
	return &Model{data: make([]byte, claimed)}
}

// Len returns the logical length.
func (m *Model) Len() int64 { return int64(len(m.data)) }

// ApplyWrite records a write exactly as issued.
func (m *Model) ApplyWrite(offset int64, p []byte) {
	copy(m.data[offset:offset+int64(len(p))], p)
}

// Resize grows (zero-filling) or shrinks the image, preserving prefix data.
func (m *Model) Resize(newLen int64) {
	if newLen > int64(len(m.data)) {
		nd := make([]byte, newLen)
		copy(nd, m.data)
		m.data = nd
	} else if newLen < int64(len(m.data)) {
		m.data = m.data[:newLen]
	}
}

// Bytes returns the underlying image (read-only use by callers).
func (m *Model) Bytes() []byte { return m.data }
