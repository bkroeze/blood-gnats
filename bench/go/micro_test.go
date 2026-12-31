package benchgo

import (
	"bytes"
	"strconv"
	"testing"

	"github.com/nats-io/nuid"
)

var sinkU64 uint64
var sinkBytes []byte

func genPayload(n int) []byte {
	p := make([]byte, n)
	for i := range p {
		p[i] = byte(i % 251)
	}
	return p
}

func encodeMsg(subject string, sid uint64, reply string, payload []byte) []byte {
	buf := make([]byte, 0, len(payload)+64)
	buf = append(buf, "MSG "...)
	buf = append(buf, subject...)
	buf = append(buf, ' ')
	buf = strconv.AppendUint(buf, sid, 10)
	if reply != "" {
		buf = append(buf, ' ')
		buf = append(buf, reply...)
	}
	buf = append(buf, ' ')
	buf = strconv.AppendInt(buf, int64(len(payload)), 10)
	buf = append(buf, '\r', '\n')
	buf = append(buf, payload...)
	buf = append(buf, '\r', '\n')
	return buf
}

func encodeHdrBlock() []byte {
	var b bytes.Buffer
	b.WriteString("NATS/1.0\r\n")
	b.WriteString("X-Bench: one\r\n")
	b.WriteString("Content-Type: application/octet-stream\r\n")
	b.WriteString("\r\n")
	return b.Bytes()
}

func encodeHmsg(subject string, sid uint64, reply string, hdr, payload []byte) []byte {
	buf := make([]byte, 0, len(payload)+len(hdr)+80)
	buf = append(buf, "HMSG "...)
	buf = append(buf, subject...)
	buf = append(buf, ' ')
	buf = strconv.AppendUint(buf, sid, 10)
	if reply != "" {
		buf = append(buf, ' ')
		buf = append(buf, reply...)
	}
	buf = append(buf, ' ')
	buf = strconv.AppendInt(buf, int64(len(hdr)), 10)
	buf = append(buf, ' ')
	buf = strconv.AppendInt(buf, int64(len(hdr)+len(payload)), 10)
	buf = append(buf, '\r', '\n')
	buf = append(buf, hdr...)
	buf = append(buf, payload...)
	buf = append(buf, '\r', '\n')
	return buf
}

func encodePub(dst []byte, subject string, payload []byte) []byte {
	dst = append(dst[:0], "PUB "...)
	dst = append(dst, subject...)
	dst = append(dst, ' ')
	dst = strconv.AppendInt(dst, int64(len(payload)), 10)
	dst = append(dst, '\r', '\n')
	dst = append(dst, payload...)
	dst = append(dst, '\r', '\n')
	return dst
}

func encodeHpub(dst []byte, subject string, hdr, payload []byte) []byte {
	dst = append(dst[:0], "HPUB "...)
	dst = append(dst, subject...)
	dst = append(dst, ' ')
	dst = strconv.AppendInt(dst, int64(len(hdr)), 10)
	dst = append(dst, ' ')
	dst = strconv.AppendInt(dst, int64(len(hdr)+len(payload)), 10)
	dst = append(dst, '\r', '\n')
	dst = append(dst, hdr...)
	dst = append(dst, payload...)
	dst = append(dst, '\r', '\n')
	return dst
}

func parseUintBytes(b []byte) int {
	v := 0
	for _, c := range b {
		if c < '0' || c > '9' {
			break
		}
		v = v*10 + int(c-'0')
	}
	return v
}

// parseFrame returns (sid, payloadLen, total, ok) for MSG/HMSG frames without allocating.
func parseFrame(b []byte) (uint64, int, int, bool) {
	nl := bytes.IndexByte(b, '\n')
	if nl < 0 {
		return 0, 0, 0, false
	}
	line := b[:nl]
	if len(line) > 0 && line[len(line)-1] == '\r' {
		line = line[:len(line)-1]
	}
	isMsg := bytes.HasPrefix(line, []byte("MSG "))
	isHmsg := bytes.HasPrefix(line, []byte("HMSG "))
	if !isMsg && !isHmsg {
		return 0, 0, 0, false
	}
	pos := 4
	if isHmsg {
		pos = 5
	}
	var tokens [5][]byte
	ntok := 0
	for pos < len(line) {
		for pos < len(line) && line[pos] == ' ' {
			pos++
		}
		start := pos
		for pos < len(line) && line[pos] != ' ' {
			pos++
		}
		if start < pos && ntok < len(tokens) {
			tokens[ntok] = line[start:pos]
			ntok++
		}
	}
	if isMsg {
		if ntok != 3 && ntok != 4 {
			return 0, 0, 0, false
		}
		sid := parseUintBytes(tokens[1])
		totalLen := parseUintBytes(tokens[ntok-1])
		total := nl + 1 + totalLen + 2
		if len(b) < total {
			return 0, 0, 0, false
		}
		return uint64(sid), totalLen, total, true
	}
	if ntok != 4 && ntok != 5 {
		return 0, 0, 0, false
	}
	sid := parseUintBytes(tokens[1])
	hdrLen := parseUintBytes(tokens[ntok-2])
	totalLen := parseUintBytes(tokens[ntok-1])
	total := nl + 1 + totalLen + 2
	if len(b) < total {
		return 0, 0, 0, false
	}
	return uint64(sid), totalLen - hdrLen, total, true
}

type headerKV struct {
	key, value string
}

var sinkHeaders []headerKV

func parseHeaders(b []byte) (int, bool) {
	if !bytes.HasPrefix(b, []byte("NATS/1.0\r\n")) {
		return 0, false
	}
	rest := b[len("NATS/1.0\r\n"):]
	out := make([]headerKV, 0, 4)
	for {
		nl := bytes.Index(rest, []byte("\r\n"))
		if nl < 0 {
			return 0, false
		}
		if nl == 0 {
			sinkHeaders = out
			return len(out), true
		}
		line := rest[:nl]
		colon := bytes.IndexByte(line, ':')
		if colon < 0 {
			return 0, false
		}
		out = append(out, headerKV{
			key:   string(bytes.TrimSpace(line[:colon])),
			value: string(bytes.TrimSpace(line[colon+1:])),
		})
		rest = rest[nl+2:]
	}
}

func subjectMatches(pattern, subject string) bool {
	pn, sn := len(pattern), len(subject)
	if pn == 0 || sn == 0 {
		return false
	}
	pi, si := 0, 0
	for {
		pt := pi
		for pt < pn && pattern[pt] != '.' {
			pt++
		}
		pLast := pt == pn
		pLen := pt - pi
		if pLen == 0 {
			return false
		}
		if pLast && pLen == 1 && pattern[pi] == '>' {
			return si < sn
		}
		if si >= sn {
			return false
		}
		st := si
		for st < sn && subject[st] != '.' {
			st++
		}
		sLast := st == sn
		sLen := st - si
		if sLen == 0 {
			return false
		}
		if !(pLen == 1 && pattern[pi] == '*') && pattern[pi:pt] != subject[si:st] {
			return false
		}
		if pLast || sLast {
			return pLast && sLast
		}
		pi = pt + 1
		si = st + 1
	}
}

func validSubSubject(s string) bool {
	if len(s) == 0 {
		return false
	}
	pos := 0
	for {
		start := pos
		for pos < len(s) && s[pos] != '.' {
			pos++
		}
		if start == pos {
			return false
		}
		tok := s[start:pos]
		if tok == ">" {
			return pos == len(s)
		}
		if tok != "*" {
			for i := range len(tok) {
				c := tok[i]
				if c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '*' || c == '>' {
					return false
				}
			}
		}
		if pos == len(s) {
			return true
		}
		pos++
	}
}

func BenchmarkMsgParse64(b *testing.B) {
	wire := encodeMsg("bench.subject", 42, "", genPayload(64))
	b.SetBytes(int64(len(wire)))
	b.ReportAllocs()
	var acc uint64
	for b.Loop() {
		sid, plen, total, ok := parseFrame(wire)
		if ok {
			acc += sid + uint64(plen) + uint64(total)
		}
	}
	sinkU64 = acc
}

func BenchmarkMsgParse1K(b *testing.B) {
	wire := encodeMsg("bench.subject", 42, "", genPayload(1024))
	b.SetBytes(int64(len(wire)))
	b.ReportAllocs()
	var acc uint64
	for b.Loop() {
		sid, plen, total, ok := parseFrame(wire)
		if ok {
			acc += sid + uint64(plen) + uint64(total)
		}
	}
	sinkU64 = acc
}

func BenchmarkMsgParseBatch100(b *testing.B) {
	payload := genPayload(64)
	wire := make([]byte, 0, 100*80)
	for i := range 100 {
		wire = append(wire, encodeMsg("bench.subject", uint64(42+i), "", payload)...)
	}
	b.SetBytes(int64(len(wire)))
	b.ReportAllocs()
	var acc uint64
	for b.Loop() {
		off := 0
		for off < len(wire) {
			sid, _, total, ok := parseFrame(wire[off:])
			if !ok || total == 0 {
				break
			}
			acc += sid + uint64(total)
			off += total
		}
	}
	sinkU64 = acc
}

func BenchmarkHmsgParse64(b *testing.B) {
	hdr := encodeHdrBlock()
	wire := encodeHmsg("bench.subject", 42, "", hdr, genPayload(64))
	b.SetBytes(int64(len(wire)))
	b.ReportAllocs()
	var acc uint64
	for b.Loop() {
		sid, plen, total, ok := parseFrame(wire)
		if ok {
			acc += sid + uint64(plen) + uint64(total)
		}
	}
	sinkU64 = acc
}

func BenchmarkHmsgParse1K(b *testing.B) {
	hdr := encodeHdrBlock()
	wire := encodeHmsg("bench.subject", 42, "", hdr, genPayload(1024))
	b.SetBytes(int64(len(wire)))
	b.ReportAllocs()
	var acc uint64
	for b.Loop() {
		sid, plen, total, ok := parseFrame(wire)
		if ok {
			acc += sid + uint64(plen) + uint64(total)
		}
	}
	sinkU64 = acc
}

func BenchmarkPubEncode64(b *testing.B) {
	payload := genPayload(64)
	dst := make([]byte, 0, 2048)
	b.SetBytes(int64(len(payload) + 32))
	b.ReportAllocs()
	var acc uint64
	for b.Loop() {
		dst = encodePub(dst, "bench.subject", payload)
		acc += uint64(len(dst))
	}
	sinkU64 = acc
	sinkBytes = dst
}

func BenchmarkPubEncode1K(b *testing.B) {
	payload := genPayload(1024)
	dst := make([]byte, 0, 4096)
	b.SetBytes(int64(len(payload) + 32))
	b.ReportAllocs()
	var acc uint64
	for b.Loop() {
		dst = encodePub(dst, "bench.subject", payload)
		acc += uint64(len(dst))
	}
	sinkU64 = acc
	sinkBytes = dst
}

func BenchmarkHpubEncode64(b *testing.B) {
	payload := genPayload(64)
	hdr := encodeHdrBlock()
	dst := make([]byte, 0, 2048)
	b.SetBytes(int64(len(payload) + len(hdr) + 48))
	b.ReportAllocs()
	var acc uint64
	for b.Loop() {
		dst = encodeHpub(dst, "bench.subject", hdr, payload)
		acc += uint64(len(dst))
	}
	sinkU64 = acc
	sinkBytes = dst
}

func BenchmarkHeadersEncode(b *testing.B) {
	var buf bytes.Buffer
	b.ReportAllocs()
	for b.Loop() {
		buf.Reset()
		buf.WriteString("NATS/1.0\r\n")
		buf.WriteString("X-Bench: one\r\n")
		buf.WriteString("X-Trace: 0123456789abcdef\r\n")
		buf.WriteString("Content-Type: application/octet-stream\r\n")
		buf.WriteString("X-Multi: a\r\n")
		buf.WriteString("X-Multi: b\r\n")
		buf.WriteString("\r\n")
		sinkU64 += uint64(buf.Len())
	}
	sinkBytes = buf.Bytes()
}

func BenchmarkHeadersParse(b *testing.B) {
	block := encodeHdrBlock()
	full := append([]byte("X-Trace: 0123456789abcdef\r\nX-Multi: a\r\nX-Multi: b\r\n\r\n"), block[len("NATS/1.0\r\n"):]...)
	full = append([]byte("NATS/1.0\r\nX-Bench: one\r\nContent-Type: application/octet-stream\r\n"), full...)
	b.ReportAllocs()
	var acc uint64
	for b.Loop() {
		if n, ok := parseHeaders(full); ok {
			acc += uint64(n)
		}
	}
	sinkU64 = acc
}

func BenchmarkNuidNext(b *testing.B) {
	gen := nuid.New()
	b.ReportAllocs()
	var acc uint64
	for b.Loop() {
		s := gen.Next()
		acc += uint64(len(s))
	}
	sinkU64 = acc
}

func BenchmarkSubjectMatchLiteral(b *testing.B) {
	var acc uint64
	for b.Loop() {
		if subjectMatches("bench.subject", "bench.subject") {
			acc++
		}
	}
	sinkU64 = acc
}

func BenchmarkSubjectMatchWildcard(b *testing.B) {
	var acc uint64
	for b.Loop() {
		if subjectMatches("bench.*.events.>", "bench.alpha.events.one.two.three") {
			acc++
		}
	}
	sinkU64 = acc
}

func BenchmarkSubjectValidate(b *testing.B) {
	var acc uint64
	for b.Loop() {
		if validSubSubject("bench.*.events.>") {
			acc++
		}
	}
	sinkU64 = acc
}

func BenchmarkSubjectIsValidLiteral(b *testing.B) {
	var acc uint64
	for b.Loop() {
		if validSubSubject("bench.subject") {
			acc++
		}
	}
	sinkU64 = acc
}
