package obs

import (
	"bytes"
	"errors"
	"io"
	"regexp"
	"sync"
)

const (
	RedactedSecret = "<REDACTED_SECRET>"

	scrubLineFlushCap = 4 * 1024
	scrubPEMCap       = 16 * 1024
	scrubTailOverlap  = 256
)

var (
	pemBeginRe = regexp.MustCompile(`-----BEGIN [A-Z ]*PRIVATE KEY-----`)
	pemEndRe   = regexp.MustCompile(`-----END [A-Z ]*PRIVATE KEY-----`)
	pemBlockRe = regexp.MustCompile(`-----BEGIN [A-Z ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z ]*PRIVATE KEY-----`)

	bearerRe = regexp.MustCompile(`(?i)((?:authorization\s*:\s*)?bearer\s+)[^\s"']+`)

	tokenPrefixRes = []*regexp.Regexp{
		regexp.MustCompile(`sk-ant-[A-Za-z0-9_-]{12,}`),
		regexp.MustCompile(`sk-[A-Za-z0-9_-]{16,}`),
		regexp.MustCompile(`ghp_[A-Za-z0-9]{20,}`),
		regexp.MustCompile(`gho_[A-Za-z0-9]{20,}`),
		regexp.MustCompile(`github_pat_[A-Za-z0-9_]{20,}`),
		regexp.MustCompile(`AKIA[0-9A-Z]{16}`),
		regexp.MustCompile(`xox[baprs]-[A-Za-z0-9-]{10,}`),
	}

	kvSecretRe = regexp.MustCompile(`(?i)\b(password|passwd|secret|api[_-]?key|apikey|private[_-]?key|credential|access[_-]?token|auth[_-]?token)\b(["']?\s*[:=]\s*)(?:"[^"\r\n]*"|'[^'\r\n]*'|[^\s,;]+)`)
)

func ScrubText(s string) string {
	if s == "" {
		return ""
	}
	return string(ScrubBytes([]byte(s)))
}

func ScrubBytes(b []byte) []byte {
	if len(b) == 0 {
		return b
	}
	out := pemBlockRe.ReplaceAll(b, []byte(RedactedSecret))
	out = bearerRe.ReplaceAll(out, []byte("${1}"+RedactedSecret))
	for _, re := range tokenPrefixRes {
		out = re.ReplaceAll(out, []byte(RedactedSecret))
	}
	out = kvSecretRe.ReplaceAll(out, []byte("${1}${2}"+RedactedSecret))
	return out
}

type LineScrubbingWriter struct {
	mu           sync.Mutex
	dst          io.Writer
	buf          []byte
	inPEM        bool
	pemTruncated bool
	closed       bool
}

func NewLineScrubbingWriter(dst io.Writer) *LineScrubbingWriter {
	return &LineScrubbingWriter{dst: dst}
}

func (w *LineScrubbingWriter) Write(p []byte) (int, error) {
	if w == nil || w.dst == nil {
		return 0, errors.New("obs: LineScrubbingWriter destination must not be nil")
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return 0, errors.New("obs: write on closed LineScrubbingWriter")
	}
	if len(p) == 0 {
		return 0, nil
	}

	w.buf = append(w.buf, p...)
	if err := w.drainLocked(); err != nil {
		return 0, err
	}
	return len(p), nil
}

func (w *LineScrubbingWriter) Close() error {
	if w == nil {
		return nil
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return nil
	}
	w.closed = true
	if len(w.buf) == 0 {
		return nil
	}
	if w.dst == nil {
		w.buf = nil
		return errors.New("obs: LineScrubbingWriter destination must not be nil")
	}

	var toWrite []byte
	if w.inPEM {
		if !w.pemTruncated {
			if beginLoc := pemBeginRe.FindIndex(w.buf); beginLoc != nil {
				if beginLoc[0] > 0 {
					toWrite = append(toWrite, ScrubBytes(w.buf[:beginLoc[0]])...)
				}
				toWrite = append(toWrite, RedactedSecret...)
			} else {
				toWrite = []byte(RedactedSecret)
			}
		}
		w.inPEM = false
		w.pemTruncated = false
	} else {
		toWrite = ScrubBytes(w.buf)
	}
	w.buf = nil

	if len(toWrite) == 0 {
		return nil
	}
	return writeAll(w.dst, toWrite)
}

func (w *LineScrubbingWriter) drainLocked() error {
	for len(w.buf) > 0 {
		if !w.inPEM {
			if beginLoc := pemBeginRe.FindIndex(w.buf); beginLoc != nil {
				if nl := bytes.LastIndexByte(w.buf[:beginLoc[0]], '\n'); nl >= 0 {
					if err := writeAll(w.dst, ScrubBytes(w.buf[:nl+1])); err != nil {
						return err
					}
					w.shiftBuf(nl + 1)
					continue
				}
				w.inPEM = true
			}
		}

		if w.inPEM {
			if endLoc := pemEndRe.FindIndex(w.buf); endLoc != nil {
				if w.pemTruncated {
					w.shiftBuf(endLoc[1])
					w.inPEM = false
					w.pemTruncated = false
					continue
				}
				if err := writeAll(w.dst, ScrubBytes(w.buf[:endLoc[1]])); err != nil {
					return err
				}
				w.shiftBuf(endLoc[1])
				w.inPEM = false
				continue
			}

			if len(w.buf) >= scrubPEMCap {
				if !w.pemTruncated {
					if beginLoc := pemBeginRe.FindIndex(w.buf); beginLoc != nil && beginLoc[0] > 0 {
						if err := writeAll(w.dst, ScrubBytes(w.buf[:beginLoc[0]])); err != nil {
							return err
						}
					}
					if err := writeAll(w.dst, []byte(RedactedSecret)); err != nil {
						return err
					}
					w.pemTruncated = true
				}
				keep := min(scrubTailOverlap, len(w.buf))
				w.shiftBuf(len(w.buf) - keep)
			}
			return nil
		}

		if nl := bytes.LastIndexByte(w.buf, '\n'); nl >= 0 {
			if err := writeAll(w.dst, ScrubBytes(w.buf[:nl+1])); err != nil {
				return err
			}
			w.shiftBuf(nl + 1)
			continue
		}

		if len(w.buf) < scrubLineFlushCap {
			return nil
		}

		// Scrub entire pending buffer before holding back tail overlap so split secrets never leak.
		scrubbed := ScrubBytes(w.buf)
		if len(scrubbed) <= scrubTailOverlap {
			w.buf = append(w.buf[:0], scrubbed...)
			return nil
		}
		flushLen := len(scrubbed) - scrubTailOverlap
		if err := writeAll(w.dst, scrubbed[:flushLen]); err != nil {
			return err
		}
		w.buf = append(w.buf[:0], scrubbed[flushLen:]...)
		return nil
	}
	return nil
}

func (w *LineScrubbingWriter) shiftBuf(n int) {
	if n <= 0 {
		return
	}
	if n >= len(w.buf) {
		w.buf = w.buf[:0]
		return
	}
	rem := copy(w.buf, w.buf[n:])
	w.buf = w.buf[:rem]
}

func writeAll(dst io.Writer, p []byte) error {
	for len(p) > 0 {
		n, err := dst.Write(p)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		p = p[n:]
	}
	return nil
}
