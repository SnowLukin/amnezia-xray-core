package wireguard

import (
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// ValidateAmneziaTemplate checks an I1-I5 packet template as the device reads
// it once it is created, which a client does only at its first connection.
// The tags and their arguments are those of amneziawg-go; a test compares
// them with the library.
func ValidateAmneziaTemplate(spec string) error {
	var errs []error
	for rest := spec; ; {
		start := strings.IndexByte(rest, '<')
		if start == -1 {
			break
		}
		end := strings.IndexByte(rest[start:], '>')
		if end == -1 {
			return errors.New("missing enclosing >")
		}
		end += start
		parts := strings.Fields(rest[start+1 : end])
		rest = rest[end+1:]
		if len(parts) == 0 {
			errs = append(errs, errors.New("empty tag"))
			continue
		}
		val := ""
		if len(parts) > 1 {
			val = parts[1]
		}
		if err := checkTemplateTag(parts[0], val); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func checkTemplateTag(key, val string) error {
	switch key {
	case "t", "d", "ds":
		return nil
	case "b":
		val = strings.TrimPrefix(val, "0x")
		if val == "" {
			return errors.New("<b>: empty argument")
		}
		if len(val)%2 != 0 {
			return errors.New("<b>: odd amount of symbols")
		}
		if _, err := hex.DecodeString(val); err != nil {
			return fmt.Errorf("<b>: %w", err)
		}
		return nil
	case "r", "rc", "rd", "dz":
		length, err := strconv.Atoi(val)
		if err != nil {
			return fmt.Errorf("<%s>: %w", key, err)
		}
		if length < 0 {
			return fmt.Errorf("<%s>: length must not be negative, got %d", key, length)
		}
		return nil
	}
	return fmt.Errorf("unknown tag <%s>", key)
}

// validateTemplates checks the I1-I5 templates of p.
func validateTemplates(p *AmneziaParameters) error {
	if p == nil {
		return nil
	}
	for _, t := range []struct{ key, spec string }{
		{"i1", p.I1}, {"i2", p.I2}, {"i3", p.I3}, {"i4", p.I4}, {"i5", p.I5},
	} {
		if err := ValidateAmneziaTemplate(t.spec); err != nil {
			return fmt.Errorf("invalid %s: %w", t.key, err)
		}
	}
	return nil
}
